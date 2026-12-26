/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.hadoop.hive.ql.metadata;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hive.common.FileUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hadoop.hive.ql.QueryPlan;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Two inserts move a staged {@code 000000_0} into the same directory. Both pass the
 * destination {@code exists()} check before either renames, which is the HDFS race
 * {@link Hive#copyFiles} must recover from by publishing the loser as {@code _copy_N}.
 */
public class TestHiveCopyFilesConcurrentInsert {

  private static final int WRITERS = 2;
  private static final String STAGED_FILE_NAME = "000000_0";
  /** Added to {@link FileUtils#NON_ATOMIC_RENAME_SCHEMES} for this class only. */
  private static final String NON_ATOMIC_SCHEME = "nonatomic";

  private static HiveConf hiveConf;

  @Rule
  public TemporaryFolder tmp = new TemporaryFolder();

  @BeforeClass
  public static void setUpClass() {
    hiveConf = new HiveConfForTest(TestHiveCopyFilesConcurrentInsert.class);
    hiveConf.setClass("fs." + NON_ATOMIC_SCHEME + ".impl", CopyDeleteLocalFileSystem.class, FileSystem.class);
    hiveConf.setBoolean("fs." + NON_ATOMIC_SCHEME + ".impl.disable.cache", true);
    FileUtils.NON_ATOMIC_RENAME_SCHEMES.add(NON_ATOMIC_SCHEME);
    SessionState.start(hiveConf);
  }

  @AfterClass
  public static void tearDownClass() {
    FileUtils.NON_ATOMIC_RENAME_SCHEMES.remove(NON_ATOMIC_SCHEME);
  }

  @Before
  public void setUp() {
    hiveConf.setIntVar(HiveConf.ConfVars.HIVE_MOVE_FILES_THREAD_COUNT, 0);
  }

  @Test
  public void testBaseNameToCopy1() throws Exception {
    Set<String> names = moveBoth(STAGED_FILE_NAME);
    assertEquals(names.toString(), WRITERS, names.size());
    assertTrue(names.contains(STAGED_FILE_NAME));
    assertTrue(names.contains(STAGED_FILE_NAME + "_copy_1"));
  }

  /**
   * The destination already holds {@code 000000_0} and {@code 000000_0_copy_1}, so both writers
   * choose {@code 000000_0_copy_2}. The loser of that rename must be published as
   * {@code 000000_0_copy_3}.
   */
  @Test
  public void testAdvancementToNextCopy() throws Exception {
    String copy2 = STAGED_FILE_NAME + "_copy_2";
    Set<String> names = moveBoth(copy2, STAGED_FILE_NAME, STAGED_FILE_NAME + "_copy_1");
    assertEquals(names.toString(),
        new HashSet<>(Arrays.asList(
            STAGED_FILE_NAME, STAGED_FILE_NAME + "_copy_1", copy2, STAGED_FILE_NAME + "_copy_3")),
        names);
  }

  /**
   * Overwrite deletes the published name and reuses it. Both writers succeed and one file remains.
   */
  @Test
  public void testOverwriteBothSucceedAndOneFileRemains() throws Exception {
    Set<String> names = move(STAGED_FILE_NAME, STAGED_FILE_NAME, true);
    assertEquals(Collections.singleton(STAGED_FILE_NAME), names);
  }

  /**
   * A compressed staged file keeps its extension on the base name and on {@code _copy_N}.
   */
  @Test
  public void testExtensionSuffixIsPreserved() throws Exception {
    String staged = STAGED_FILE_NAME + ".gz";
    Set<String> names = move(staged, staged, false);
    assertEquals(new HashSet<>(Arrays.asList(staged, "000000_0_copy_1.gz")), names);
  }

  /**
   * {@code rename} returning false when the destination is absent fails the move and leaves the source.
   */
  @Test
  public void testRenameFalseWithNoDestinationThrows() throws Exception {
    Path tableDir = new Path(tmp.newFolder("target").getAbsolutePath());
    Path stagingDir = new Path(tmp.newFolder("staging").getAbsolutePath());
    RawLocalFileSystem local = new RawLocalFileSystem();
    local.initialize(URI.create("file:///"), hiveConf);
    local.create(new Path(stagingDir, STAGED_FILE_NAME)).close();
    FileSystem fs = new RenameReturnsFalseFileSystem();
    fs.initialize(URI.create("file:///"), hiveConf);
    assertFalse(FileUtils.isNonAtomicRenameFs(fs));

    try {
      Hive.copyFiles(hiveConf, stagingDir, tableDir, fs, false, false, false, null,
          false, false, false, false);
      fail("rename returning false with no destination must fail the move");
    } catch (HiveException e) {
      assertTrue(messages(e), messages(e).contains("rename returned false"));
    }
    assertTrue(local.exists(new Path(stagingDir, STAGED_FILE_NAME)));
    assertEquals(0, fs.listStatus(tableDir).length);
  }

  /**
   * Overwrite on a non-atomic filesystem reuses the plain name and renames once. Both writers can
   * succeed, or a writer can fail once the other has published that name.
   */
  @Test
  public void testNonAtomicOverwriteConcurrentWriters() throws Exception {
    Path tableDir = nonAtomicDir("target");
    FileSystem fs = tableDir.getFileSystem(hiveConf);
    assertTrue(FileUtils.isNonAtomicRenameFs(fs));
    Path[] stagingDirs = stage(fs, STAGED_FILE_NAME);
    List<Throwable> failures = copyAll(fs, stagingDirs, tableDir, true);

    Set<String> published = names(fs, tableDir);
    assertTrue(published.toString(),
        published.isEmpty() || published.equals(Collections.singleton(STAGED_FILE_NAME)));
    for (Throwable failure : failures) {
      String text = messages(failure);
      assertTrue(text, text.contains("rename returned false") || text.contains("Unable to delete"));
    }
  }

  /**
   * A compressed file on a non-atomic filesystem keeps {@code .gz} after the per-query tag.
   */
  @Test
  public void testNonAtomicExtensionSuffixIsPreserved() throws Exception {
    UUID queryUuid = UUID.randomUUID();
    hiveConf.setVar(HiveConf.ConfVars.HIVE_QUERY_ID, "test_" + queryUuid);
    String staged = STAGED_FILE_NAME + ".gz";
    Path tableDir = nonAtomicDir("target");
    FileSystem fs = tableDir.getFileSystem(hiveConf);
    Path srcDir = nonAtomicDir("staging");
    fs.create(new Path(srcDir, staged)).close();

    Hive.copyFiles(hiveConf, srcDir, tableDir, fs, false, false, false, null,
        false, false, false, false);

    String tag = QueryPlan.extractUniquenessTag("test_" + queryUuid);
    assertEquals(Collections.singleton(STAGED_FILE_NAME + "_copy_" + tag + ".gz"), names(fs, tableDir));
  }

  /**
   * A false rename on a non-atomic filesystem fails that one call and does not retry as {@code _copy_N}.
   */
  @Test
  public void testNonAtomicRenameFalseWithNoDestinationThrows() throws Exception {
    hiveConf.setVar(HiveConf.ConfVars.HIVE_QUERY_ID, "test_" + UUID.randomUUID());
    Path tableDir = nonAtomicDir("target");
    Path stagingDir = nonAtomicDir("staging");
    RenameReturnsFalseFs fs = new RenameReturnsFalseFs();
    fs.initialize(tableDir.toUri(), hiveConf);
    assertTrue(FileUtils.isNonAtomicRenameFs(fs));
    fs.create(new Path(stagingDir, STAGED_FILE_NAME)).close();

    try {
      Hive.copyFiles(hiveConf, stagingDir, tableDir, fs, false, false, false, null,
          false, false, false, false);
      fail("a false rename on a non-atomic filesystem must fail the move");
    } catch (HiveException e) {
      assertTrue(messages(e), messages(e).contains("rename returned false"));
    }
    assertEquals(1, fs.renames);
    assertTrue(fs.exists(new Path(stagingDir, STAGED_FILE_NAME)));
    assertEquals(0, names(fs, tableDir).size());
  }

  /**
   * Both writers stage {@code 000000_0}. {@code collisionName} is the destination file they both
   * find missing and then rename to. {@code alreadyPublished} are files placed in the table
   * directory first, so the name picker starts at a later {@code _copy_N}.
   */
  private Set<String> moveBoth(String collisionName, String... alreadyPublished) throws Exception {
    return move(STAGED_FILE_NAME, collisionName, false, alreadyPublished);
  }

  private Set<String> move(String stagedFileName, String collisionName, boolean overwrite,
      String... alreadyPublished) throws Exception {
    Path tableDir = new Path(tmp.newFolder("target").getAbsolutePath());
    FileSystem fs = new HdfsRenameFileSystem(collisionName);
    fs.initialize(URI.create("file:///"), hiveConf);
    assertFalse(FileUtils.isNonAtomicRenameFs(fs));
    // create() calls exists() on the new file. Use a plain local filesystem so that
    // check does not wait for the other writer.
    RawLocalFileSystem local = new RawLocalFileSystem();
    local.initialize(URI.create("file:///"), hiveConf);
    for (String name : alreadyPublished) {
      local.create(new Path(tableDir, name)).close();
    }
    Path[] stagingDirs = stage(local, stagedFileName);

    SessionState parentSession = SessionState.get();
    ExecutorService pool = Executors.newFixedThreadPool(WRITERS);
    List<Future<Void>> futures = new ArrayList<>();
    try {
      for (int i = 0; i < WRITERS; i++) {
        final Path stagingDir = stagingDirs[i];
        futures.add(pool.submit(() -> {
          SessionState.setCurrentSessionState(parentSession);
          Hive.copyFiles(hiveConf, stagingDir, tableDir, fs, false, false, overwrite, null,
              false, false, false, false);
          return null;
        }));
      }

      int reportedSuccess = 0;
      List<Integer> silentlyLost = new ArrayList<>();
      for (int i = 0; i < WRITERS; i++) {
        try {
          futures.get(i).get(60, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
          continue;
        }
        reportedSuccess++;
        if (local.exists(new Path(stagingDirs[i], stagedFileName))) {
          silentlyLost.add(i);
        }
      }

      FileStatus[] published = fs.listStatus(tableDir, FileUtils.HIDDEN_FILES_PATH_FILTER);
      Set<String> names = new HashSet<>();
      for (FileStatus status : published) {
        names.add(status.getPath().getName());
      }

      assertEquals(names.toString(), WRITERS, reportedSuccess);
      assertTrue(silentlyLost + " still in staging; published " + names, silentlyLost.isEmpty());
      assertEquals(names.toString(), published.length, names.size());
      return names;
    } finally {
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  /**
   * Local files with HDFS rename: an existing destination returns false and the source stays
   * put. A missing {@code collisionName} waits until both writers have looked.
   */
  private static final class HdfsRenameFileSystem extends RawLocalFileSystem {
    private final String collisionName;
    private final CountDownLatch probed = new CountDownLatch(WRITERS);

    HdfsRenameFileSystem(String collisionName) {
      this.collisionName = collisionName;
    }

    @Override
    public boolean exists(Path path) throws IOException {
      boolean present = super.exists(path);
      if (!present && collisionName.equals(path.getName())) {
        probed.countDown();
        try {
          if (!probed.await(30, TimeUnit.SECONDS)) {
            throw new IOException("writers did not all reach the destination probe");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException(e);
        }
      }
      return present;
    }

    @Override
    public synchronized boolean rename(Path src, Path dst) throws IOException {
      if (super.exists(dst)) {
        return false;
      }
      return super.rename(src, dst);
    }
  }

  private Path nonAtomicDir(String name) throws IOException {
    return new Path(URI.create(NON_ATOMIC_SCHEME + "://" + tmp.newFolder(name).getAbsolutePath()));
  }

  private Path[] stage(FileSystem fs, String stagedFileName) throws IOException {
    Path[] stagingDirs = new Path[WRITERS];
    boolean nonAtomic = FileUtils.isNonAtomicRenameFs(fs);
    for (int i = 0; i < WRITERS; i++) {
      String name = "staging" + i;
      stagingDirs[i] = nonAtomic
          ? nonAtomicDir(name)
          : new Path(tmp.newFolder(name).getAbsolutePath());
      fs.create(new Path(stagingDirs[i], stagedFileName)).close();
    }
    return stagingDirs;
  }

  /**
   * Runs one overwrite move per staging directory. A writer that loses the rename is returned
   * as a failure; the others are left to finish.
   */
  private List<Throwable> copyAll(FileSystem fs, Path[] stagingDirs, Path tableDir, boolean overwrite)
      throws Exception {
    SessionState parentSession = SessionState.get();
    ExecutorService pool = Executors.newFixedThreadPool(stagingDirs.length);
    List<Future<Void>> futures = new ArrayList<>();
    List<Throwable> failures = new ArrayList<>();
    try {
      for (Path stagingDir : stagingDirs) {
        futures.add(pool.submit(() -> {
          SessionState.setCurrentSessionState(parentSession);
          Hive.copyFiles(hiveConf, stagingDir, tableDir, fs, false, false, overwrite, null,
              false, false, false, false);
          return null;
        }));
      }
      for (Future<Void> future : futures) {
        try {
          future.get(60, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
          failures.add(e.getCause() == null ? e : e.getCause());
        }
      }
      return failures;
    } finally {
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  private static Set<String> names(FileSystem fs, Path tableDir) throws IOException {
    Set<String> published = new HashSet<>();
    for (FileStatus status : fs.listStatus(tableDir, FileUtils.HIDDEN_FILES_PATH_FILTER)) {
      published.add(status.getPath().getName());
    }
    return published;
  }

  private static String messages(Throwable error) {
    StringBuilder text = new StringBuilder();
    for (Throwable current = error; current != null; current = current.getCause()) {
      if (current.getMessage() != null) {
        text.append(current.getMessage()).append('\n');
      }
    }
    return text.toString();
  }

  /**
   * Local files whose scheme is treated as non-atomic. {@code rename} copies onto the destination
   * and then deletes the source, so both names exist between those two calls.
   * {@code getUri} is what {@link FileUtils#isNonAtomicRenameFs} reads, and {@code getScheme}
   * is what the filesystem equality check reads.
   */
  private static class CopyDeleteLocalFileSystem extends RawLocalFileSystem {
    @Override
    public String getScheme() {
      return NON_ATOMIC_SCHEME;
    }

    @Override
    public URI getUri() {
      return URI.create(NON_ATOMIC_SCHEME + ":///");
    }

    /**
     * Object stores have no chmod. The local one can fork a process, which fails if the other
     * writer deletes the file first.
     */
    @Override
    public void setPermission(Path path, FsPermission permission) {
      // no-op
    }

    @Override
    public boolean rename(Path src, Path dst) throws IOException {
      if (!FileUtil.copy(this, src, this, dst, false, true, getConf())) {
        return false;
      }
      return delete(src, false);
    }
  }

  /** Copy-delete filesystem whose {@code rename} returns false and records the destination. */
  private static final class RenameReturnsFalseFs extends CopyDeleteLocalFileSystem {
    private int renames;

    @Override
    public boolean rename(Path src, Path dst) {
      renames++;
      return false;
    }
  }

  /** {@code rename} returns false and leaves the source where it is. */
  private static final class RenameReturnsFalseFileSystem extends RawLocalFileSystem {
    @Override
    public boolean rename(Path src, Path dst) {
      return false;
    }
  }
}
