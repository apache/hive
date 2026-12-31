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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hive.ql.io;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.io.orc.OrcFileStripeMergeInputFormat;
import org.apache.hadoop.hive.ql.io.orc.OrcInputFormat;
import org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.ql.plan.MapredWork;
import org.apache.hadoop.hive.ql.plan.PartitionDesc;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.util.ReflectionUtils;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Split generation for a merge planned by {@code ConditionalResolverMergeFiles} from a blob-store
 * manifest: when the plan carries the input file lengths, {@link CombineHiveInputFormat} must not
 * touch the file system at all (on an object store every call is an HTTP round trip), and when it
 * does not, it must still produce the same splits by listing.
 */
public class TestCombineHiveInputFormatMergeFromResolver {

  private static final String SCHEME = "countfs";

  /** Local file system under its own scheme that counts the metadata calls split generation makes. */
  public static class CountingRawLocalFileSystem extends RawLocalFileSystem {
    static final URI NAME = URI.create(SCHEME + ":///");
    static final AtomicInteger GET_FILE_STATUS = new AtomicInteger();
    static final AtomicInteger LIST_STATUS = new AtomicInteger();

    @Override
    public URI getUri() {
      return NAME;
    }

    @Override
    public String getScheme() {
      return SCHEME;
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
      GET_FILE_STATUS.incrementAndGet();
      return super.getFileStatus(f);
    }

    @Override
    public FileStatus[] listStatus(Path f) throws IOException {
      LIST_STATUS.incrementAndGet();
      return super.listStatus(f);
    }

    static void reset() {
      GET_FILE_STATUS.set(0);
      LIST_STATUS.set(0);
    }

    static int metadataCalls() {
      return GET_FILE_STATUS.get() + LIST_STATUS.get();
    }
  }

  public static class CountingLocalFileSystem extends LocalFileSystem {
    public CountingLocalFileSystem() {
      super(new CountingRawLocalFileSystem());
    }

    @Override
    public String getScheme() {
      return SCHEME;
    }
  }

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private JobConf job;
  private Path tmpDir;
  private List<Path> files;
  private Map<Path, Long> lengths;

  @Before
  public void setUp() throws IOException {
    job = new JobConf();
    job.set("fs." + SCHEME + ".impl", CountingLocalFileSystem.class.getName());
    // the shortcut is scoped to blob-store schemes; make the counting file system one of them
    job.set(HiveConf.ConfVars.HIVE_BLOBSTORE_SUPPORTED_SCHEMES.varname, "s3,s3a,s3n," + SCHEME);
    job.set(HiveConf.ConfVars.HIVE_EXECUTION_ENGINE.varname, "mr");
    // small enough that the 30-byte file is split and the small ones are combined
    job.setLong("mapreduce.input.fileinputformat.split.maxsize", 25);
    job.setLong("mapreduce.input.fileinputformat.split.minsize", 25);

    // The CTAS output directory is a hidden "_tmp." path, exactly as on a blob store.
    tmpDir = new Path(SCHEME + "://" + temporaryFolder.getRoot().getAbsolutePath(), "_tmp.-ext-10002");
    FileSystem fs = tmpDir.getFileSystem(job);
    fs.mkdirs(tmpDir);
    files = new ArrayList<>();
    lengths = new LinkedHashMap<>();
    long[] sizes = { 10, 20, 30 };
    for (int i = 0; i < sizes.length; i++) {
      Path file = new Path(tmpDir, "00000" + i + "_0");
      try (FSDataOutputStream out = fs.create(file)) {
        out.write(new byte[(int) sizes[i]]);
      }
      files.add(file);
      lengths.put(file, sizes[i]);
    }
  }

  private CombineHiveInputFormat<?, ?> newMergeInputFormat(Map<Path, Long> knownLengths) throws IOException {
    TableDesc tbl = new TableDesc(OrcInputFormat.class, OrcOutputFormat.class, new Properties());
    PartitionDesc partDesc = new PartitionDesc(tbl, null);
    partDesc.setInputFileFormatClass(OrcFileStripeMergeInputFormat.class);

    MapredWork mrwork = new MapredWork();
    MapWork work = mrwork.getMapWork();
    work.addPathToPartitionInfo(tmpDir, partDesc);
    work.addPathToAlias(tmpDir, tmpDir.toString());
    work.setMapperCannotSpanPartns(true);
    work.setIsMergeFromResolver(true);
    work.setUseInputPathsDirectly(true);
    work.setInputPaths(files);
    work.setInputFileLengths(knownLengths);
    Utilities.setMapRedWork(job, mrwork, new Path(temporaryFolder.newFolder("scratch").toURI()));

    FileInputFormat.setInputPaths(job, files.toArray(new Path[0]));
    return ReflectionUtils.newInstance(CombineHiveInputFormat.class, job);
  }

  private static void assertSplitsCoverFiles(InputSplit[] splits, List<Path> files, long totalLength) {
    assertTrue("expected at least one split", splits.length > 0);
    Set<Path> seen = new HashSet<>();
    long bytes = 0;
    for (InputSplit split : splits) {
      CombineHiveInputFormat.CombineHiveInputSplit hiveSplit = (CombineHiveInputFormat.CombineHiveInputSplit) split;
      seen.addAll(Arrays.asList(hiveSplit.getPaths()));
      for (long len : hiveSplit.getLengths()) {
        bytes += len;
      }
    }
    assertEquals(new HashSet<>(files), seen);
    assertEquals(totalLength, bytes);
  }

  @Test
  public void testKnownLengthsNeedNoFileSystemCalls() throws IOException {
    CombineHiveInputFormat<?, ?> inputFormat = newMergeInputFormat(lengths);
    CountingRawLocalFileSystem.reset();

    InputSplit[] splits = inputFormat.getSplits(job, 1);

    assertEquals("split generation must not stat or list anything when the plan carries the lengths",
        0, CountingRawLocalFileSystem.metadataCalls());
    assertSplitsCoverFiles(splits, files, 60);
  }

  @Test
  public void testWithoutLengthsFallsBackToListingAndProducesSameSplits() throws IOException {
    CombineHiveInputFormat<?, ?> inputFormat = newMergeInputFormat(null);
    CountingRawLocalFileSystem.reset();

    InputSplit[] splits = inputFormat.getSplits(job, 1);

    assertTrue("legacy plan without lengths is expected to list the files",
        CountingRawLocalFileSystem.metadataCalls() > 0);
    assertSplitsCoverFiles(splits, files, 60);
  }

  @Test
  public void testNonBlobStoreInputsAreListedAsBefore() throws IOException {
    // Same plan with lengths, but the scheme is not a blob store: HDFS-like inputs keep the
    // original listing behaviour even if lengths were present.
    job.set(HiveConf.ConfVars.HIVE_BLOBSTORE_SUPPORTED_SCHEMES.varname, "s3,s3a,s3n");
    CombineHiveInputFormat<?, ?> inputFormat = newMergeInputFormat(lengths);
    CountingRawLocalFileSystem.reset();

    InputSplit[] splits = inputFormat.getSplits(job, 1);

    assertTrue("non-blob-store inputs must still be listed",
        CountingRawLocalFileSystem.metadataCalls() > 0);
    assertSplitsCoverFiles(splits, files, 60);
  }

  @Test
  public void testToKnownFileStatusesRequiresEveryLength() {
    assertNull(CombineHiveInputFormat.toKnownFileStatuses(files, null));

    Map<Path, Long> partial = new LinkedHashMap<>(lengths);
    partial.remove(files.get(1));
    assertNull("a file without a known length must disable the shortcut",
        CombineHiveInputFormat.toKnownFileStatuses(files, partial));

    List<FileStatus> statuses = CombineHiveInputFormat.toKnownFileStatuses(files, lengths);
    assertEquals(files.size(), statuses.size());
    for (int i = 0; i < files.size(); i++) {
      assertEquals(files.get(i), statuses.get(i).getPath());
      assertEquals(lengths.get(files.get(i)).longValue(), statuses.get(i).getLen());
      assertTrue(statuses.get(i).isFile());
      // located, so Hadoop's CombineFileInputFormat does not ask the file system for block locations
      assertTrue(statuses.get(i) instanceof LocatedFileStatus);
      assertEquals(1, ((LocatedFileStatus) statuses.get(i)).getBlockLocations().length);
    }
  }
}
