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
package org.apache.hadoop.hive.ql.io;

import java.io.File;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.fs.ContentSummary;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.conf.HiveConf.ConfVars;
import org.apache.hadoop.hive.conf.HiveConfForTest;
import org.apache.hadoop.hive.ql.Driver;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.exec.tez.HiveInputCounters;
import org.apache.hadoop.hive.ql.exec.tez.TezTask;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.ql.plan.MapredWork;
import org.apache.hadoop.hive.ql.plan.PartitionDesc;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;
import org.apache.tez.mapreduce.grouper.TezSplitGrouper;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Unittest for SymlinkTextInputFormat.
 */
public class TestSymlinkTextInputFormat {
  private static final Logger log =
      LoggerFactory.getLogger(TestSymlinkTextInputFormat.class);

  private JobConf job;
  private FileSystem fileSystem;
  private Path testDir;
  Reporter reporter;

  private Path dataDir1;
  private Path dataDir2;
  private Path symlinkDir;

  @Before
  public void setUp() throws IOException {
    job = new JobConf();
    fileSystem = FileSystem.getLocal(job);
    testDir = new Path(System.getProperty("test.tmp.dir", System.getProperty(
        "user.dir", new File(".").getAbsolutePath()))
        + "/TestSymlinkTextInputFormat");
    reporter = Reporter.NULL;
    fileSystem.delete(testDir, true);

    dataDir1 = new Path(testDir, "datadir1");
    dataDir2 = new Path(testDir, "datadir2");
    symlinkDir = new Path(testDir, "symlinkdir");

    MapWork mapWork = new MapWork();
    mapWork.addPathToPartitionInfo(testDir, new PartitionDesc(Utilities.defaultTd, null));
    Utilities.cacheMapWork(job, mapWork, testDir);
  }

  @After
  public void tearDown() throws IOException {
    Utilities.clearWorkMapForConf(job);
    fileSystem.delete(testDir, true);
  }

  /**
   * Tez should group both files referenced by a single symlink into one split.
   */
  @Test
  public void testCombine() throws Exception {
    Path file1 = new Path(dataDir1, "combinefile1_1");
    Path file2 = new Path(dataDir2, "combinefile2_1");
    writeTextFile(file1, "1\n2\n");
    writeTextFile(file2, "3\n4\n");
    Path symlink = new Path(symlinkDir, "symlink_file");
    writeSymlinkFile(symlink, file1, file2);

    HiveConf hiveConf = new HiveConfForTest(getClass());
    hiveConf.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, testDir.toString());
    hiveConf.setVar(HiveConf.ConfVars.HIVE_EXECUTION_ENGINE, "tez");
    hiveConf.setVar(HiveConf.ConfVars.HIVE_FETCH_TASK_CONVERSION, "none");
    hiveConf.setVar(HiveConf.ConfVars.HIVE_AUTHORIZATION_MANAGER,
        "org.apache.hadoop.hive.ql.security.authorization.plugin.sqlstd.SQLStdHiveAuthorizerFactory");
    hiveConf.setBoolVar(HiveConf.ConfVars.HIVE_SUPPORT_CONCURRENCY, false);
    // Symlink splits report zero length. Allow both to fit even with Hive's worst-case size estimate.
    hiveConf.setLong(TezSplitGrouper.TEZ_GROUPING_SPLIT_MAX_SIZE, Long.MAX_VALUE);

    String tblName = "text_symlink_text";
    SessionState session = SessionState.start(hiveConf);
    try (Driver drv = new Driver(hiveConf)) {
      drv.run("create table " + tblName + " (key int) stored as " +
          "inputformat 'org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat' " +
          "outputformat 'org.apache.hadoop.hive.ql.io.IgnoreKeyTextOutputFormat'");
      try {
        drv.run("load data local inpath '" + symlink + "' into table " + tblName);
        drv.compileAndRespond("select key*2 from " + tblName);
        TezTask task = (TezTask) drv.getPlan().getRootTasks().getFirst();
        drv.run();

        assertEquals(2, getInputCounter(task, HiveInputCounters.RAW_INPUT_SPLITS));
        assertEquals(1, getInputCounter(task, HiveInputCounters.GROUPED_INPUT_SPLITS));

        List<String> results = new ArrayList<>();
        drv.getResults(results);
        assertEquals(List.of("2", "4", "6", "8"), results.stream().sorted().toList());
      } finally {
        drv.run("drop table " + tblName);
      }
    } finally {
      session.close();
    }
  }

  private static long getInputCounter(TezTask task, HiveInputCounters counter) {
    String vertex = task.getMapWork().iterator().next().getName();
    String counterName = Utilities.getVertexCounterName(counter.name(), vertex);
    return task.getRuntimeContext().getCounter(HiveInputCounters.class.getName(), counterName);
  }

  /**
   * Test scenario: Two data directories, one symlink file that contains two
   * paths each point to a file in one of data directories.
   */
  @Test
  public void testAccuracy1() throws IOException {
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, testDir.toString());
    // First data dir, contains 2 files.

    FileSystem fs = dataDir1.getFileSystem(job);
    int symbolLinkedFileSize = 0;

    Path dir1_file1 = new Path(dataDir1, "file1");
    writeTextFile(dir1_file1,
                  "dir1_file1_line1\n" +
                  "dir1_file1_line2\n");

    symbolLinkedFileSize += fs.getFileStatus(dir1_file1).getLen();

    Path dir1_file2 = new Path(dataDir1, "file2");
    writeTextFile(dir1_file2,
                  "dir1_file2_line1\n" +
                  "dir1_file2_line2\n");

    // Second data dir, contains 2 files.

    Path dir2_file1 = new Path(dataDir2, "file1");
    writeTextFile(dir2_file1,
                  "dir2_file1_line1\n" +
                  "dir2_file1_line2\n");

    Path dir2_file2 = new Path(dataDir2, "file2");
    writeTextFile(dir2_file2,
                  "dir2_file2_line1\n" +
                  "dir2_file2_line2\n");

    symbolLinkedFileSize += fs.getFileStatus(dir2_file2).getLen();

    // A symlink file, contains first file from first dir and second file from
    // second dir.
    writeSymlinkFile(
        new Path(symlinkDir, "symlink_file"),
        new Path(dataDir1, "file1"),
        new Path(dataDir2, "file2"));

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();

    //test content summary
    ContentSummary cs = inputFormat.getContentSummary(symlinkDir, job);

    assertEquals(symbolLinkedFileSize, cs.getLength());
    assertEquals(2, cs.getFileCount());
    assertEquals(0, cs.getDirectoryCount());

    FileInputFormat.setInputPaths(job, symlinkDir);
    InputSplit[] splits = inputFormat.getSplits(job, 2);

    log.info("Number of splits: " + splits.length);

    // Read all values.
    List<String> received = new ArrayList<String>();
    for (InputSplit split : splits) {
      RecordReader<LongWritable, Text> reader =
          inputFormat.getRecordReader(split, job, reporter);

      LongWritable key = reader.createKey();
      Text value = reader.createValue();
      while (reader.next(key, value)) {
        received.add(value.toString());
      }
      reader.close();
    }

    List<String> expected = new ArrayList<String>();
    expected.add("dir1_file1_line1");
    expected.add("dir1_file1_line2");
    expected.add("dir2_file2_line1");
    expected.add("dir2_file2_line2");

    assertEquals(expected, received);
  }

  /**
   * Scenario: Empty input directory, i.e. no symlink file.
   *
   * Expected: Should return empty result set without any exception.
   */
  @Test
  public void testAccuracy2() throws IOException {
    fileSystem.mkdirs(symlinkDir);

    FileInputFormat.setInputPaths(job, symlinkDir);

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();

    ContentSummary cs = inputFormat.getContentSummary(symlinkDir, job);

    assertEquals(0, cs.getLength());
    assertEquals(0, cs.getFileCount());
    assertEquals(0, cs.getDirectoryCount());

    InputSplit[] splits = inputFormat.getSplits(job, 2);

    log.info("Number of splits: " + splits.length);

    // Read all values.
    List<String> received = new ArrayList<String>();
    for (InputSplit split : splits) {
      RecordReader<LongWritable, Text> reader =
          inputFormat.getRecordReader(split, job, reporter);

      LongWritable key = reader.createKey();
      Text value = reader.createValue();
      while (reader.next(key, value)) {
        received.add(value.toString());
      }
      reader.close();
    }

    List<String> expected = new ArrayList<String>();

    assertEquals(expected, received);
  }

  /**
   * Scenario: No job input paths.
   * Expected: IOException with proper message.
   */
  @Test
  public void testFailure() {
    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();

    try {
      inputFormat.getSplits(job, 2);
      fail("IOException expected if no job input paths specified.");
    } catch (IOException e) {
      assertEquals("Incorrect exception message for no job input paths error.",
                   "No input paths specified in job.",
                   e.getMessage());
    }
  }

  /**
   * Writes the given string to the given file.
   */
  private void writeTextFile(Path file, String content) throws IOException {
    OutputStreamWriter writer = new OutputStreamWriter(fileSystem.create(file));
    writer.write(content);
    writer.close();
  }

  /**
   * Writes a symlink file that contains given list of paths.
   *
   * @param symlinkFile
   * The symlink file to write.
   *
   * @param paths
   * The list of paths to write to the symlink file.
   */
  private void writeSymlinkFile(Path symlinkFile, Path...paths)
      throws IOException {
    OutputStreamWriter writer =
        new OutputStreamWriter(fileSystem.create(symlinkFile));
    for (Path path : paths) {
      writer.write(path.toString());
      writer.write("\n");
    }
    writer.close();
  }

  @Test
  public void testTargetOutsideOfAllowedPaths() throws IOException {
    writeTextFile(new Path(dataDir1, "file1"), "dir1_file1_line1\n");
    writeSymlinkFile(new Path(symlinkDir, "symlink_file"), new Path(dataDir1, "file1"));

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertRejected(
        assertThrows(IOException.class, () -> inputFormat.getSplits(job, 2)).getCause()
    );
    assertRejected(
        assertThrows(IOException.class, () -> inputFormat.getContentSummary(symlinkDir, job)).getCause()
    );
  }

  @Test
  public void testTargetEscapingAllowedPath() throws IOException {
    writeTextFile(new Path(dataDir2, "file2"), "dir2_file2_line1\n");
    // Allowed root is dataDir1, but ".." leads to dataDir2.
    writeTextFile(new Path(symlinkDir, "symlink_file"), dataDir1 + "/../datadir2/file2\n");
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertRejected(assertThrows(IOException.class, () -> inputFormat.getSplits(job, 2)).getCause());
  }

  /** A target with an unknown scheme is rejected as outside the allowed locations, not as a missing filesystem. */
  @Test
  public void testUnknownSchemeTargetRejectedByAllowlist() throws IOException {
    writeTextFile(new Path(symlinkDir, "symlink_file"), "unknownfs://custom:1234/abc\n");

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    // A filesystem lookup for "unknownfs" would fail with "No FileSystem for scheme".
    // Getting "is outside of the allowed locations" instead means the check ran first.
    assertRejected(assertThrows(IOException.class, () -> inputFormat.getSplits(job, 2)).getCause());
  }

  /** A target on an allowed non-default filesystem is listed with its own filesystem. */
  @Test
  public void testTargetOnOtherAllowedFileSystem() throws IOException {
    job.set("fs.pfile.impl", "org.apache.hadoop.fs.ProxyLocalFileSystem");
    writeTextFile(new Path(dataDir1, "file1"), "dir1_file1_line1\n");
    Path pfileDir1 = new Path("pfile", null, dataDir1.toUri().getPath());
    writeSymlinkFile(new Path(symlinkDir, "symlink_file"), new Path(pfileDir1, "file1"));
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, pfileDir1.toString());

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertEquals(1, inputFormat.getContentSummary(symlinkDir, job).getFileCount());
  }

  /** Relative or unknown-scheme entries in the allowed paths don't affect the valid ones. */
  @Test
  public void testInvalidAllowedPathIgnored() throws IOException {
    writeTextFile(new Path(dataDir1, "file1"), "dir1_file1_line1\n");
    writeSymlinkFile(new Path(symlinkDir, "symlink_file"), new Path(dataDir1, "file1"));
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname,
        "unknownfs://custom:1234/abc,relative/dir," + dataDir1);

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertEquals(1, inputFormat.getContentSummary(symlinkDir, job).getFileCount());
  }

  @Test
  public void testReworkRejectsTargetOutsideOfAllowedPaths() throws IOException {
    writeTextFile(new Path(dataDir2, "file2"), "dir2_file2_line1\n");
    Path symlinkFile = new Path(dataDir1, "symlink_file");
    writeTextFile(symlinkFile, new Path(dataDir2, "file2") + "\n");

    MapredWork work = symlinkWork(symlinkFile);
    HiveConf hiveConf = new HiveConf(TestSymlinkTextInputFormat.class);

    assertRejected(assertThrows(IOException.class, () -> new SymbolicInputFormat().rework(hiveConf, work)));
  }

  @Test
  public void testTargetGlobEscapingAllowedPath() throws IOException {
    writeTextFile(new Path(dataDir2, "file2"), "dir2_file2_line1\n");
    // The line starts with dataDir1, but the glob {../datadir2/file2} matches a file in dataDir2.
    writeTextFile(new Path(symlinkDir, "symlink_file"), dataDir1 + "/{../datadir2/file2}\n");
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertRejected(assertThrows(IOException.class, () -> inputFormat.getSplits(job, 2)).getCause());
  }

  /** A directory literally named "{.." passes the root check, but globbing it again would match outside the root. */
  @Test
  public void testTargetGlobEscapingAllowedPathOnSecondExpansion() throws IOException {
    writeTextFile(new Path(dataDir2, "file2"), "dir2_file2_line1\n");
    // A file literally at dataDir1/{../datadir2/file2}, matched by the line below with backslash-escaped braces.
    writeTextFile(new Path(new Path(new Path(dataDir1, "{.."), "datadir2"), "file2}"), "dir1_braces_line1\n");
    writeTextFile(new Path(symlinkDir, "symlink_file"), dataDir1 + "/\\{../datadir2/file2\\}\n");
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    // The match is dataDir1/{../datadir2/file2}, which would be globbed again when read.
    Throwable error = assertThrows(IOException.class, () -> inputFormat.getSplits(job, 2)).getCause();
    assertTrue("Unexpected error: " + error, error.getMessage().contains("matches a path with glob metacharacters"));
  }

  /** A glob in the directory name is rejected even if it would expand to the allowed root. */
  @Test
  public void testTargetGlobInAllowedRootNameRejected() throws IOException {
    writeTextFile(new Path(dataDir1, "file1"), "dir1_file1_line1\n");
    // The line matches dataDir1/file1 only after expansion, but its text is not under dataDir1.
    writeTextFile(new Path(symlinkDir, "symlink_file"), dataDir1.getParent() + "/datadir*/file1\n");
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertRejected(assertThrows(IOException.class, () -> inputFormat.getSplits(job, 2)).getCause());
  }

  @Test
  public void testTargetGlobWithinAllowedPath() throws IOException {
    writeTextFile(new Path(dataDir1, "file1"), "dir1_file1_line1\n");
    writeTextFile(new Path(dataDir1, "file2"), "dir1_file2_line1\n");
    writeTextFile(new Path(symlinkDir, "symlink_file"), dataDir1 + "/file*\n");
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertEquals(2, inputFormat.getSplits(job, 2).length);
    assertEquals(2, inputFormat.getContentSummary(symlinkDir, job).getFileCount());
  }

  @Test
  public void testTargetMatchingNothing() throws IOException {
    writeTextFile(new Path(symlinkDir, "symlink_file"), dataDir1 + "/file*\n");
    job.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());

    SymlinkTextInputFormat inputFormat = new SymlinkTextInputFormat();
    FileInputFormat.setInputPaths(job, symlinkDir);

    assertThrows(IOException.class, () -> inputFormat.getSplits(job, 2));
    assertThrows(IOException.class, () -> inputFormat.getContentSummary(symlinkDir, job));
  }

  @Test
  public void testReworkRejectsGlobEscapingAllowedPath() throws IOException {
    writeTextFile(new Path(dataDir2, "file2"), "dir2_file2_line1\n");
    Path symlinkFile = new Path(dataDir1, "symlink_file");
    writeTextFile(symlinkFile, dataDir1 + "/{../datadir2/file2}\n");

    MapredWork work = symlinkWork(symlinkFile);
    HiveConf hiveConf = new HiveConf(TestSymlinkTextInputFormat.class);
    hiveConf.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());

    assertRejected(assertThrows(IOException.class, () -> new SymbolicInputFormat().rework(hiveConf, work)));
  }

  @Test
  public void testReworkSkipsTargetMatchingNothing() throws IOException {
    Path symlinkFile = new Path(dataDir1, "symlink_file");
    writeTextFile(symlinkFile, dataDir1 + "/nofile*\n");

    MapredWork work = symlinkWork(symlinkFile);
    HiveConf hiveConf = new HiveConf(TestSymlinkTextInputFormat.class);
    hiveConf.set(ConfVars.HIVE_SYMLINK_ALLOWED_TARGET_PATHS.varname, dataDir1.toString());
    new SymbolicInputFormat().rework(hiveConf, work);

    assertTrue(work.getMapWork().getPathToPartitionInfo().isEmpty());
  }

  private void assertRejected(Throwable error) {
    assertTrue("Unexpected error: " + error, error.getMessage().contains("is outside of the allowed locations"));
  }

  private MapredWork symlinkWork(Path symlinkFile) {
    PartitionDesc partDesc = new PartitionDesc(Utilities.defaultTd, null);
    partDesc.setInputFileFormatClass(SymlinkTextInputFormat.class);
    MapredWork work = new MapredWork();
    work.getMapWork().addPathToPartitionInfo(symlinkFile, partDesc);
    return work;
  }
}
