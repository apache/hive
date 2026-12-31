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

package org.apache.hadoop.hive.ql.io.orc;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.util.Random;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for {@link OrcMergeFilePrefetcher}: eligibility, in-order hand-out, bounded window and error
 * propagation. Uses the counting "blob store" scheme of {@link TestOrcFileStripeMergeRecordReader}.
 */
public class TestOrcMergeFilePrefetcher {

  private static final String SCHEME = "countfs";

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private Configuration conf;
  private Path[] paths;
  private long[] starts;
  private long[] lengths;
  private byte[][] contents;

  @Before
  public void setUp() throws IOException {
    conf = new Configuration();
    conf.set("fs." + SCHEME + ".impl", TestOrcFileStripeMergeRecordReader.CountingLocalFileSystem.class.getName());
    conf.set(HiveConf.ConfVars.HIVE_BLOBSTORE_SUPPORTED_SCHEMES.varname, "s3,s3a,s3n," + SCHEME);
    Path dir = new Path(SCHEME + "://" + temporaryFolder.getRoot().getAbsolutePath(), "_tmp.-ext-10002");
    FileSystem fs = dir.getFileSystem(conf);
    fs.mkdirs(dir);
    Random rand = new Random(7);
    int n = 5;
    paths = new Path[n];
    starts = new long[n];
    lengths = new long[n];
    contents = new byte[n][];
    for (int i = 0; i < n; i++) {
      contents[i] = new byte[100 + i * 37];
      rand.nextBytes(contents[i]);
      paths[i] = new Path(dir, "00000" + i + "_0");
      try (FSDataOutputStream out = fs.create(paths[i])) {
        out.write(contents[i]);
      }
      lengths[i] = contents[i].length;
    }
  }

  @Test
  public void testNotApplicableCases() {
    Configuration oneThread = new Configuration(conf);
    oneThread.setInt(HiveConf.ConfVars.HIVE_MERGE_ORC_BLOBSTORE_PREFETCH_THREADS.varname, 1);
    assertNull("one thread disables prefetching",
        OrcMergeFilePrefetcher.createIfApplicable(oneThread, paths, starts, lengths));

    Configuration off = new Configuration(conf);
    off.setBoolean(HiveConf.ConfVars.HIVE_MERGE_ORC_BLOBSTORE_WHOLEFILE_READ_ENABLED.varname, false);
    assertNull("whole-file read off disables prefetching",
        OrcMergeFilePrefetcher.createIfApplicable(off, paths, starts, lengths));

    Configuration notBlob = new Configuration(conf);
    notBlob.set(HiveConf.ConfVars.HIVE_BLOBSTORE_SUPPORTED_SCHEMES.varname, "s3,s3a,s3n");
    assertNull("non-blob-store scheme is never prefetched",
        OrcMergeFilePrefetcher.createIfApplicable(notBlob, paths, starts, lengths));

    long[] offsetStarts = starts.clone();
    for (int i = 1; i < offsetStarts.length; i++) {
      offsetStarts[i] = 10; // only file 0 is a whole file
    }
    assertNull("fewer than two whole files: nothing worth prefetching",
        OrcMergeFilePrefetcher.createIfApplicable(conf, paths, offsetStarts, lengths));
  }

  @Test
  public void testHandsOutFilesInOrderWithBoundedWindow() throws IOException {
    boolean[] eligible = { true, true, true, true, true };
    // 1 thread -> window of 2 files ahead of the consumer
    OrcMergeFilePrefetcher prefetcher = new OrcMergeFilePrefetcher(conf, paths, lengths, eligible, 1);
    try {
      assertEquals("window of two scheduled up front", 2, prefetcher.scheduledCount());
      for (int i = 0; i < paths.length; i++) {
        assertTrue(prefetcher.has(i));
        assertArrayEquals(contents[i], prefetcher.take(i));
        assertTrue("never more than window files ahead of the consumer",
            prefetcher.scheduledCount() <= Math.min(paths.length, i + 1 + 2));
      }
      assertEquals(paths.length, prefetcher.scheduledCount());
      try {
        prefetcher.take(1);
        fail("a file can be taken only once");
      } catch (IOException expected) {
        // ok
      }
    } finally {
      prefetcher.close();
    }
    assertFalse("closed prefetcher has nothing", prefetcher.has(0));
  }

  @Test
  public void testIneligibleFilesAreSkippedAndFailuresAreReportedPerFile() throws IOException {
    Path[] withMissing = paths.clone();
    withMissing[2] = new Path(paths[2].getParent(), "does-not-exist");
    boolean[] eligible = { true, false, true, true, true };
    OrcMergeFilePrefetcher prefetcher = new OrcMergeFilePrefetcher(conf, withMissing, lengths, eligible, 2);
    try {
      assertFalse("ineligible file is read by its record reader, not prefetched", prefetcher.has(1));
      assertArrayEquals(contents[0], prefetcher.take(0));
      try {
        prefetcher.take(2);
        fail("missing file must surface as an IOException for that file only");
      } catch (IOException expected) {
        assertNotNull(expected.getMessage());
      }
      // later files are unaffected
      assertArrayEquals(contents[3], prefetcher.take(3));
      assertArrayEquals(contents[4], prefetcher.take(4));
    } finally {
      prefetcher.close();
    }
  }

  @Test
  public void testCreateIfApplicableUsesConfiguredThreadsAndEligibility() throws IOException {
    OrcMergeFilePrefetcher prefetcher = OrcMergeFilePrefetcher.createIfApplicable(conf, paths, starts, lengths);
    assertNotNull(prefetcher);
    try {
      for (int i = 0; i < paths.length; i++) {
        assertArrayEquals(contents[i], prefetcher.take(i));
      }
    } finally {
      prefetcher.close();
    }
  }
}
