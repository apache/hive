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

package org.apache.hadoop.hive.ql.plan;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests the blob-manifest handling of {@link ConditionalResolverMergeFiles}: the merge decision for a
 * blob-store CTAS output must be taken from the manifest alone, without one filesystem call per file.
 */
public class TestConditionalResolverMergeFiles {

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final ConditionalResolverMergeFiles resolver = new ConditionalResolverMergeFiles();

  private FileSystem spyLocalFs() throws IOException {
    return spy(FileSystem.getLocal(new HiveConf()));
  }

  private Path newDir(String name) throws IOException {
    return new Path(temporaryFolder.newFolder(name).toURI());
  }

  private static void writeManifest(FileSystem fs, Path dir, Path src, String... entryLines) throws IOException {
    try (FSDataOutputStream out = fs.create(new Path(dir, Utilities.BLOB_MANIFEST_FILE))) {
      out.writeBytes(src + System.lineSeparator());
      for (String line : entryLines) {
        out.writeBytes(line + System.lineSeparator());
      }
    }
  }

  @Test
  public void testManifestWithLengthsNeedsNoGetFileStatus() throws IOException {
    FileSystem fs = spyLocalFs();
    Path dir = newDir("withLengths");
    Path src = new Path(dir, "_tmp.-ext-10002");
    Path f0 = new Path(src, "000000_0");
    Path f1 = new Path(src, "000001_0");
    // The files deliberately do not exist: the resolver must not need them.
    writeManifest(fs, dir, src,
        f0 + Utilities.BLOB_MANIFEST_FIELD_SEPARATOR + "1000",
        f1 + Utilities.BLOB_MANIFEST_FIELD_SEPARATOR + "2500");

    List<FileStatus> statuses = resolver.getManifestFilePaths(fs, dir);

    // Opening the manifest itself may stat the manifest file (the local ChecksumFileSystem does);
    // what must never happen is a getFileStatus for the files listed in it.
    verify(fs, never()).getFileStatus(f0);
    verify(fs, never()).getFileStatus(f1);
    assertEquals(2, statuses.size());
    assertEquals(f0, statuses.get(0).getPath());
    assertEquals(1000L, statuses.get(0).getLen());
    assertTrue(statuses.get(0).isFile());
    assertEquals(f1, statuses.get(1).getPath());
    assertEquals(2500L, statuses.get(1).getLen());
  }

  @Test
  public void testLegacyManifestFallsBackToGetFileStatus() throws IOException {
    FileSystem fs = spyLocalFs();
    Path dir = newDir("legacy");
    Path src = new Path(dir, "_tmp.-ext-10002");
    Path f0 = new Path(src, "000000_0");
    Path f1 = new Path(src, "000001_0");
    try (FSDataOutputStream out = fs.create(f0)) {
      out.write(new byte[10]);
    }
    try (FSDataOutputStream out = fs.create(f1)) {
      out.write(new byte[30]);
    }
    // Manifest written by an older build: paths only.
    writeManifest(fs, dir, src, f0.toString(), f1.toString());

    List<FileStatus> statuses = resolver.getManifestFilePaths(fs, dir);

    verify(fs, times(1)).getFileStatus(f0);
    verify(fs, times(1)).getFileStatus(f1);
    assertEquals(2, statuses.size());
    assertEquals(10L, statuses.get(0).getLen());
    assertEquals(30L, statuses.get(1).getLen());
  }

  @Test
  public void testParentDirGroupingUsesPathsOnly() {
    Path p1 = new Path("s3a://bucket/db/t/_tmp.-ext-10002/part=1");
    Path p2 = new Path("s3a://bucket/db/t/_tmp.-ext-10002/part=2");
    List<FileStatus> statuses = Arrays.asList(
        new FileStatus(10, false, 0, 0, 0, new Path(p1, "000000_0")),
        new FileStatus(20, false, 0, 0, 0, new Path(p1, "000001_0")),
        new FileStatus(30, false, 0, 0, 0, new Path(p2, "000000_0")),
        new FileStatus(0, true, 0, 0, 0, p2));

    Map<FileStatus, List<FileStatus>> byParent = resolver.getParentDirToFileMap(statuses);

    assertEquals(2, byParent.size());
    assertEquals(2, byParent.get(new FileStatus(0, true, 0, 0, 0, p1)).size());
    assertEquals(1, byParent.get(new FileStatus(0, true, 0, 0, 0, p2)).size());
    for (FileStatus key : byParent.keySet()) {
      assertTrue(key.isDirectory());
      assertTrue(key.getPath().equals(p1) || key.getPath().equals(p2));
    }
  }
}
