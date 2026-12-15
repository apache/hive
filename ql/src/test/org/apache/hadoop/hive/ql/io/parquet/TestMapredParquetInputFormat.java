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
package org.apache.hadoop.hive.ql.io.parquet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.io.ArrayWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;
import org.junit.Test;

import org.apache.parquet.hadoop.ParquetInputFormat;

public class TestMapredParquetInputFormat {
  @Test
  public void testDefaultConstructor() {
    new MapredParquetInputFormat();
  }

  @SuppressWarnings("unchecked")
  @Test
  public void testConstructorWithParquetInputFormat() {
    new MapredParquetInputFormat(
        (ParquetInputFormat<ArrayWritable>) mock(ParquetInputFormat.class)
        );
  }

  /**
   * The input paths are listed as FileInputFormat lists them, by the S3A flat listing and by the walk: hidden files and
   * directories left out, subdirectories walked when recursive and kept as entries when not, a subdirectory the job
   * filter rejects left out with its files, an input file listed as itself.
   */
  @Test
  public void testListsTheFilesFileInputFormatLists() throws Exception {
    java.nio.file.Path root = Files.createTempDirectory("parquet-list");
    try {
      Path[] inputs = inputs(root);
      for (Class<? extends FileSystem> fsClass : List.of(CountingLocalFileSystem.class, S3aLocalFileSystem.class)) {
        for (boolean recursive : new boolean[] {true, false}) {
          for (boolean filtered : new boolean[] {false, true}) {
            JobConf job = job(fsClass, recursive, inputs);
            if (filtered) {
              FileInputFormat.setInputPathFilter(job, NoUnionSubdirectories.class);
            }
            List<String> expected = listed(new PlainFileInputFormat().list(job));

            assertEquals(filtered ? 3 : 4, expected.size());
            assertEquals(fsClass.getSimpleName(), expected, listed(new MapredParquetInputFormat().listStatus(job)));
          }
        }
      }
    } finally {
      FileSystem.getLocal(new JobConf()).delete(new Path(root.toUri()), true);
    }
  }

  /**
   * On S3A each recursive input path is one listFiles call, a paged LIST whatever its depth. The local listFiles, as
   * HDFS's, lists every directory, the hidden ones too.
   */
  @Test
  public void testListsS3aPathsFlat() throws Exception {
    // .hive-staging and _tmp are listed too
    assertListingCalls(S3aLocalFileSystem.class, 3, 6);
  }

  /** Elsewhere each directory but the hidden ones is listed, as FileInputFormat walks them. */
  @Test
  public void testWalksOtherPaths() throws Exception {
    // p=1, its union subdirectory, the second partition and the input file
    assertListingCalls(CountingLocalFileSystem.class, 0, 4);
  }

  /** A missing input path fails with FileNotFoundException, which FetchOperator reads as an empty input. */
  @Test
  public void testMissingInputPathIsNotFound() throws Exception {
    java.nio.file.Path root = Files.createTempDirectory("parquet-list-missing");
    try {
      Path[] inputs = {new Path(root.resolve("p=1").toUri())};
      for (Class<? extends FileSystem> fsClass : List.of(CountingLocalFileSystem.class, S3aLocalFileSystem.class)) {
        JobConf job = job(fsClass, true, inputs);
        assertThrows(FileNotFoundException.class, () -> new MapredParquetInputFormat().listStatus(job));
      }
    } finally {
      FileSystem.getLocal(new JobConf()).delete(new Path(root.toUri()), true);
    }
  }

  /** Lists the inputs recursively and checks the calls made: no status call, as a glob of a path costs two requests. */
  private static void assertListingCalls(Class<? extends FileSystem> fsClass, int flatListings, int listings)
      throws Exception {
    java.nio.file.Path root = Files.createTempDirectory("parquet-list-calls");
    try {
      JobConf job = job(fsClass, true, inputs(root));
      CountingLocalFileSystem.FLAT_LISTINGS.set(0);
      CountingLocalFileSystem.LISTINGS.set(0);
      CountingLocalFileSystem.STATUSES.set(0);

      new MapredParquetInputFormat().listStatus(job);
      assertEquals(0, CountingLocalFileSystem.STATUSES.get());
      assertEquals(flatListings, CountingLocalFileSystem.FLAT_LISTINGS.get());
      assertEquals(listings, CountingLocalFileSystem.LISTINGS.get());
    } finally {
      FileSystem.getLocal(new JobConf()).delete(new Path(root.toUri()), true);
    }
  }

  private static JobConf job(Class<? extends FileSystem> fsClass, boolean recursive, Path... inputs) {
    JobConf job = new JobConf();
    FileInputFormat.setInputPaths(job, inputs);
    job.setBoolean(FileInputFormat.INPUT_DIR_RECURSIVE, recursive);
    job.setClass("fs.file.impl", fsClass, FileSystem.class);
    job.setBoolean("fs.file.impl.disable.cache", true);
    return job;
  }

  /**
   * Two partition directories under a hidden ancestor, with hidden files, a hidden and a union subdirectory, and a
   * file. The second partition's name holds regex characters, and its path has no scheme.
   */
  private static Path[] inputs(java.nio.file.Path root) throws IOException {
    java.nio.file.Path table = root.resolve("_tmp_space.db").resolve("t");
    java.nio.file.Path p1 = table.resolve("p=1");
    java.nio.file.Path union = p1.resolve("HIVE_UNION_SUBDIR_1");
    java.nio.file.Path p2 = table.resolve("p=a+(b");
    for (java.nio.file.Path dir : Arrays.asList(p1.resolve(".hive-staging"), union.resolve("_tmp"), p2)) {
      Files.createDirectories(dir);
    }
    Files.write(p1.resolve("a.parquet"), new byte[10]);
    Files.write(p1.resolve("_SUCCESS"), new byte[0]);
    Files.write(p1.resolve(".a.parquet.swp"), new byte[1]);
    Files.write(p1.resolve(".hive-staging").resolve("b.parquet"), new byte[2]);
    Files.write(union.resolve("c.parquet"), new byte[3]);
    Files.write(union.resolve("_tmp").resolve("d.parquet"), new byte[4]);
    Files.write(p2.resolve("e.parquet"), new byte[5]);
    Files.write(table.resolve("f.parquet"), new byte[6]);
    return new Path[] {new Path(p1.toUri()), new Path(p2.toString()), new Path(table.resolve("f.parquet").toUri())};
  }

  private static List<String> listed(FileStatus[] statuses) {
    return Arrays.stream(statuses)
        .map(status -> status.getPath().toUri().getPath() + (status.isDirectory() ? "/" : " " + status.getLen()))
        .sorted()
        .toList();
  }

  private static final class PlainFileInputFormat extends FileInputFormat<NullWritable, ArrayWritable> {
    FileStatus[] list(JobConf job) throws IOException {
      return listStatus(job);
    }

    @Override
    public RecordReader<NullWritable, ArrayWritable> getRecordReader(InputSplit split, JobConf conf,
        Reporter reporter) {
      throw new UnsupportedOperationException();
    }
  }

  /** A job filter that rejects the union subdirectories. */
  public static final class NoUnionSubdirectories implements PathFilter {
    @Override
    public boolean accept(Path path) {
      return !path.getName().startsWith("HIVE_UNION_SUBDIR");
    }
  }

  /** Counts the listing and status calls made on it. */
  public static class CountingLocalFileSystem extends LocalFileSystem {
    static final AtomicInteger FLAT_LISTINGS = new AtomicInteger();
    static final AtomicInteger LISTINGS = new AtomicInteger();
    static final AtomicInteger STATUSES = new AtomicInteger();

    @Override
    public RemoteIterator<LocatedFileStatus> listFiles(Path f, boolean recursive) throws IOException {
      FLAT_LISTINGS.incrementAndGet();
      return super.listFiles(f, recursive);
    }

    @Override
    public RemoteIterator<LocatedFileStatus> listLocatedStatus(Path f) throws IOException {
      LISTINGS.incrementAndGet();
      return super.listLocatedStatus(f);
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
      STATUSES.incrementAndGet();
      return super.getFileStatus(f);
    }

    @Override
    public FileStatus[] globStatus(Path pathPattern, PathFilter filter) throws IOException {
      STATUSES.incrementAndGet();
      return super.globStatus(pathPattern, filter);
    }
  }

  /** A local file system that lists as S3A: FileUtils.isS3a picks the flat listing for it. */
  public static final class S3aLocalFileSystem extends CountingLocalFileSystem {
    @Override
    public String getScheme() {
      return "s3a";
    }
  }
}
