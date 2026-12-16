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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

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
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.apache.parquet.hadoop.ParquetInputFormat;

class TestMapredParquetInputFormat {

  @TempDir
  java.nio.file.Path tmp;

  @Test
  void testDefaultConstructor() {
    new MapredParquetInputFormat();
  }

  @SuppressWarnings("unchecked")
  @Test
  void testConstructorWithParquetInputFormat() {
    new MapredParquetInputFormat(
        (ParquetInputFormat<ArrayWritable>) mock(ParquetInputFormat.class)
        );
  }

  /**
   * The input paths are listed as FileInputFormat lists them, by the S3A flat listing and by the walk: hidden files and
   * directories left out, subdirectories walked when recursive and kept as entries when not, a subdirectory the job
   * filter rejects left out with its files, an input file listed as itself.
   */
  @ParameterizedTest(name = "{0}, recursive={1}, filtered={2}")
  @MethodSource("listings")
  void testListsTheFilesFileInputFormatLists(Class<? extends FileSystem> fsClass, boolean recursive, boolean filtered)
      throws Exception {
    JobConf job = job(fsClass, recursive, inputs(tmp));
    if (filtered) {
      FileInputFormat.setInputPathFilter(job, NoUnionSubdirectories.class);
    }
    List<String> expected = listed(new PlainFileInputFormat().list(job));

    assertEquals(filtered ? 3 : 4, expected.size());
    assertEquals(expected, listed(new MapredParquetInputFormat().listStatus(job)));
  }

  static Stream<Arguments> listings() {
    return fileSystems().flatMap(fsClass -> Stream.of(true, false)
        .flatMap(recursive -> Stream.of(false, true).map(filtered -> Arguments.of(fsClass, recursive, filtered))));
  }

  /**
   * On S3A each subdirectory of a recursive input path is one listFiles call, a paged LIST whatever its depth. The
   * local listFiles, as HDFS's, lists every directory under it, the hidden ones too.
   */
  @Test
  void testListsS3aSubdirectoriesFlat() throws Exception {
    // p=1, its union subdirectory with _tmp, the second partition and the input file: .hive-staging is not listed
    assertListingCalls(job(S3aLocalFileSystem.class, true, inputs(tmp)), 1, 5);
  }

  /** A staging directory in an input path is skipped whole on S3A too, as a running or failed insert leaves it. */
  @Test
  void testSkipsStagingDirectoryOnS3a() throws Exception {
    java.nio.file.Path partition = tmp.resolve("p=1");
    java.nio.file.Path staging = partition.resolve(".hive-staging_hive_1").resolve("-ext-10000");
    Files.createDirectories(staging);
    for (int i = 0; i < 1000; i++) {
      Files.write(staging.resolve(String.format("%06d_0", i)), new byte[1]);
    }
    Files.write(partition.resolve("000000_0"), new byte[1]);
    // p=1 alone, where the staging directory is one entry
    assertListingCalls(job(S3aLocalFileSystem.class, true, new Path(partition.toUri())), 0, 1);
  }

  /** Elsewhere each directory but the hidden ones is listed, as FileInputFormat walks them. */
  @Test
  void testWalksOtherPaths() throws Exception {
    // p=1, its union subdirectory, the second partition and the input file
    assertListingCalls(job(CountingLocalFileSystem.class, true, inputs(tmp)), 0, 4);
  }

  /** The subdirectories of a walked input path are listed at once: each listing waits for the other to start. */
  @Test
  void testWalksSubdirectoriesInParallel() throws Exception {
    java.nio.file.Path table = tmp.resolve("t");
    for (String subdirectory : List.of("sub1", "sub2")) {
      Files.createDirectories(table.resolve(subdirectory));
      Files.write(table.resolve(subdirectory).resolve("a.parquet"), new byte[1]);
    }
    JobConf job = job(ConcurrentListingFileSystem.class, true, new Path(table.toUri()));
    assertEquals(2, new MapredParquetInputFormat().listStatus(job).length);
  }

  /** A subdirectory that fails to list fails the listing with its exception. */
  @Test
  void testFailedSubdirectoryListingIsRethrown() throws Exception {
    java.nio.file.Path table = tmp.resolve("t");
    Files.createDirectories(table.resolve("broken"));
    JobConf job = job(ConcurrentListingFileSystem.class, true, new Path(table.toUri()));
    IOException e = assertThrows(IOException.class, () -> new MapredParquetInputFormat().listStatus(job));
    assertEquals("Can't list broken", e.getMessage());
  }

  /** A missing input path fails with FileNotFoundException, which FetchOperator reads as an empty input. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("fileSystems")
  void testMissingInputPathIsNotFound(Class<? extends FileSystem> fsClass) {
    JobConf job = job(fsClass, true, new Path(tmp.resolve("p=1").toUri()));
    assertThrows(FileNotFoundException.class, () -> new MapredParquetInputFormat().listStatus(job));
  }

  static Stream<Named<Class<? extends FileSystem>>> fileSystems() {
    return Stream.<Class<? extends FileSystem>>of(CountingLocalFileSystem.class, S3aLocalFileSystem.class)
        .map(fsClass -> Named.of(fsClass.getSimpleName(), fsClass));
  }

  /** Lists the job's inputs and checks the calls made: no status call, as a glob of a path costs two requests. */
  private static void assertListingCalls(JobConf job, int flatListings, int listings) throws IOException {
    CountingLocalFileSystem.FLAT_LISTINGS.set(0);
    CountingLocalFileSystem.LISTINGS.set(0);
    CountingLocalFileSystem.STATUSES.set(0);

    new MapredParquetInputFormat().listStatus(job);
    assertEquals(0, CountingLocalFileSystem.STATUSES.get());
    assertEquals(flatListings, CountingLocalFileSystem.FLAT_LISTINGS.get());
    assertEquals(listings, CountingLocalFileSystem.LISTINGS.get());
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

  /** Lists a "sub" directory only once another is being listed too, and fails to list a "broken" one. */
  public static final class ConcurrentListingFileSystem extends LocalFileSystem {
    private static final CyclicBarrier SUBDIRECTORIES = new CyclicBarrier(2);

    @Override
    public RemoteIterator<LocatedFileStatus> listLocatedStatus(Path f) throws IOException {
      if (f.getName().equals("broken")) {
        throw new IOException("Can't list broken");
      }
      if (f.getName().startsWith("sub")) {
        try {
          SUBDIRECTORIES.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException();
        } catch (BrokenBarrierException | TimeoutException e) {
          throw new IOException("The subdirectories are listed one at a time", e);
        }
      }
      return super.listLocatedStatus(f);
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
