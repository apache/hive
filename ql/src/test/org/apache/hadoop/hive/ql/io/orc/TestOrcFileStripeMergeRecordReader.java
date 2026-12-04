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
package org.apache.hadoop.hive.ql.io.orc;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorFactory;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcConf;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;

public class TestOrcFileStripeMergeRecordReader {

  private static final int MAX_ROWS_PER_STRIPE = 5000;

  private static final long STRIPE_SIZE_BYTES = 128;

  private OrcFileKeyWrapper key;
  private OrcFileValueWrapper value;
  private Path tmpPath;
  private Configuration conf;
  private FileSystem fs;

  @Rule
  public TestName testCaseName = new TestName();

  @Before
  public void setup() throws IOException {
    conf = new Configuration();
    // ORC ≥2.x: orc.stripe.size.check.ratio triggers flushes when buffered tree bytes exceed ratio × orc.stripe.size
    // Setting it to 0 disables it.
    OrcConf.STRIPE_SIZE_CHECKRATIO.setDouble(conf, 0);
    // Maximum number of rows a Stripe can hold in ORC file.
    OrcConf.STRIPE_ROW_COUNT.setLong(conf, MAX_ROWS_PER_STRIPE);
    fs = FileSystem.getLocal(conf);
    key = new OrcFileKeyWrapper();
    value = new OrcFileValueWrapper();
    tmpPath  = prepareTmpPath();
    createOrcFile(MAX_ROWS_PER_STRIPE + 1);
  }

  @After
  public void tearDown() throws IOException {
    fs.delete(tmpPath, false);
  }

  @Test
  public void testSplitStartsWithNonZeroOffset() throws IOException {
    FileStatus fileStatus = fs.getFileStatus(tmpPath);
    long length = fileStatus.getLen();
    long offset = length / 2;

    // Check case for non-zero offset, the file will be skipped.
    FileSplit split = new FileSplit(tmpPath, offset, length, (String[]) null);
    OrcFileStripeMergeRecordReader reader = new OrcFileStripeMergeRecordReader(conf, split);
    reader.next(key, value);
    Assert.assertNull(key.getInputPath());
  }

  @Test
  public void testSplitStartsWithZeroOffset() throws IOException {
    FileStatus fileStatus = fs.getFileStatus(tmpPath);
    long length = fileStatus.getLen();
    // New split with zero offset, the file should be processed.
    FileSplit split = new FileSplit(tmpPath, 0, length, (String[]) null);
    OrcFileStripeMergeRecordReader reader = new OrcFileStripeMergeRecordReader(conf, split);
    // both stripes will be processed, first stripe has 5000 rows and second stripe has 1 row
    reader.next(key, value);
    Assert.assertEquals("InputPath", tmpPath, key.getInputPath());
    Assert.assertEquals("NumberOfValues", MAX_ROWS_PER_STRIPE,
        value.getStripeStatistics().getColStats(0).getNumberOfValues());
    reader.next(key, value);
    Assert.assertEquals("InputPath", tmpPath, key.getInputPath());
    Assert.assertEquals("NumberOfValues", 1L, value.getStripeStatistics().getColStats(0).getNumberOfValues());
    // we are done with the file, so expect null path
    Assert.assertFalse(reader.next(key, value));
    reader.close();
  }

  // ---------------------------------------------------------------------------------------------
  // Blob-store whole-file read (hive.merge.orcfile.blobstore.wholefile.read.*)
  // ---------------------------------------------------------------------------------------------

  private static final String BLOB_SCHEME = "countfs";

  /** Local file system under its own scheme that counts the calls the record reader makes on it. */
  public static class CountingRawLocalFileSystem extends RawLocalFileSystem {
    static final URI NAME = URI.create(BLOB_SCHEME + ":///");

    @Override
    public URI getUri() {
      return NAME;
    }

    @Override
    public String getScheme() {
      return BLOB_SCHEME;
    }
  }

  /**
   * Counts at the level the record reader talks to (one logical open of a checksummed local file is several
   * raw opens underneath, so counting in the raw layer would not reflect the caller's behaviour).
   */
  public static class CountingLocalFileSystem extends LocalFileSystem {
    static final AtomicInteger OPENS = new AtomicInteger();
    static final AtomicInteger GET_FILE_STATUS = new AtomicInteger();

    public CountingLocalFileSystem() {
      super(new CountingRawLocalFileSystem());
    }

    @Override
    public String getScheme() {
      return BLOB_SCHEME;
    }

    @Override
    public FSDataInputStream open(Path f, int bufferSize) throws IOException {
      OPENS.incrementAndGet();
      return super.open(f, bufferSize);
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
      GET_FILE_STATUS.incrementAndGet();
      return super.getFileStatus(f);
    }

    static void reset() {
      OPENS.set(0);
      GET_FILE_STATUS.set(0);
    }
  }

  private Configuration blobStoreConf(boolean enabled) {
    Configuration c = new Configuration(conf);
    c.set("fs." + BLOB_SCHEME + ".impl", CountingLocalFileSystem.class.getName());
    c.set(HiveConf.ConfVars.HIVE_BLOBSTORE_SUPPORTED_SCHEMES.varname, "s3,s3a,s3n," + BLOB_SCHEME);
    c.setBoolean(HiveConf.ConfVars.HIVE_MERGE_ORC_BLOBSTORE_WHOLEFILE_READ_ENABLED.varname, enabled);
    return c;
  }

  /** The same local file, addressed through the counting "blob store" scheme. */
  private Path blobPath() {
    return new Path(BLOB_SCHEME + "://" + new File(tmpPath.toUri().getPath()).getAbsolutePath());
  }

  private List<OrcFileValueWrapper> readAllStripes(Configuration c, FileSplit split) throws IOException {
    OrcFileStripeMergeRecordReader reader = new OrcFileStripeMergeRecordReader(c, split);
    List<OrcFileValueWrapper> stripes = new ArrayList<>();
    OrcFileKeyWrapper k = new OrcFileKeyWrapper();
    OrcFileValueWrapper v = new OrcFileValueWrapper();
    while (reader.next(k, v)) {
      Assert.assertEquals(split.getPath(), k.getInputPath());
      stripes.add(v);
      v = new OrcFileValueWrapper();
    }
    reader.close();
    return stripes;
  }

  /**
   * getFileStatus calls the local ChecksumFileSystem makes by itself for one openFile() with a supplied length
   * followed by a positional read of the whole file, i.e. exactly the I/O the whole-file read issues. (The
   * checksummed local stream stats the file on its own in open and in positional reads; S3A makes no such call
   * when the length is supplied.) Anything above this number would be a call made by the record reader itself.
   */
  private int statsPerWholeFileRead(Configuration c, Path p, long length) throws IOException {
    CountingLocalFileSystem.reset();
    try (FSDataInputStream in = org.apache.hadoop.util.functional.FutureIO.awaitFuture(p.getFileSystem(c).openFile(p)
        .opt(org.apache.hadoop.fs.Options.OpenFileOptions.FS_OPTION_OPENFILE_LENGTH, Long.toString(length))
        .build())) {
      in.readFully(0, new byte[(int) length]);
    }
    int perRead = CountingLocalFileSystem.GET_FILE_STATUS.get();
    Assert.assertEquals(1, CountingLocalFileSystem.OPENS.get());
    return perRead;
  }

  private static byte[] bytesOf(ByteBuffer b) {
    byte[] out = new byte[b.remaining()];
    b.duplicate().get(out);
    return out;
  }

  @Test
  public void testBlobStoreWholeFileReadOpensOnceAndCarriesStripeBytes() throws IOException {
    Configuration c = blobStoreConf(true);
    Path p = blobPath();
    long length = fs.getFileStatus(tmpPath).getLen();
    int statsPerWholeFileRead = statsPerWholeFileRead(c, p, length);
    CountingLocalFileSystem.reset();

    List<OrcFileValueWrapper> stripes = readAllStripes(c, new FileSplit(p, 0, length, (String[]) null));

    // exactly one open for the whole file and no getFileStatus of our own: the only ones are those the local
    // ChecksumFileSystem makes by itself for that open + read (S3A makes none when the length is supplied).
    Assert.assertEquals("opens", 1, CountingLocalFileSystem.OPENS.get());
    Assert.assertEquals("getFileStatus calls beyond the file system's own", statsPerWholeFileRead,
        CountingLocalFileSystem.GET_FILE_STATUS.get());
    int wholeFileStats = CountingLocalFileSystem.GET_FILE_STATUS.get();

    // the default reader on the same file: one open too, but strictly more getFileStatus calls (ORC asks for
    // the file size itself)
    CountingLocalFileSystem.reset();
    readAllStripes(blobStoreConf(false), new FileSplit(p, 0, length, (String[]) null));
    Assert.assertEquals("opens (default reader)", 1, CountingLocalFileSystem.OPENS.get());
    Assert.assertTrue("default reader must stat more than the whole-file read: "
        + CountingLocalFileSystem.GET_FILE_STATUS.get() + " vs " + wholeFileStats,
        CountingLocalFileSystem.GET_FILE_STATUS.get() > wholeFileStats);

    Assert.assertEquals(2, stripes.size());
    Assert.assertEquals(MAX_ROWS_PER_STRIPE, stripes.get(0).getStripeStatistics().getColStats(0).getNumberOfValues());
    Assert.assertEquals(1L, stripes.get(1).getStripeStatistics().getColStats(0).getNumberOfValues());
    Assert.assertTrue(stripes.get(1).isLastStripeInFile());
    // the stripe bytes handed to the operator are exactly the file's bytes at the stripe's offset
    try (FSDataInputStream in = fs.open(tmpPath)) {
      for (OrcFileValueWrapper v : stripes) {
        Assert.assertNotNull("stripe bytes must be carried in-process", v.getStripeData());
        byte[] expected = new byte[(int) v.getStripeInformation().getLength()];
        in.readFully(v.getStripeInformation().getOffset(), expected);
        Assert.assertArrayEquals(expected, bytesOf(v.getStripeData()));
      }
    }
  }

  @Test
  public void testDefaultReaderIsUsedOffBlobStoreAndWithKillSwitchOff() throws IOException {
    long length = fs.getFileStatus(tmpPath).getLen();

    // plain local scheme: not a blob store, no stripe bytes in the value
    for (OrcFileValueWrapper v : readAllStripes(conf, new FileSplit(tmpPath, 0, length, (String[]) null))) {
      Assert.assertNull(v.getStripeData());
    }

    // blob-store scheme but kill switch off: default reader, no stripe bytes
    Configuration off = blobStoreConf(false);
    List<OrcFileValueWrapper> stripes = readAllStripes(off, new FileSplit(blobPath(), 0, length, (String[]) null));
    Assert.assertEquals(2, stripes.size());
    for (OrcFileValueWrapper v : stripes) {
      Assert.assertNull(v.getStripeData());
    }
  }

  @Test
  public void testWholeFileReadSkippedAboveMaxSizeAndFallsBackOnWrongLength() throws IOException {
    long length = fs.getFileStatus(tmpPath).getLen();

    // file larger than the threshold: default reader
    Configuration small = blobStoreConf(true);
    small.set(HiveConf.ConfVars.HIVE_MERGE_ORC_BLOBSTORE_WHOLEFILE_READ_MAX_SIZE.varname, "1Kb");
    for (OrcFileValueWrapper v : readAllStripes(small, new FileSplit(blobPath(), 0, length, (String[]) null))) {
      Assert.assertNull(v.getStripeData());
    }

    // split length shorter than the real file (file split across tasks): the tail does not parse from the
    // truncated buffer, the reader falls back to the default path and still returns every stripe correctly
    Configuration c = blobStoreConf(true);
    List<OrcFileValueWrapper> stripes = readAllStripes(c, new FileSplit(blobPath(), 0, length - 7, (String[]) null));
    Assert.assertEquals(2, stripes.size());
    Assert.assertEquals(MAX_ROWS_PER_STRIPE, stripes.get(0).getStripeStatistics().getColStats(0).getNumberOfValues());
    for (OrcFileValueWrapper v : stripes) {
      Assert.assertNull(v.getStripeData());
    }
  }

  @Test
  public void testMergedFileFromCarriedStripeBytesReadsBackAllRows() throws IOException {
    // Mirror what OrcFileMergeOperator does with the carried bytes: append the stripes to a new writer and
    // check the merged file has the same rows as the input.
    Configuration c = blobStoreConf(true);
    long length = fs.getFileStatus(tmpPath).getLen();
    List<OrcFileValueWrapper> stripes = readAllStripes(c, new FileSplit(blobPath(), 0, length, (String[]) null));

    Reader source = OrcFile.createReader(fs, tmpPath);
    Path merged = new Path(tmpPath.getParent(), tmpPath.getName() + ".merged");
    fs.delete(merged, false);
    OrcFile.WriterOptions options = OrcFile.writerOptions(conf).inspector(source.getObjectInspector());
    options.compress(source.getCompressionKind());
    options.bufferSize(source.getCompressionSize());
    options.enforceBufferSize();
    options.version(source.getFileVersion());
    options.rowIndexStride(source.getRowIndexStride());
    Writer writer = OrcFile.createWriter(merged, options);
    for (OrcFileValueWrapper v : stripes) {
      ByteBuffer d = v.getStripeData();
      writer.appendStripe(d.array(), d.arrayOffset() + d.position(), d.remaining(), v.getStripeInformation(),
          v.getStripeStatistics());
    }
    writer.close();

    Reader result = OrcFile.createReader(fs, merged);
    Assert.assertEquals(source.getNumberOfRows(), result.getNumberOfRows());
    Assert.assertEquals(source.getStripes().size(), result.getStripes().size());
    Assert.assertEquals(source.getSchema(), result.getSchema());
    fs.delete(merged, false);
  }

  @Test
  public void testPrefetchedFilesAreServedFromMemoryWithOneOpenEach() throws IOException {
    Configuration c = blobStoreConf(true);
    // second input file: a copy of the first
    Path second = new Path(tmpPath.getParent(), tmpPath.getName() + ".2");
    fs.delete(second, false);
    org.apache.hadoop.fs.FileUtil.copy(fs, tmpPath, fs, second, false, conf);
    Path p0 = blobPath();
    Path p1 = new Path(BLOB_SCHEME + "://" + new File(second.toUri().getPath()).getAbsolutePath());
    long length = fs.getFileStatus(tmpPath).getLen();
    Path[] paths = { p0, p1 };
    long[] starts = { 0, 0 };
    long[] lengths = { length, length };

    OrcMergeFilePrefetcher prefetcher = OrcMergeFilePrefetcher.createIfApplicable(c, paths, starts, lengths);
    Assert.assertNotNull("two eligible blob-store files must be prefetched", prefetcher);
    CountingLocalFileSystem.reset();
    try {
      for (int i = 0; i < paths.length; i++) {
        OrcFileStripeMergeRecordReader reader = new OrcFileStripeMergeRecordReader(c,
            new FileSplit(paths[i], 0, length, (String[]) null), prefetcher, i);
        OrcFileKeyWrapper k = new OrcFileKeyWrapper();
        OrcFileValueWrapper v = new OrcFileValueWrapper();
        int stripes = 0;
        try (FSDataInputStream in = fs.open(i == 0 ? tmpPath : second)) {
          while (reader.next(k, v)) {
            Assert.assertEquals(paths[i], k.getInputPath());
            Assert.assertNotNull("prefetched stripe bytes", v.getStripeData());
            byte[] expected = new byte[(int) v.getStripeInformation().getLength()];
            in.readFully(v.getStripeInformation().getOffset(), expected);
            Assert.assertArrayEquals(expected, bytesOf(v.getStripeData()));
            stripes++;
            v = new OrcFileValueWrapper();
          }
        }
        Assert.assertEquals(2, stripes);
        reader.close();
      }
    } finally {
      prefetcher.close();
      fs.delete(second, false);
    }
    // one open per input file on the counted scheme (the verification reads above went through the plain local fs)
    Assert.assertEquals("opens on the blob-store scheme", 2, CountingLocalFileSystem.OPENS.get());
  }

  private void createOrcFile(int numberOfRows) throws IOException {
    ObjectInspector inspector;
    synchronized (TestOrcFileStripeMergeRecordReader.class) {
      inspector = ObjectInspectorFactory.getReflectionObjectInspector
          (StringIntIntIntRow.class, ObjectInspectorFactory.ObjectInspectorOptions.JAVA);
    }

    Writer writer = OrcFile.createWriter(tmpPath,
        OrcFile.writerOptions(conf)
            .inspector(inspector)
            .stripeSize(STRIPE_SIZE_BYTES)
            .compress(CompressionKind.ZLIB)
            .bufferSize(5000)
            .rowIndexStride(1000));

    Random rand = new Random(157);

    for (int i = 0; i < numberOfRows; i++) {
      writer.addRow(new StringIntIntIntRow(
          Integer.toBinaryString(i),
          rand.nextInt(),
          rand.nextInt(),
          rand.nextInt()
      ));
    }
    writer.close();
  }

  private Path prepareTmpPath() throws IOException {
    Path path = new Path(System.getProperty("test.tmp.dir",
        "target" + File.separator + "test" + File.separator + "tmp")
        + File.separator + "TestOrcFile." + testCaseName.getMethodName() + ".orc");
    fs.delete(path, false);
    return path;
  }

  public static class StringIntIntIntRow {

    Text string1 = new Text();
    int int1;
    int int2;
    int int3;

    StringIntIntIntRow(String string1, int int1, int int2, int int3) {
      this.string1.set(string1);
      this.int1 = int1;
      this.int2 = int2;
      this.int3 = int3;
    }
  }
}
