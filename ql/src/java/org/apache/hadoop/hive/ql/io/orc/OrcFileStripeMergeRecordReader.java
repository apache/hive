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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options.OpenFileOptions;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.BlobStorageUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.util.functional.FutureIO;
import org.apache.orc.OrcProto;
import org.apache.orc.StripeInformation;
import org.apache.orc.impl.OrcTail;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OrcFileStripeMergeRecordReader implements
    RecordReader<OrcFileKeyWrapper, OrcFileValueWrapper> {
  private static final Logger LOG = LoggerFactory.getLogger(OrcFileStripeMergeRecordReader.class);

  private final Reader reader;
  private final Path path;
  protected Iterator<StripeInformation> iter;
  protected List<OrcProto.StripeStatistics> stripeStatistics;
  private int stripeIdx;
  private boolean skipFile;
  /** The whole input file when it was fetched with a single read (blob store, small file); null otherwise. */
  private ByteBuffer fileData;

  public OrcFileStripeMergeRecordReader(Configuration conf, FileSplit split) throws IOException {
    this(conf, split, null, -1);
  }

  /**
   * @param prefetcher prefetcher of the enclosing combine split, or null; when it has the bytes of file
   *                   {@code index} they are used instead of reading the file here
   * @param index      position of this file in the combine split (for the prefetcher), or -1
   */
  public OrcFileStripeMergeRecordReader(Configuration conf, FileSplit split, OrcMergeFilePrefetcher prefetcher,
      int index) throws IOException {
    path = split.getPath();
    long start = split.getStart();
    // if the combined split has only part of the file split, the entire file will be handled by the mapper that
    // owns the start of file split.
    skipFile = start > 0; // skip the file if start is not 0
    if (!skipFile) {
      FileSystem fs = path.getFileSystem(conf);
      Reader fileReader = null;
      if (prefetcher != null && prefetcher.has(index)) {
        fileReader = openFromPrefetched(conf, fs, prefetcher, index, split.getLength());
      } else if (isWholeFileReadEligible(conf, path, split.getLength())) {
        fileReader = openFromWholeFile(conf, fs, split.getLength());
      }
      if (fileReader == null) {
        fileReader = OrcFile.createReader(path, OrcFile.readerOptions(conf).filesystem(fs));
      }
      this.reader = fileReader;
      this.iter = reader.getStripes().iterator();
      this.stripeIdx = 0;
      this.stripeStatistics = ((ReaderImpl) reader).getOrcProtoStripeStatistics();
    } else {
      reader = null;
    }
  }

  /**
   * Whole-file read applies to small files on a blob store only (hive.merge.orcfile.blobstore.wholefile.read.*):
   * there, every file system call is an HTTP round trip, so the default sequence of three HEAD and two GET
   * requests per file dominates the merge. On HDFS the default reader is used unchanged.
   */
  static boolean isWholeFileReadEligible(Configuration conf, Path path, long splitLength) {
    return splitLength > 0
        && HiveConf.getBoolVar(conf, HiveConf.ConfVars.HIVE_MERGE_ORC_BLOBSTORE_WHOLEFILE_READ_ENABLED)
        && splitLength <= HiveConf.getSizeVar(conf, HiveConf.ConfVars.HIVE_MERGE_ORC_BLOBSTORE_WHOLEFILE_READ_MAX_SIZE)
        && BlobStorageUtils.isBlobStoragePath(conf, path);
  }

  /**
   * Reads the whole file with one ranged GET, using the split length so the file system does not have to stat
   * the file first (S3A honours {@code fs.option.openfile.length}), builds the ORC tail from the buffer and
   * creates a reader that needs no further I/O; the stripe bytes are later served from the same buffer.
   * The split length is normally the file length for merge inputs (a merge task owns whole files). If it is
   * not (file split across tasks, truncated or grown file) the tail does not parse and this returns null so
   * the caller falls back to the default reader, which is the pre-existing behaviour.
   */
  private Reader openFromWholeFile(Configuration conf, FileSystem fs, long length) {
    try {
      byte[] data = readWholeFile(fs, path, length);
      Reader fileReader = openFromBuffer(conf, fs, data, length);
      LOG.debug("Read {} ({} bytes) with a single request for stripe merge", path, length);
      return fileReader;
    } catch (IOException | RuntimeException e) {
      LOG.info("Whole-file read of {} (split length {}) not usable, using the default ORC reader: {}", path, length,
          e.toString());
      fileData = null;
      return null;
    }
  }

  /** Same as {@link #openFromWholeFile} but with bytes fetched ahead of time by the split's prefetcher. */
  private Reader openFromPrefetched(Configuration conf, FileSystem fs, OrcMergeFilePrefetcher prefetcher, int index,
      long length) {
    try {
      byte[] data = prefetcher.take(index);
      Reader fileReader = openFromBuffer(conf, fs, data, length);
      LOG.debug("Using prefetched bytes of {} ({} bytes) for stripe merge", path, length);
      return fileReader;
    } catch (IOException | RuntimeException e) {
      LOG.info("Prefetched read of {} (split length {}) not usable, using the default ORC reader: {}", path, length,
          e.toString());
      fileData = null;
      return null;
    }
  }

  /**
   * Reads the whole file with one ranged GET. The length is passed to the file system so it does not have to
   * stat the file first (S3A honours {@code fs.option.openfile.length}).
   */
  static byte[] readWholeFile(FileSystem fs, Path path, long length) throws IOException {
    byte[] data = new byte[(int) length];
    try (FSDataInputStream in = FutureIO.awaitFuture(fs.openFile(path)
        .opt(OpenFileOptions.FS_OPTION_OPENFILE_LENGTH, Long.toString(length))
        .opt(OpenFileOptions.FS_OPTION_OPENFILE_READ_POLICY, OpenFileOptions.FS_OPTION_OPENFILE_READ_POLICY_WHOLE_FILE)
        .build())) {
      in.readFully(0, data);
    }
    return data;
  }

  /**
   * Builds the ORC tail from the whole-file buffer and creates a reader that needs no further I/O; the stripe
   * bytes are later served from the same buffer. Throws when the buffer is not a complete ORC file of the given
   * length (e.g. the split length is not the file length: file split across tasks, truncated or grown file),
   * so the caller falls back to the default reader, which is the pre-existing behaviour.
   */
  @SuppressWarnings("deprecation")
  private Reader openFromBuffer(Configuration conf, FileSystem fs, byte[] data, long length) throws IOException {
    if (data.length != length) {
      throw new IOException("Expected " + length + " bytes for " + path + " but got " + data.length);
    }
    // The buffer covers the whole file from offset 0, so every absolute offset in the tail (footer,
    // metadata, stripe statistics) resolves inside it.
    OrcTail tail = ReaderImpl.extractFileTail(ByteBuffer.wrap(data), length, -1);
    OrcFile.ReaderOptions options = OrcFile.readerOptions(conf).filesystem(fs);
    options.maxLength(length);
    options.orcTail(tail);
    Reader fileReader = OrcFile.createReader(path, options);
    fileData = ByteBuffer.wrap(data);
    return fileReader;
  }

  public Class<?> getKeyClass() {
    return OrcFileKeyWrapper.class;
  }

  public Class<?> getValueClass() {
    return OrcFileValueWrapper.class;
  }

  public OrcFileKeyWrapper createKey() {
    return new OrcFileKeyWrapper();
  }

  public OrcFileValueWrapper createValue() {
    return new OrcFileValueWrapper();
  }

  @Override
  public boolean next(OrcFileKeyWrapper key, OrcFileValueWrapper value) throws IOException {
    if (skipFile) {
      return false;
    }
    return nextStripe(key, value);
  }

  protected boolean nextStripe(OrcFileKeyWrapper keyWrapper, OrcFileValueWrapper valueWrapper)
      throws IOException {
    // missing stripe stats (old format). If numRows is 0 then its an empty file and no statistics
    // is present. We have to differentiate no stats (empty file) vs missing stats (old format).
    if ((stripeStatistics == null || stripeStatistics.isEmpty()) && reader.getNumberOfRows() > 0) {
      keyWrapper.setInputPath(path);
      keyWrapper.setIsIncompatFile(true);
      skipFile = true;
      return true;
    }

    // file split starts with 0 and hence this mapper owns concatenate of all stripes in the file.
    if (iter.hasNext()) {
      StripeInformation si = iter.next();
      valueWrapper.setStripeStatistics(stripeStatistics.get(stripeIdx));
      valueWrapper.setStripeInformation(si);
      if (fileData != null) {
        ByteBuffer stripe = fileData.duplicate();
        stripe.position((int) si.getOffset()).limit((int) (si.getOffset() + si.getLength()));
        valueWrapper.setStripeData(stripe.slice());
      } else {
        valueWrapper.setStripeData(null);
      }
      if (!iter.hasNext()) {
        valueWrapper.setLastStripeInFile(true);
        Map<String, ByteBuffer> userMeta = new HashMap<>();
        for(String key: reader.getMetadataKeys()) {
          userMeta.put(key, reader.getMetadataValue(key));
        }
        valueWrapper.setUserMetadata(userMeta);
      }
      keyWrapper.setInputPath(path);
      keyWrapper.setCompression(reader.getCompressionKind());
      keyWrapper.setCompressBufferSize(reader.getCompressionSize());
      keyWrapper.setFileVersion(reader.getFileVersion());
      keyWrapper.setWriterVersion(reader.getWriterVersion());
      keyWrapper.setRowIndexStride(reader.getRowIndexStride());
      keyWrapper.setFileSchema(reader.getSchema());
      stripeIdx++;
      return true;
    }

    return false;
  }

  /**
   * Default progress will be based on number of files processed.
   * @return 0.0 to 1.0 of the input byte range
   */
  public float getProgress() throws IOException {
    return 0.0f;
  }

  public long getPos() throws IOException {
    return 0;
  }

  protected void seek(long pos) throws IOException {
  }

  public long getStart() {
    return 0;
  }

  public void close() throws IOException {
    fileData = null;
    if (reader != null) {
      reader.close();
    }
  }

}
