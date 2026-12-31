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

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.JavaUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.llap.io.api.LlapProxy;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.exec.mr.ExecMapper;
import org.apache.hadoop.hive.ql.io.CombineHiveInputFormat.CombineHiveInputSplit;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.ql.plan.PartitionDesc;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.hive.ql.io.orc.OrcFileStripeMergeInputFormat;
import org.apache.hadoop.hive.ql.io.orc.OrcMergeFilePrefetcher;
import org.apache.hadoop.mapred.FileSplit;
import org.apache.hadoop.mapred.InputFormat;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.Reporter;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.lib.CombineFileSplit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * CombineHiveRecordReader.
 *
 * @param <K>
 * @param <V>
 */
public class CombineHiveRecordReader<K extends WritableComparable, V extends Writable>
    extends HiveContextAwareRecordReader<K, V> {
  private static final Logger LOG = LoggerFactory.getLogger(CombineHiveRecordReader.class);

  private Map<Path, PartitionDesc> pathToPartInfo;
  /**
   * Prefetcher of the blob-store files of this combine split for an ORC stripe merge, shared by the per-file
   * readers of the split (created by the first one, handed on through preReader, closed by the last one).
   */
  private OrcMergeFilePrefetcher orcMergePrefetcher;
  private final int partition;
  private final int numPaths;

  public CombineHiveRecordReader(InputSplit split, Configuration conf,
      Reporter reporter, Integer partition, RecordReader preReader) throws IOException {
    super((JobConf)conf);
    CombineHiveInputSplit hsplit = split instanceof CombineHiveInputSplit ?
        (CombineHiveInputSplit) split :
        new CombineHiveInputSplit(jobConf, (CombineFileSplit) split);
    String inputFormatClassName = hsplit.inputFormatClassName();
    Class inputFormatClass = null;
    try {
      inputFormatClass = JavaUtils.loadClass(inputFormatClassName);
    } catch (ClassNotFoundException e) {
      throw new IOException("CombineHiveRecordReader: class not found "
          + inputFormatClassName);
    }
    InputFormat inputFormat = HiveInputFormat.getInputFormatFromCache(inputFormatClass, jobConf);
    MapWork mrwork = null;
    if (HiveConf.getBoolVar(conf, HiveConf.ConfVars.LLAP_IO_ENABLED, LlapProxy.isDaemon())) {
      try {
        // TODO : refactor this out
        if (pathToPartInfo == null) {
          mrwork = getMrWork(jobConf);
          pathToPartInfo = mrwork.getPathToPartitionInfo();
        }

        PartitionDesc part = extractSinglePartSpec(hsplit);
        inputFormat = HiveInputFormat.wrapForLlap(inputFormat, jobConf, part);
      } catch (HiveException e) {
        throw new IOException(e);
      }
    }

    this.partition = partition;
    this.numPaths = hsplit.getNumPaths();
    FileSplit inputSplit;
    // create a split for the given partition
    if (inputFormat instanceof CombineHiveInputFormat.MergeSplits) {
      mrwork = getMrWork(jobConf);
      inputSplit = ((CombineHiveInputFormat.MergeSplits) inputFormat).createMergeSplit(hsplit, partition,
          mrwork.getMergeSplitProperties());
    } else {
      inputSplit = new FileSplit(hsplit.getPaths()[partition],
          hsplit.getStartOffsets()[partition], hsplit.getLengths()[partition],
          hsplit.getLocations());
    }

    if (inputFormat instanceof OrcFileStripeMergeInputFormat) {
      // ORC stripe merge: fetch the split's blob-store files ahead of the writer. The first per-file reader
      // creates the prefetcher, later ones receive it through preReader (same mechanism as the footer buffer).
      if (preReader instanceof CombineHiveRecordReader) {
        orcMergePrefetcher = ((CombineHiveRecordReader) preReader).orcMergePrefetcher;
      }
      if (orcMergePrefetcher == null && partition == 0) {
        orcMergePrefetcher = OrcMergeFilePrefetcher.createIfApplicable(jobConf, hsplit.getPaths(),
            hsplit.getStartOffsets(), hsplit.getLengths());
      }
    }
    if (orcMergePrefetcher != null) {
      this.setRecordReader((RecordReader) ((OrcFileStripeMergeInputFormat) inputFormat).getRecordReader(inputSplit,
          jobConf, reporter, orcMergePrefetcher, partition));
    } else {
      this.setRecordReader(inputFormat.getRecordReader(inputSplit, jobConf, reporter));
    }

    this.initIOContext(inputSplit, jobConf, inputFormatClass, this.recordReader);

    //If current split is from the same file as preceding split and the preceding split has footerbuffer,
    //the current split should use the preceding split's footerbuffer in order to skip footer correctly.
    if (preReader instanceof CombineHiveRecordReader
        && ((CombineHiveRecordReader) preReader).getFooterBuffer() != null) {
      if (partition != 0 && hsplit.getPaths()[partition -1].equals(hsplit.getPaths()[partition]))
        this.setFooterBuffer(((CombineHiveRecordReader)preReader).getFooterBuffer());
    }
  }

  private PartitionDesc extractSinglePartSpec(CombineHiveInputSplit hsplit) throws IOException {
    PartitionDesc part = null;
    Map<Path, Path> cache = new HashMap<>();
    for (Path path : hsplit.getPaths()) {
      PartitionDesc otherPart = HiveFileFormatUtils.getFromPathRecursively(
          pathToPartInfo, path, cache);
      LOG.debug("Found spec for {} {} from {}", path, otherPart, pathToPartInfo);
      if (part == null) {
        part = otherPart;
      } else if (otherPart != part) { // Assume we should have the exact same object.
        // TODO: we could also compare the schema and SerDe, and pass only those to the call
        //       instead; most of the time these would be the same and LLAP IO can handle that.
        LOG.warn("Multiple partitions found; not going to pass a part spec to LLAP IO: {"
            + part.getPartSpec() + "} and {" + otherPart.getPartSpec() + "}");
        return null;
      }
    }
    return part;
  }

  private MapWork getMrWork(JobConf jobConf) {
    MapWork mrwork = (MapWork) Utilities.getMergeWork(jobConf);
    if (mrwork == null) {
      mrwork = Utilities.getMapWork(jobConf);
    }
    return mrwork;
  }

  @Override
  public void doClose() throws IOException {
    recordReader.close();
    if (orcMergePrefetcher != null && partition == numPaths - 1) {
      orcMergePrefetcher.close();
    }
  }

  @Override
  public K createKey() {
    return recordReader.createKey();
  }

  @Override
  public V createValue() {
    return recordReader.createValue();
  }

  @Override
  public long getPos() throws IOException {
    return recordReader.getPos();
  }

  @Override
  public float getProgress() throws IOException {
    if (isSorted) {
      return super.getProgress();
    }

    return recordReader.getProgress();
  }

  @Override
  public boolean doNext(K key, V value) throws IOException {
    if (ExecMapper.getDone()) {
      return false;
    }
    return super.doNext(key, value);
  }
}
