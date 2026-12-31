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

package org.apache.hadoop.hive.ql.io.merge;

import java.io.IOException;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.BlobStorageUtils;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.mapred.FileInputFormat;
import org.apache.hadoop.mapred.InputSplit;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.RecordReader;
import org.apache.hadoop.mapred.Reporter;

public abstract class MergeFileInputFormat extends FileInputFormat {

  @Override
  public abstract RecordReader getRecordReader(InputSplit split, JobConf job,
      Reporter reporter) throws IOException;

  /**
   * Lists blob-store merge inputs with {@code hive.compute.splits.num.threads} threads instead of
   * Hadoop's single-threaded default (same approach as HIVE-29647 for Parquet). A merge planned
   * from a blob-store manifest names every file individually, and listing them one at a time is
   * one HTTP round trip per file on an object store. Inputs on other file systems (HDFS) are
   * listed exactly as before.
   */
  @Override
  protected FileStatus[] listStatus(JobConf job) throws IOException {
    Path[] inputPaths = getInputPaths(job);
    if (inputPaths.length > 0 && BlobStorageUtils.isBlobStoragePath(job, inputPaths[0])) {
      job.setInt(org.apache.hadoop.mapreduce.lib.input.FileInputFormat.LIST_STATUS_NUM_THREADS,
          Math.max(1, HiveConf.getIntVar(job, HiveConf.ConfVars.HIVE_COMPUTE_SPLITS_NUM_THREADS)));
    }
    return super.listStatus(job);
  }

}
