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

import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

/**
 * Fetches the small blob-store input files of an ORC stripe-merge split ahead of the writer.
 *
 * The merge task appends the files of its combine split strictly one after another, and on an object store
 * each file is one HTTP round trip even when read with a single GET (HIVE-30318). Reading is latency bound,
 * not bandwidth bound, so overlapping the GETs of the next files with the append of the current one brings the
 * task to the time it takes on HDFS. The prefetcher keeps a bounded window of files in flight or ready, so the
 * memory held ahead of the writer is at most {@code window x hive.merge.orcfile.blobstore.wholefile.read.max.size}.
 *
 * Files are handed out strictly in split order: {@link #take(int)} returns the bytes of file {@code index}
 * and lets the window advance. A fetch failure is reported from {@code take} for that file only; the caller
 * then reads the file the default way, so prefetching can cost time but never correctness.
 *
 * Only files that qualify for the whole-file read are prefetched (see
 * {@link OrcFileStripeMergeRecordReader#isWholeFileReadEligible}); others are read by their record reader as
 * before. Instances are created per task by {@code CombineHiveRecordReader} and are not thread-safe beyond
 * the internal pool.
 */
public final class OrcMergeFilePrefetcher implements Closeable {

  private static final Logger LOG = LoggerFactory.getLogger(OrcMergeFilePrefetcher.class);
  private static final AtomicInteger POOL_ID = new AtomicInteger();

  private final Configuration conf;
  private final Path[] paths;
  private final long[] lengths;
  private final boolean[] eligible;
  private final Future<byte[]>[] inFlight;
  private final ExecutorService pool;
  private final int window;
  /** Next file index that has not been scheduled yet. */
  private int nextToSchedule;
  /** Highest index handed out so far, plus one. */
  private int consumed;
  private boolean closed;

  /**
   * @return a prefetcher for the given combine split, or null when prefetching does not apply (feature off,
   *         fewer than two threads configured, or no file of the split qualifies for the whole-file read).
   */
  public static OrcMergeFilePrefetcher createIfApplicable(Configuration conf, Path[] paths, long[] starts,
      long[] lengths) {
    int threads = HiveConf.getIntVar(conf, HiveConf.ConfVars.HIVE_MERGE_ORC_BLOBSTORE_PREFETCH_THREADS);
    if (threads <= 1 || paths == null || paths.length < 2) {
      return null;
    }
    boolean[] eligible = new boolean[paths.length];
    int count = 0;
    for (int i = 0; i < paths.length; i++) {
      eligible[i] = starts[i] == 0 && OrcFileStripeMergeRecordReader.isWholeFileReadEligible(conf, paths[i], lengths[i]);
      if (eligible[i]) {
        count++;
      }
    }
    if (count < 2) {
      return null;
    }
    LOG.info("Prefetching {} of {} merge input files with {} threads", count, paths.length, threads);
    return new OrcMergeFilePrefetcher(conf, paths, lengths, eligible, threads);
  }

  @VisibleForTesting
  @SuppressWarnings("unchecked")
  OrcMergeFilePrefetcher(Configuration conf, Path[] paths, long[] lengths, boolean[] eligible, int threads) {
    this.conf = conf;
    this.paths = paths;
    this.lengths = lengths;
    this.eligible = eligible;
    this.inFlight = (Future<byte[]>[]) new Future<?>[paths.length];
    this.window = threads * 2;
    final int id = POOL_ID.incrementAndGet();
    final AtomicInteger n = new AtomicInteger();
    ThreadFactory factory = r -> {
      Thread t = new Thread(r, "orc-merge-prefetch-" + id + "-" + n.incrementAndGet());
      t.setDaemon(true);
      return t;
    };
    this.pool = Executors.newFixedThreadPool(threads, factory);
    fill();
  }

  /** @return whether file {@code index} of the split is (going to be) fetched by this prefetcher. */
  public synchronized boolean has(int index) {
    return !closed && index >= 0 && index < eligible.length && eligible[index];
  }

  /**
   * Returns the bytes of file {@code index}, waiting for its fetch if needed, and advances the window.
   *
   * @throws IOException if the fetch failed; the caller falls back to reading the file itself
   */
  public byte[] take(int index) throws IOException {
    Future<byte[]> future;
    synchronized (this) {
      if (!has(index)) {
        throw new IOException("File " + index + " (" + paths[index] + ") is not prefetched");
      }
      consumed = Math.max(consumed, index + 1);
      fill();
      future = inFlight[index];
      inFlight[index] = null; // release the reference once handed out
    }
    if (future == null) {
      throw new IOException("File " + index + " (" + paths[index] + ") was already taken or never scheduled");
    }
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while waiting for prefetch of " + paths[index], e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      throw new IOException("Prefetch of " + paths[index] + " failed: " + cause, cause);
    }
  }

  /** Schedules fetches so that at most {@code window} files are in flight or ready ahead of the consumer. */
  private synchronized void fill() {
    if (closed) {
      return;
    }
    while (nextToSchedule < paths.length && nextToSchedule - consumed < window) {
      final int i = nextToSchedule++;
      if (!eligible[i]) {
        continue;
      }
      final Path path = paths[i];
      final long length = lengths[i];
      inFlight[i] = pool.submit(() ->
          OrcFileStripeMergeRecordReader.readWholeFile(path.getFileSystem(conf), path, length));
    }
  }

  @VisibleForTesting
  synchronized int scheduledCount() {
    return nextToSchedule;
  }

  @Override
  public synchronized void close() {
    if (!closed) {
      closed = true;
      pool.shutdownNow();
      for (int i = 0; i < inFlight.length; i++) {
        inFlight[i] = null;
      }
    }
  }
}
