/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iceberg.hive;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.SystemConfigs;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.ContentCache;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The FileIO of a Hive catalog that caches the table metadata it reads ({@code io.manifest.cache-enabled}): metadata
 * JSON, manifest lists, manifests and statistics files, once per process and user, by location, since none of them is
 * ever rewritten in place. Iceberg keeps its manifest cache per FileIO instance, while Hive builds a catalog, and with
 * it a FileIO, for every table it loads, and deserializes a table, its FileIO included, for every query it plans: what
 * one query read was gone for the next. Only files in a table's metadata directory are cached; data and delete files
 * never are.
 *
 * <p>A cache hit never reaches the file system, so no permission is checked on it. Each user therefore has a cache of
 * their own, keyed by the short user name that HDFS authorizes on: a user is served a cached file only after reading it
 * once with their own permissions, and a revoked permission takes effect when the entry expires. With impersonation
 * off, every read is made as the same user, and there is one cache. Storage credentials that differ between two
 * configurations of the same user are not told apart, as Hadoop's own FileSystem cache does not tell them apart.
 */
public class MetadataCachingFileIO extends HadoopFileIO {

  private static final Logger LOG = LoggerFactory.getLogger(MetadataCachingFileIO.class);
  static final long DEFAULT_EXPIRATION_MS = TimeUnit.HOURS.toMillis(1);

  /**
   * The cache of each user and cache configuration. A user's cache is dropped once it has gone unused for as long as
   * its entries live, since by then every entry has expired: ContentCache removes expired entries only when it is used
   * again, so an idle user's cache would otherwise keep its bytes. An idle user's cache is dropped once metadata files
   * are opened again, by any user. The process keeps at most iceberg.io.manifest.cache.fileio-max caches (8 by
   * default), the limit Iceberg sets on its own manifest caches, so the bytes held stay within that many times
   * maxTotalBytes however many users read.
   */
  private static final Cache<CacheKey, ContentCache> CONTENT_CACHES = newContentCachesBuilder().build();

  private static final String METADATA_DIR = "/metadata/";
  // a Hadoop catalog names its versions v1, v2, ... and starts over when a table is created again at the location
  private static final Pattern HADOOP_CATALOG_VERSION = Pattern.compile("v\\d+(\\.gz)?\\.metadata\\.json");
  // Iceberg has no constants for these names, only format strings: Spark's ComputeTableStatsSparkAction writes Puffin
  // files named <snapshot>-<uuid>.stats, and PartitionStatsHandler writes partition-stats-<snapshot>-<uuid> with the
  // extension of the table's file format.
  private static final String STATS_EXTENSION = ".stats";
  private static final String PARTITION_STATS_PREFIX = "partition-stats-";

  record CacheKey(String user, CacheConfig config) {
    /**
     * How long a user's cache lives unused: as long as its entries. An expiry interval of 0 keeps entries until they
     * are evicted for space, and the cache with them.
     */
    Duration expiry() {
      long expireAfterAccessMs = config.expireAfterAccessMs();
      return expireAfterAccessMs > 0 ? Duration.ofMillis(expireAfterAccessMs) : Duration.ofNanos(Long.MAX_VALUE);
    }
  }

  @VisibleForTesting
  static Caffeine<CacheKey, ContentCache> newContentCachesBuilder() {
    return Caffeine.newBuilder()
        .maximumSize(SystemConfigs.IO_MANIFEST_CACHE_MAX_FILEIO.value())
        .expireAfter(Expiry.<CacheKey, ContentCache>accessing((key, cache) -> key.expiry()));
  }

  MetadataCachingFileIO(Configuration conf) {
    super(conf);
  }

  /** Without the cache flag, which would have Iceberg cache the manifests again, per instance of this class. */
  @Override
  public void initialize(Map<String, String> properties) {
    super.initialize(
        Maps.filterKeys(properties, key -> !CatalogProperties.IO_MANIFEST_CACHE_ENABLED.equals(key)));
  }

  /**
   * ContentCache asks a file for its length before it looks in the cache, so a file opened without its length would
   * cost a length request even when it is cached. A cached file is therefore opened with the length the cache holds.
   */
  @Override
  public InputFile newInputFile(String path) {
    InputFile file = super.newInputFile(path);
    ContentCache cache = isTableMetadata(path) ? contentCache(file) : null;
    if (cache == null) {
      return file;
    }
    long cachedLength = cache.tryCache(new LengthLookup(file.location())).getLength();
    return cache.tryCache(cachedLength > 0 ? super.newInputFile(path, cachedLength) : file);
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    InputFile file = super.newInputFile(path, length);
    ContentCache cache = isTableMetadata(path) ? contentCache(file) : null;
    return cache != null ? cache.tryCache(file) : file;
  }

  /** Every file a data file is opened through passes here, so the check is a few comparisons until it matches. */
  static boolean isTableMetadata(String location) {
    int name = location.lastIndexOf('/') + 1;
    if (!location.startsWith(METADATA_DIR, name - METADATA_DIR.length())) {
      return false;
    }
    FileFormat format = FileFormat.fromFileName(location);
    return format == FileFormat.AVRO || format == FileFormat.PUFFIN ||
        format == FileFormat.METADATA &&
            !HADOOP_CATALOG_VERSION.matcher(location).region(name, location.length()).matches() ||
        location.endsWith(STATS_EXTENSION) || location.startsWith(PARTITION_STATS_PREFIX, name);
  }

  /**
   * The cache of the user reading the file. The user is looked up on every open rather than kept with the FileIO,
   * because one FileIO instance can serve several users; the file system the file was opened with was resolved for
   * the same user, in the same call. Returns null when the user cannot be determined, and the file is read uncached.
   */
  private ContentCache contentCache(InputFile file) {
    String user;
    try {
      user = UserGroupInformation.getCurrentUser().getShortUserName();
    } catch (IOException e) {
      LOG.warn("Unable to determine the current user, reading {} uncached", file.location(), e);
      return null;
    }
    return CONTENT_CACHES.get(new CacheKey(user, CacheConfig.of(properties())), key -> {
      CacheConfig config = key.config();
      LOG.debug("Table metadata cache for {}: entries expire {} ms after access, {} bytes in total, " +
          "files up to {} bytes", key.user(), config.expireAfterAccessMs(), config.maxTotalBytes(),
          config.maxContentLength());
      return config.newContentCache();
    });
  }

  /**
   * Looks a file up in a ContentCache without a storage request. Its length is 0, so tryCache accepts it without
   * asking the file system, and the file tryCache returns reports the cached length, or 0 when the file is not cached.
   * Iceberg does not promise that the file tryCache returns looks in the cache first. If that changes, a cached file
   * costs a length request again, and TestMetadataCachingFileIO fails.
   */
  private record LengthLookup(String location) implements InputFile {
    @Override
    public long getLength() {
      return 0;
    }

    @Override
    public SeekableInputStream newStream() {
      throw new UnsupportedOperationException("Only looks up the cached length of " + location);
    }

    @Override
    public boolean exists() {
      throw new UnsupportedOperationException("Only looks up the cached length of " + location);
    }
  }

  /**
   * The configuration a catalog sets for its caches, with the names ContentCache gives it. It applies to each user's
   * cache separately.
   */
  record CacheConfig(long expireAfterAccessMs, long maxTotalBytes, long maxContentLength) {

    /**
     * Entries expire an hour after their last access unless the catalog says otherwise: Iceberg's 60 s default drops
     * them between the queries of a session, so nothing is reused.
     */
    static CacheConfig of(Map<String, String> properties) {
      return new CacheConfig(
          PropertyUtil.propertyAsLong(properties, CatalogProperties.IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS,
              DEFAULT_EXPIRATION_MS),
          PropertyUtil.propertyAsLong(properties, CatalogProperties.IO_MANIFEST_CACHE_MAX_TOTAL_BYTES,
              CatalogProperties.IO_MANIFEST_CACHE_MAX_TOTAL_BYTES_DEFAULT),
          PropertyUtil.propertyAsLong(properties, CatalogProperties.IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH,
              CatalogProperties.IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH_DEFAULT));
    }

    ContentCache newContentCache() {
      return new ContentCache(expireAfterAccessMs, maxTotalBytes, maxContentLength);
    }
  }
}
