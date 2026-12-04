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

package org.apache.hive;

import java.io.FilterWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletRequestWrapper;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.HttpServletResponseWrapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsDesc;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.Decimal;
import org.apache.hadoop.hive.metastore.api.DecimalColumnStatsData;
import org.apache.hadoop.hive.metastore.api.LongColumnStatsData;
import org.apache.hadoop.hive.metastore.api.StringColumnStatsData;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.ql.DriverFactory;
import org.apache.hadoop.hive.ql.IDriver;
import org.apache.hadoop.hive.ql.QueryState;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.HiveMetaStoreClientWithLocalCache;
import org.apache.hadoop.hive.ql.metadata.events.MetadataCacheEventConsumer;
import org.apache.hadoop.hive.ql.metadata.events.NotificationEventPoll;
import org.apache.hadoop.hive.ql.plan.HiveOperation;
import org.apache.hadoop.hive.ql.processors.CommandProcessorException;
import org.apache.hadoop.hive.ql.session.SessionState;
import org.apache.hive.hcatalog.listener.DbNotificationListener;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hive.IcebergCatalogProperties;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mr.hive.stats.IcebergColStatsWriter;
import org.apache.iceberg.rest.HMSCatalogAdapter;
import org.apache.iceberg.rest.HMSCatalogServlet;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * LOCAL BENCHMARK, NOT FOR COMMIT. Compile time of the TPC-DS queries over Iceberg tables in a REST catalog that
 * no metastore is behind (setup B: HS2 with its metastore, tables with iceberg.catalog=rest), in three arms:
 * <ul>
 *   <li>full: the server ignores If-None-Match, so every load sends the metadata, as a server without ETags</li>
 *   <li>etag: unchanged tables are answered 304</li>
 *   <li>etag+stats: and the Puffin column statistics are kept across queries</li>
 * </ul>
 * All arms keep the REST catalog of the session (SessionCatalogs). Run with
 * {@code mvn test -Dtest=BenchRESTCatalogCompile -Dbench.snapshots=200 ...}; see the properties below.
 */
class BenchRESTCatalogCompile {
  private static final String CATALOG_NAME = "polaris";
  private static final String DB_NAME = "default";
  private static final Path REPO = Paths.get(System.getProperty("bench.repo", "../.."));

  private static final int SNAPSHOTS = Integer.getInteger("bench.snapshots", 200);
  private static final int DIM_SNAPSHOTS = Integer.getInteger("bench.dim.snapshots", 5);
  private static final int FILES_PER_COMMIT = Integer.getInteger("bench.files.per.commit", 20);
  private static final int ROUNDS = Integer.getInteger("bench.rounds", 3);
  private static final long REST_DELAY_MS = Long.getLong("bench.rest.delay.ms", 0);
  private static final double REST_MBPS = Double.parseDouble(System.getProperty("bench.rest.mbps", "0"));
  private static final long PUFFIN_DELAY_MS = Long.getLong("bench.puffin.delay.ms", 0);
  private static final long MANIFEST_DELAY_MS = Long.getLong("bench.manifest.delay.ms", 0);
  private static final String QUERIES = System.getProperty("bench.queries", "query[0-9]+");
  private static final List<String> ARMS = List.of(System.getProperty("bench.arms", "full,etag,etag+stats")
      .split(","));

  private static final Map<String, String> FACT_PARTITION = Map.of(
      "store_sales", "ss_sold_date_sk", "store_returns", "sr_returned_date_sk",
      "catalog_sales", "cs_sold_date_sk", "catalog_returns", "cr_returned_date_sk",
      "web_sales", "ws_sold_date_sk", "web_returns", "wr_returned_date_sk",
      "inventory", "inv_date_sk");
  private static final int FIRST_DATE_SK = 2450816;
  private static final int DATE_SKS = 1823;

  @TempDir
  Path dir;

  @Test
  void bench() throws Exception {
    Map<String, List<String[]>> tables = tpcdsTables();
    Map<String, String> queries = tpcdsQueries();
    log("tables=%d queries=%d snapshots=%d files/commit=%d rounds=%d restDelayMs=%d restMbps=%s puffinDelayMs=%d manifestDelayMs=%d",
        tables.size(), queries.size(), SNAPSHOTS, FILES_PER_COMMIT, ROUNDS, REST_DELAY_MS, REST_MBPS,
        PUFFIN_DELAY_MS, MANIFEST_DELAY_MS);

    try (BenchServer server = new BenchServer(dir.resolve("warehouse"))) {
      try (RESTCatalog otherEngine = server.newClient(new Configuration())) {
        otherEngine.createNamespace(Namespace.of(DB_NAME),
            new HashMap<>(Map.of("location", dir.resolve("warehouse").resolve(DB_NAME + ".db").toUri().toString())));
      }
      HiveConf conf = hiveConf(server.uri());
      SessionState.start(new SessionState(conf));
      HiveMetaStoreClientWithLocalCache.init(conf);
      NotificationEventPoll.initialize(conf);
      try {
        long setup = System.nanoTime();
        createTables(conf, tables);
        try (RESTCatalog otherEngine = server.newClient(new Configuration())) {
          for (Map.Entry<String, List<String[]>> table : tables.entrySet()) {
            fill(otherEngine, table.getKey(), table.getValue(), conf);
          }
          logMetadataSizes(otherEngine, tables.keySet());
        }
        log("setup took %d s", TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - setup));

        // the first pass warms up the JIT and the session's catalog, and finds the queries that compile
        Map<String, String> compiling = new LinkedHashMap<>();
        for (Map.Entry<String, String> query : queries.entrySet()) {
          try {
            compile(conf, query.getValue());
            compiling.put(query.getKey(), query.getValue());
          } catch (Exception e) {
            log("skipping %s: %s", query.getKey(), e.getMessage());
          }
        }
        log("%d of %d queries compile", compiling.size(), queries.size());
        for (String arm : ARMS) {
          pass(conf, server, arm, compiling, false);
        }

        List<String> rows = new ArrayList<>();
        rows.add("arm,round,compile_ms,loads,loads_304,rest_bytes,puffin_opens,manifest_opens");
        for (int round = 1; round <= ROUNDS; round++) {
          for (String arm : ARMS) {
            Result r = pass(conf, server, arm, compiling, true);
            rows.add(String.join(",", arm, String.valueOf(round), String.valueOf(r.compileMs),
                String.valueOf(r.loads), String.valueOf(r.notModified), String.valueOf(r.restBytes),
                String.valueOf(r.puffinOpens), String.valueOf(r.manifestOpens)));
          }
        }
        Path csv = Paths.get(System.getProperty("bench.out", "target/bench-rest-catalog.csv"));
        Files.write(csv, rows);
        log("results in %s%n%s", csv.toAbsolutePath(), String.join("\n", rows));
      } finally {
        NotificationEventPoll.shutdown();
        SessionState.get().close();
        Hive.closeCurrent();
      }
    }
  }

  private record Result(long compileMs, long loads, long notModified, long restBytes, long puffinOpens,
      long manifestOpens) {
  }

  private static Result pass(HiveConf conf, BenchServer server, String arm, Map<String, String> queries,
      boolean measured) throws CommandProcessorException {
    server.etag = !"full".equals(arm);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_ICEBERG_STATS_CACHE_ENABLED, "etag+stats".equals(arm));
    server.reset();
    CountingFileIO.reset();
    long compileNanos = 0;
    for (String query : queries.values()) {
      long start = System.nanoTime();
      compile(conf, query);
      compileNanos += System.nanoTime() - start;
    }
    Result result = new Result(TimeUnit.NANOSECONDS.toMillis(compileNanos), server.loads.get(),
        server.notModified.get(), server.bytes.get(), CountingFileIO.PUFFIN.get(), CountingFileIO.MANIFEST.get());
    log("%s %s: %s", measured ? "pass" : "warm-up", arm, result);
    return result;
  }

  private HiveConf hiveConf(String restCatalogUri) {
    HiveConf conf = new HiveConf(BenchRESTCatalogCompile.class);
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.THRIFT_URIS, "");
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.CONNECT_URL_KEY,
        "jdbc:derby:memory:" + dir.resolve("metastore_db") + ";create=true");
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.AUTO_CREATE_ALL, true);
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.SCHEMA_VERIFICATION, false);
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE, dir.resolve("managed").toString());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.WAREHOUSE_EXTERNAL, dir.resolve("external").toString());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.TRANSACTIONAL_EVENT_LISTENERS,
        DbNotificationListener.class.getName());
    MetastoreConf.setBoolVar(conf, MetastoreConf.ConfVars.EVENT_DB_NOTIFICATION_API_AUTH, false);

    String prefix = IcebergCatalogProperties.CATALOG_CONFIG_PREFIX + CATALOG_NAME + ".";
    conf.set(prefix + CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
    conf.set(prefix + CatalogProperties.URI, restCatalogUri);
    conf.set(prefix + CatalogProperties.FILE_IO_IMPL, CountingFileIO.class.getName());

    conf.setBoolVar(HiveConf.ConfVars.HIVE_SUPPORT_CONCURRENCY, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_STATS_AUTOGATHER, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_SERVER2_ENABLE_DOAS, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_CLI_TEZ_INITIALIZE_SESSION, false);
    conf.setBoolVar(HiveConf.ConfVars.HIVE_QUERY_HISTORY_ENABLED, false);
    conf.setVar(HiveConf.ConfVars.HIVE_MAPRED_MODE, "nonstrict");
    conf.setVar(HiveConf.ConfVars.SCRATCH_DIR, dir.resolve("scratch").toString());
    conf.setVar(HiveConf.ConfVars.LOCAL_SCRATCH_DIR, dir.resolve("local_scratch").toString());
    // as HiveServer2 sets up the HS2-level cache and the event poll at startup
    conf.setBoolVar(HiveConf.ConfVars.MSC_CACHE_ENABLED, true);
    conf.setVar(HiveConf.ConfVars.HIVE_NOTFICATION_EVENT_CONSUMERS, MetadataCacheEventConsumer.class.getName());
    conf.setVar(HiveConf.ConfVars.HIVE_NOTFICATION_EVENT_POLL_INTERVAL, "1s");
    conf.setBoolVar(HiveConf.ConfVars.HIVE_METADATA_CACHE_NONTRANSACTIONAL_ENABLED, true);
    return conf;
  }

  private static void createTables(HiveConf conf, Map<String, List<String[]>> tables)
      throws CommandProcessorException {
    for (Map.Entry<String, List<String[]>> table : tables.entrySet()) {
      String columns = table.getValue().stream().map(c -> c[0] + " " + c[1]).collect(Collectors.joining(", "));
      String partition = FACT_PARTITION.get(table.getKey());
      run(conf, "create table " + table.getKey() + " (" + columns + ")" +
          (partition == null ? "" : " partitioned by spec (" + partition + ")") +
          " stored by iceberg tblproperties ('format-version'='2', '" + IcebergCatalogProperties.CATALOG_NAME +
          "'='" + CATALOG_NAME + "')");
    }
  }

  /** Commits of made-up data files, as a table loaded by many small writes, then statistics as ANALYZE writes. */
  private static void fill(RESTCatalog catalog, String name, List<String[]> columns, HiveConf conf) {
    Table table = catalog.loadTable(TableIdentifier.of(DB_NAME, name));
    String partition = FACT_PARTITION.get(name);
    int commits = partition == null ? DIM_SNAPSHOTS : SNAPSHOTS;
    int file = 0;
    for (int commit = 0; commit < commits; commit++) {
      AppendFiles append = table.newFastAppend();
      for (int i = 0; i < FILES_PER_COMMIT; i++, file++) {
        DataFiles.Builder builder = DataFiles.builder(table.spec())
            .withPath(table.location() + "/data/f" + file + ".parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(64L << 20)
            .withRecordCount(1_000_000L);
        if (partition != null) {
          builder.withPartitionPath(partition + "=" + (FIRST_DATE_SK + (file % DATE_SKS)));
        }
        DataFile dataFile = builder.build();
        append.appendFile(dataFile);
      }
      append.commit();
    }

    table.refresh();
    long rows = Long.parseLong(table.currentSnapshot().summary().get("total-records"));
    List<ColumnStatisticsObj> stats = new ArrayList<>();
    for (String[] column : columns) {
      stats.add(stats(column[0], column[1], rows));
    }
    ColumnStatisticsDesc desc = new ColumnStatisticsDesc(true, DB_NAME, name);
    Iterator<ColumnStatistics> colStats = List.of(new ColumnStatistics(desc, stats)).iterator();
    // written as ANALYZE writes them, replacing rather than merging into stats of the parent snapshot
    QueryState analyze = new QueryState.Builder().withHiveConf(conf).withGenerateNewQueryId(true).build();
    analyze.setCommandType(HiveOperation.ANALYZE_TABLE);
    SessionState.get().addQueryState(analyze.getQueryId(), analyze);
    try {
      if (!IcebergColStatsWriter.write(table, table.currentSnapshot(), colStats, analyze.getConf())) {
        throw new IllegalStateException("no statistics written for " + name);
      }
    } finally {
      SessionState.get().removeQueryState(analyze.getQueryId());
    }
  }

  private static ColumnStatisticsObj stats(String name, String type, long rows) {
    ColumnStatisticsData data = new ColumnStatisticsData();
    long ndv = Math.max(1, Math.min(rows, Math.abs(name.hashCode() % 1_000_000L) + 1));
    if ("int".equals(type) || "bigint".equals(type)) {
      LongColumnStatsData longs = new LongColumnStatsData(rows / 100, ndv);
      longs.setLowValue(1);
      longs.setHighValue(ndv);
      data.setLongStats(longs);
    } else if (type.startsWith("decimal")) {
      DecimalColumnStatsData decimals = new DecimalColumnStatsData(rows / 100, ndv);
      decimals.setLowValue(new Decimal((short) 2, ByteBuffer.wrap(BigInteger.ZERO.toByteArray())));
      decimals.setHighValue(new Decimal((short) 2, ByteBuffer.wrap(BigInteger.valueOf(99_999).toByteArray())));
      data.setDecimalStats(decimals);
    } else {
      data.setStringStats(new StringColumnStatsData(50, 20.0, rows / 100, ndv));
    }
    return new ColumnStatisticsObj(name, type, data);
  }

  private static void logMetadataSizes(RESTCatalog catalog, Iterable<String> names) {
    for (String name : names) {
      Table table = catalog.loadTable(TableIdentifier.of(DB_NAME, name));
      String location = ((org.apache.iceberg.HasTableOperations) table).operations().current().metadataFileLocation();
      if (FACT_PARTITION.containsKey(name)) {
        log("%s: %d snapshots, metadata.json %d KB", name, Iterables.size(table.snapshots()),
            table.io().newInputFile(location).getLength() / 1024);
      }
    }
  }

  private static void run(HiveConf conf, String sql) throws CommandProcessorException {
    IDriver driver = DriverFactory.newDriver(conf);
    try {
      driver.run(sql);
    } finally {
      driver.close();
    }
  }

  private static void compile(HiveConf conf, String sql) throws CommandProcessorException {
    IDriver driver = DriverFactory.newDriver(conf);
    try {
      driver.compileAndRespond(sql);
    } finally {
      driver.close();
    }
  }

  /** The TPC-DS tables of the q-test schema, as name to (column, Hive type). */
  private static Map<String, List<String[]>> tpcdsTables() throws IOException {
    String ddl = Files.readString(REPO.resolve("data/scripts/q_test_tpcds_schema.postgres.sql"));
    Map<String, List<String[]>> tables = new LinkedHashMap<>();
    Matcher table = Pattern.compile("CREATE TABLE IF NOT EXISTS (\\w+)\\((.*?)\\);", Pattern.DOTALL).matcher(ddl);
    while (table.find()) {
      List<String[]> columns = new ArrayList<>();
      for (String column : table.group(2).split(",\\s*\\n")) {
        String[] parts = column.trim().split("\\s+", 2);
        String type = parts[1].trim().replaceAll(",$", "")
            .replace("numeric", "decimal").replace("text", "string");
        columns.add(new String[] {parts[0], type});
      }
      tables.put(table.group(1), columns);
    }
    return tables;
  }

  /** The TPC-DS queries of the perf q-tests, without their EXPLAIN and settings. */
  private static Map<String, String> tpcdsQueries() throws IOException {
    Pattern names = Pattern.compile(QUERIES + "\\.q");
    Map<String, String> queries = new LinkedHashMap<>();
    try (Stream<Path> files = Files.list(REPO.resolve("ql/src/test/queries/clientpositive/perf"))) {
      List<Path> sorted = files.filter(f -> names.matcher(f.getFileName().toString()).matches())
          .sorted((a, b) -> Integer.compare(number(a), number(b))).toList();
      for (Path file : sorted) {
        String text = Files.readAllLines(file, StandardCharsets.UTF_8).stream()
            .filter(line -> !line.trim().toLowerCase(Locale.ROOT).startsWith("set ") && !line.trim().startsWith("--"))
            .collect(Collectors.joining("\n"));
        String query = Stream.of(text.split(";")).map(String::trim).filter(s -> !s.isEmpty()).findFirst().orElse("");
        query = query.replaceFirst("(?is)^explain\\s+", "");
        queries.put(file.getFileName().toString().replace(".q", ""), query);
      }
    }
    return queries;
  }

  private static int number(Path file) {
    String digits = file.getFileName().toString().replaceAll("\\D", "");
    return digits.isEmpty() ? 0 : Integer.parseInt(digits);
  }

  private static void log(String format, Object... args) {
    System.out.println("BENCH " + String.format(format, args));
  }

  /** The client FileIO: counts the Puffin and manifest files opened, and may wait on a Puffin one as on S3. */
  public static class CountingFileIO extends HadoopFileIO {
    static final AtomicLong PUFFIN = new AtomicLong();
    static final AtomicLong MANIFEST = new AtomicLong();

    public CountingFileIO() {
    }

    static void reset() {
      PUFFIN.set(0);
      MANIFEST.set(0);
    }

    @Override
    public InputFile newInputFile(String path) {
      opened(path);
      return super.newInputFile(path);
    }

    @Override
    public InputFile newInputFile(String path, long length) {
      opened(path);
      return super.newInputFile(path, length);
    }

    private static void opened(String path) {
      if (path.endsWith(".puffin")) {
        PUFFIN.incrementAndGet();
        sleep(PUFFIN_DELAY_MS);
      } else if (path.endsWith(".avro")) {
        MANIFEST.incrementAndGet();
        sleep(MANIFEST_DELAY_MS);
      }
    }
  }

  private static void sleep(long millis) {
    if (millis > 0) {
      try {
        Thread.sleep(millis);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * The in-memory catalog, but writing metadata files as a real catalog does: the partitions metadata table, which
   * partition pruning reads, needs them. Only the table to metadata location map is kept in memory.
   */
  private static final class FileWritingCatalog extends InMemoryCatalog {
    private final Map<TableIdentifier, String> locations = new ConcurrentHashMap<>();
    private FileIO io;

    @Override
    public void initialize(String name, Map<String, String> properties) {
      super.initialize(name, properties);
      io = CatalogUtil.loadFileIO(properties.get(CatalogProperties.FILE_IO_IMPL), properties, new Configuration());
    }

    @Override
    protected TableOperations newTableOps(TableIdentifier identifier) {
      return new BaseMetastoreTableOperations() {
        @Override
        protected void doRefresh() {
          refreshFromMetadataLocation(locations.get(identifier));
        }

        @Override
        protected void doCommit(org.apache.iceberg.TableMetadata base, org.apache.iceberg.TableMetadata metadata) {
          String location = writeNewMetadataIfRequired(base == null, metadata);
          boolean committed = base == null ? locations.putIfAbsent(identifier, location) == null :
              locations.replace(identifier, base.metadataFileLocation(), location);
          if (!committed) {
            throw new CommitFailedException("Concurrent commit to %s", identifier);
          }
        }

        @Override
        public FileIO io() {
          return io;
        }

        @Override
        protected String tableName() {
          return identifier.toString();
        }
      };
    }
  }

  /** An in-memory REST catalog that may ignore If-None-Match, counts loads and bytes, and may delay replies. */
  private static final class BenchServer implements AutoCloseable {
    private static final String SERVLET_PATH = "/iceberg";
    private static final Pattern LOAD_TABLE = Pattern.compile(".*/v1/namespaces/[^/]+/tables/[^/]+");

    private final FileWritingCatalog backend = new FileWritingCatalog();
    private final Server server;
    volatile boolean etag = true;
    final AtomicLong loads = new AtomicLong();
    final AtomicLong notModified = new AtomicLong();
    final AtomicLong bytes = new AtomicLong();

    BenchServer(Path warehouse) throws Exception {
      backend.initialize(CATALOG_NAME, Map.of(
          CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString(),
          CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName()));
      HMSCatalogAdapter adapter = new HMSCatalogAdapter(CATALOG_NAME, backend, null, null, List.of());
      server = new Server(0);
      ServletContextHandler context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
      context.addServlet(new ServletHolder(new Servlet(adapter)), SERVLET_PATH + "/*");
      server.setHandler(context);
      server.start();
    }

    String uri() {
      return "http://localhost:" + ((ServerConnector) server.getConnectors()[0]).getLocalPort() + SERVLET_PATH;
    }

    void reset() {
      loads.set(0);
      notModified.set(0);
      bytes.set(0);
    }

    RESTCatalog newClient(Configuration conf) {
      return (RESTCatalog) CatalogUtil.buildIcebergCatalog("other_engine",
          Map.of(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST, CatalogProperties.URI, uri()),
          conf);
    }

    @Override
    public void close() throws Exception {
      server.stop();
      backend.close();
    }

    private final class Servlet extends HMSCatalogServlet {
      Servlet(HMSCatalogAdapter adapter) {
        super(adapter);
      }

      @Override
      protected void service(HttpServletRequest request, HttpServletResponse response) {
        boolean load = "GET".equals(request.getMethod()) && LOAD_TABLE.matcher(request.getRequestURI()).matches();
        HttpServletRequest asked = etag ? request : new HttpServletRequestWrapper(request) {
          @Override
          public String getHeader(String name) {
            return "If-None-Match".equalsIgnoreCase(name) ? null : super.getHeader(name);
          }
        };
        AtomicLong sent = new AtomicLong();
        HttpServletResponse counted = new HttpServletResponseWrapper(response) {
          private PrintWriter writer;

          @Override
          public PrintWriter getWriter() throws IOException {
            if (writer == null) {
              writer = new PrintWriter(new FilterWriter(super.getWriter()) {
                @Override
                public void write(int c) throws IOException {
                  sent.incrementAndGet();
                  super.write(c);
                }

                @Override
                public void write(char[] cbuf, int off, int len) throws IOException {
                  sent.addAndGet(len);
                  super.write(cbuf, off, len);
                }

                @Override
                public void write(String str, int off, int len) throws IOException {
                  sent.addAndGet(len);
                  super.write(str, off, len);
                }
              });
            }
            return writer;
          }
        };
        sleep(REST_DELAY_MS);
        super.service(asked, counted);
        bytes.addAndGet(sent.get());
        if (REST_MBPS > 0) {
          sleep((long) (sent.get() * 8 / (REST_MBPS * 1000)));
        }
        if (load) {
          loads.incrementAndGet();
          if (counted.getStatus() == HttpServletResponse.SC_NOT_MODIFIED) {
            notModified.incrementAndGet();
          }
        }
      }
    }
  }
}
