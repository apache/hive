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
package org.apache.hive.storage.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

/**
 * Tests case-insensitive table resolution against JDBC metadata.
 */
public class TestJdbcCatalogClient {
  @Test
  public void testExactMatchWins() throws Exception {
    Connection conn = mockConnection("example_table", resultSet(new String[] {"example_table", "TABLE"}), null);
    assertEquals("example_table", JdbcCatalogClient.resolveTable(conn, "testdb", "example_table"));
  }

  @Test
  public void testCaseInsensitiveFallbackFindsStoredName() throws Exception {
    Connection conn = mockConnection("EXAMPLE_TABLE", resultSet(),
        resultSet(new String[] {"example_table", "TABLE"}));
    assertEquals("example_table", JdbcCatalogClient.resolveTable(conn, "testdb", "EXAMPLE_TABLE"));
  }

  @Test
  public void testExactMatchWinsOverCaseVariant() throws Exception {
    Connection conn = mockConnection("example_table", resultSet(),
        resultSet(new String[] {"Example_Table", "TABLE"}, new String[] {"example_table", "VIEW"}));
    assertEquals("example_table", JdbcCatalogClient.resolveTable(conn, "testdb", "example_table"));
  }

  @Test
  public void testAmbiguousCaseInsensitiveMatchesAreRejected() throws Exception {
    Connection conn = mockConnection("EXAMPLE_TABLE", resultSet(),
        resultSet(new String[] {"Example_Table", "TABLE"}, new String[] {"example_table", "VIEW"}));
    assertThrows(SQLException.class,
        () -> JdbcCatalogClient.resolveTable(conn, "testdb", "EXAMPLE_TABLE"));
  }

  @Test
  public void testViewsCanBeResolved() throws Exception {
    Connection conn = mockConnection("MYVIEW", resultSet(),
        resultSet(new String[] {"MyView", "VIEW"}));
    assertEquals("MyView", JdbcCatalogClient.resolveTable(conn, "testdb", "MYVIEW"));
  }

  @Test
  public void testNonTableObjectsAreIgnored() throws Exception {
    Connection conn = mockConnection("example_table", resultSet(),
        resultSet(new String[] {"example_table", "SYSTEM TABLE"}));
    assertNull(JdbcCatalogClient.resolveTable(conn, "testdb", "example_table"));
  }

  private static Connection mockConnection(String pattern, ResultSet patternResult, ResultSet allResult)
      throws SQLException {
    Connection conn = mock(Connection.class);
    DatabaseMetaData metadata = mock(DatabaseMetaData.class);
    when(conn.getMetaData()).thenReturn(metadata);
    String escapedPattern = pattern.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%");
    when(metadata.getTables(eq("testdb"), isNull(), eq(escapedPattern), isNull())).thenReturn(patternResult);
    if (allResult != null) {
      when(metadata.getTables(eq("testdb"), isNull(), isNull(), isNull())).thenReturn(allResult);
    }
    return conn;
  }

  private static ResultSet resultSet(String[]... rows) throws SQLException {
    ResultSet rs = mock(ResultSet.class);
    AtomicInteger index = new AtomicInteger(-1);
    when(rs.next()).thenAnswer(invocation -> index.incrementAndGet() < rows.length);
    when(rs.getString(anyString())).thenAnswer(invocation -> {
      String[] row = rows[Math.max(index.get(), 0)];
      return "TABLE_NAME".equals(invocation.getArgument(0)) ? row[0] : row[1];
    });
    return rs;
  }
}
