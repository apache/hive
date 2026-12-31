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
import static org.junit.Assert.assertNull;

import java.util.Properties;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.exec.Utilities;
import org.apache.hadoop.hive.ql.plan.MapWork;
import org.apache.hadoop.hive.ql.plan.PartitionDesc;
import org.apache.hadoop.hive.ql.plan.TableDesc;
import org.apache.hadoop.mapred.JobConf;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * The partition of a split's directory, found in the plan whatever scheme either path carries: its table's
 * properties are what the pusher copies into the split's configuration.
 */
public class TestProjectionPusher {

  private static final String MARKER = "test.projection.pusher.partition";

  private JobConf conf;

  @Before
  public void setUp() {
    conf = new JobConf();
    HiveConf.setVar(conf, HiveConf.ConfVars.PLAN, "//tmp");
    MapWork mapWork = new MapWork();
    mapWork.addPathToPartitionInfo(new Path("pfile:/warehouse/t/p=1"), partition("p1"));
    mapWork.addPathToPartitionInfo(new Path("pfile:/warehouse/t/p=2"), partition("p2"));
    Utilities.setMapWork(conf, mapWork);
  }

  @After
  public void tearDown() {
    Utilities.clearWork(conf);
  }

  @Test
  public void testSameScheme() throws Exception {
    assertEquals("p2", partitionOf(new Path("pfile:/warehouse/t/p=2")));
  }

  @Test
  public void testNoScheme() throws Exception {
    assertEquals("p1", partitionOf(new Path("/warehouse/t/p=1")));
    assertEquals("p1", partitionOf(new Path("/warehouse/t/p=1/sub")));
  }

  @Test
  public void testOtherScheme() throws Exception {
    assertEquals("p2", partitionOf(new Path("file:/warehouse/t/p=2")));
  }

  @Test
  public void testOutsideThePlan() throws Exception {
    assertNull(partitionOf(new Path("pfile:/warehouse/other")));
  }

  @Test
  public void testNoPlan() throws Exception {
    Utilities.clearWork(conf);
    conf.unset(HiveConf.ConfVars.PLAN.varname);
    assertNull(partitionOf(new Path("pfile:/warehouse/t/p=1")));
  }

  private String partitionOf(Path dir) throws Exception {
    return new ProjectionPusher().pushProjectionsAndFilters(conf, dir).get(MARKER);
  }

  private static PartitionDesc partition(String name) {
    Properties properties = new Properties();
    properties.setProperty(MARKER, name);
    TableDesc table = new TableDesc();
    table.setProperties(properties);
    PartitionDesc partition = new PartitionDesc();
    partition.setTableDesc(table);
    return partition;
  }
}
