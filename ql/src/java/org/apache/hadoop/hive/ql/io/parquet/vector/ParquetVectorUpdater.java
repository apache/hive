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
package org.apache.hadoop.hive.ql.io.parquet.vector;

import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;

/**
 * Reads PLAIN pages in bulk into a Hive column vector, for one pairing of Parquet and Hive type.
 * {@link ParquetVectorUpdaterFactory} lists the pairings that have one.
 */
interface ParquetVectorUpdater {

  /**
   * Reads the {@code nonNull} values of rows {@code [offset, offset + total)} from {@code plainReader}, positioned at
   * the first of them. {@code column.isNull} tells which rows are NULL; their values are undefined. A row whose value
   * the Hive type can't hold becomes NULL.
   */
  void readValues(int total, int nonNull, int offset, ColumnVector column, VectorizedPlainValuesReader plainReader);
}
