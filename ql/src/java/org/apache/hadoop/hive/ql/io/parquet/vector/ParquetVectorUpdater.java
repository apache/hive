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

import java.io.IOException;

/**
 * Fills a Hive column vector from one Parquet column, for one pairing of Parquet and Hive type.
 *
 * <p>{@link ParquetVectorUpdaterFactory} creates one per column chunk, at the chunk's first batch, once the class of
 * the vector is known; a chunk keeps that class. For each batch, {@link VectorizedPrimitiveColumnReader} calls
 * {@link #beginBatch}, then {@link #readValues} or {@link #decodeDictionaryIds} once per page the batch touches, then
 * {@link #isRepeating}.
 *
 * <p>Before a slice call, the reader has decoded the slice's definition levels into {@code column.isNull}, cleared
 * {@code noNulls} if any row is NULL, and counted the {@code nonNull} rows. The updater writes only those rows. It may
 * still NULL a row whose value the Hive type can't hold. The values under NULL rows are undefined.
 */
interface ParquetVectorUpdater {

  /** Sets up what the vector carries for the whole batch, such as its calendar or its decimal precision and scale. */
  void beginBatch(ColumnVector column);

  /**
   * Whether {@link #readValues} reads PLAIN pages in bulk from {@link VectorizedPlainValuesReader}. If not, PLAIN
   * pages go to {@link PerValueUpdater}, like every encoding other than PLAIN and dictionary.
   */
  default boolean readsPlainInBulk() {
    return true;
  }

  /**
   * Reads the {@code nonNull} values of rows {@code [offset, offset + total)} from the current page: from
   * {@code values}, positioned at the slice's first value, or for {@link PerValueUpdater} from the page's parquet-mr
   * reader.
   */
  void readValues(int total, int nonNull, int offset, ColumnVector column, VectorizedPlainValuesReader values)
      throws IOException;

  /**
   * Fills the non-NULL rows of {@code [offset, offset + total)} from dictionary ids {@code ids[0 .. nonNull)}, one per
   * non-NULL row in row order. A row that reads an entry whose conversion failed throws that entry's error.
   */
  void decodeDictionaryIds(int total, int nonNull, int offset, ColumnVector column, int[] ids);

  /**
   * Whether a batch of {@code total} rows, none of them NULL, holds a single value. {@code dictionaryOnly} says every
   * row came from a dictionary page, and then {@code sameIds} whether every row read the same id.
   */
  boolean isRepeating(ColumnVector column, int total, boolean dictionaryOnly, boolean sameIds);
}
