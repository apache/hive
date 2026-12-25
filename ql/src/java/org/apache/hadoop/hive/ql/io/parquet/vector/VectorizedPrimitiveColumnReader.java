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
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import java.io.IOException;
import java.util.Arrays;

import static org.apache.parquet.column.ValuesType.DEFINITION_LEVEL;
import static org.apache.parquet.column.ValuesType.VALUES;

/**
 * Reads a primitive column with no repetition, a top-level column or a struct field, a batch at a time.
 *
 * <h2>Batches and pages</h2>
 *
 * <p>A column chunk is an optional dictionary page followed by data pages, each holding any number of rows. Batches
 * have the size the caller asks for and don't line up with pages, so {@link #readBatch} fills a batch in slices, one
 * per page it touches. A page's position, and the decoders' run state, carry over from one batch to the next:
 *
 * <pre>{@code
 *   row      0                               1024           1500             2048          2500              3072
 *   pages    |------- page A: dictionary, 1500 rows --------|-- page B: dictionary, 1000 --|- page C: PLAIN ----...
 *   batches  |----------- batch 1 -----------|----------- batch 2 -----------|----------- batch 3 -----------|
 *   slices   |            A: 1024            |    A: 476    |     B: 548     |   B: 452    |     C: 572      |
 * }</pre>
 *
 * <h2>One slice</h2>
 *
 * <ol>
 *   <li>The slice's definition levels decode straight into the vector's {@code isNull}, and for a struct field also
 *       into {@link #getDefinitionLevels}. Their NULL count gives the number of values to read. A REQUIRED column has
 *       no levels: every row has a value.</li>
 *   <li>The values are read according to the page's encoding:
 *     <ul>
 *       <li>dictionary pages: {@link DictionaryValues} copies the values from the dictionary, converted once per column
 *           chunk, by the ids of the rows;</li>
 *       <li>PLAIN pages of a pairing that {@link ParquetVectorUpdaterFactory} has an updater for: the updater reads
 *           the values in bulk from the page buffer;</li>
 *       <li>every other page: {@link PerValueReader} reads one value at a time through parquet-mr's reader for the
 *           encoding.</li>
 *     </ul>
 *   </li>
 * </ol>
 *
 * <p>A column chunk, a column's part of one row group, has one reader and is read into one class of vector.
 *
 * <h2>Page layout</h2>
 *
 * <p>A v1 page is one buffer: the definition levels after their 4-byte length, then the values. Levels written by
 * parquet-mr before 1.0 may be BIT_PACKED rather than RLE; they are read one at a time. A v2 page keeps the levels and
 * the values in separate buffers, and its levels have no length prefix. Repetition levels are never read: the
 * constructor rejects a column that has them.
 *
 * <h2>Repeating batches</h2>
 *
 * <p>After the last slice, the batch is marked repeating only if the caller allowed it, no row is NULL, and all rows
 * hold one value (doubles are compared by their bits). String batches are never repeating, and HiveDecimal batches only
 * when they have one row.
 *
 * <h2>Caller contract</h2>
 *
 * <p>Before each call the caller resets the vector ({@code noNulls} true) and sets {@code isRepeating} to true where a
 * repeating batch is allowed, as {@code VectorizedParquetRecordReader} and LLAP's {@code ParquetEncodedDataConsumer}
 * do. A struct field's vector is not marked, so it is never repeating; {@code VectorizedStructColumnReader} uses the
 * field's {@link #getDefinitionLevels} to find the rows where the struct itself is NULL.
 */
public class VectorizedPrimitiveColumnReader implements VectorizedColumnReader {

  private final ColumnDescriptor descriptor;
  private final PageReader pageReader;
  private final PrimitiveType parquetType;
  private final TypeInfo hiveType;
  private final TimestampConversionOptions conversionOptions;
  private final int maxDefLevel;
  private final boolean isStructField;
  /** The dictionary of the column chunk, or null. */
  private final Dictionary dictionary;

  /**
   * The definition levels of a page in the RLE encoding, whose runs repeat a value or are bit-packed; null when
   * maxDefLevel is 0.
   */
  private final VectorizedRleValuesReader rleLevelReader;
  /** The definition levels of a page in the BIT_PACKED encoding, an older one without runs; null in any other page. */
  private ValuesReader bitPackedLevelReader;
  private final VectorizedRleValuesReader dictionaryIdReader = new VectorizedRleValuesReader(0);
  private final VectorizedPlainValuesReader plainReader = new VectorizedPlainValuesReader();
  private final PerValueReader perValueReader;

  /** Set at the first batch, once the class of the vector is known; a chunk without a dictionary has one too. */
  private DictionaryValues dictionaryValues;
  /** Reads the PLAIN pages, or null when they are read per value. */
  private ParquetVectorUpdater plainUpdater;

  private Encoding pageEncoding;
  private int rowsLeftInPage;
  private int[] dictionaryIds = new int[0];
  /** The definition levels of a struct field, where the struct reader finds its own NULLs; null for any other. */
  private int[] definitionLevels;

  public VectorizedPrimitiveColumnReader(
      ColumnDescriptor descriptor,
      PageReader pageReader,
      TimestampConversionOptions conversionOptions,
      Type type,
      TypeInfo hiveType)
      throws IOException {
    if (descriptor.getMaxRepetitionLevel() != 0) {
      throw new IOException("repeated column " + descriptor + " cannot be read as a primitive column");
    }
    this.descriptor = descriptor;
    this.pageReader = pageReader;
    this.maxDefLevel = descriptor.getMaxDefinitionLevel();
    this.rleLevelReader = maxDefLevel == 0
        ? null
        : new VectorizedRleValuesReader(BytesUtils.getWidthFromMaxInt(maxDefLevel));
    this.isStructField = descriptor.getPath().length > 1;
    this.parquetType = type.asPrimitiveType();
    this.hiveType = hiveType;
    this.conversionOptions = conversionOptions;
    this.dictionary = BaseVectorizedColumnReader.readDictionary(pageReader, descriptor);
    this.perValueReader = new PerValueReader(parquetType, hiveType, conversionOptions);
  }

  @Override
  public void readBatch(int total, ColumnVector column, TypeInfo columnType) throws IOException {
    if (total == 0) {
      return;
    }
    beginBatch(total, column);
    int rowId = 0;
    while (rowId < total) {
      if (rowsLeftInPage == 0) {
        readNextPage();
      }
      int n = Math.min(total - rowId, rowsLeftInPage);
      int nulls = readLevels(n, column, rowId);
      int nonNull = n - nulls;
      if (pageEncoding.usesDictionary()) {
        dictionaryIdReader.readIntegers(nonNull, dictionaryIds, 0);
        dictionaryValues.decodeDictionaryIds(n, nonNull, rowId, column, dictionaryIds);
      } else if (usesPlainUpdater()) {
        plainUpdater.readValues(n, nonNull, rowId, column, plainReader);
      } else {
        perValueReader.readValues(n, rowId, column);
      }
      rowsLeftInPage -= n;
      rowId += n;
    }
    // A NULL makes a batch non-repeating, as does a caller that did not allow it (a struct field).
    column.isRepeating = column.isRepeating && column.noNulls && dictionaryValues.isBatchRepeating(column, total);
  }

  /** Whether {@link #plainUpdater} reads the current page. */
  private boolean usesPlainUpdater() {
    return pageEncoding == Encoding.PLAIN && plainUpdater != null;
  }

  /** Sizes the arrays of a batch and sets up the vector; the first batch tells the class of the vector. */
  private void beginBatch(int total, ColumnVector column) throws IOException {
    if (dictionaryValues == null) {
      dictionaryValues = DictionaryValues.create(dictionary, parquetType, hiveType, conversionOptions, column);
      plainUpdater = ParquetVectorUpdaterFactory.create(parquetType, hiveType,
          conversionOptions.skipProlepticConversion(), column);
    }
    if (dictionaryIds.length < total) {
      dictionaryIds = new int[total];
      definitionLevels = isStructField ? new int[total] : null;
    }
    dictionaryValues.beginBatch(column);
  }

  /**
   * The definition levels of the next {@code n} rows into the NULL flags and, for a struct field, into
   * {@link #definitionLevels}; returns how many rows are NULL. A field with no definition level stays at level 0.
   */
  private int readLevels(int n, ColumnVector column, int rowId) {
    if (rleLevelReader == null) {
      Arrays.fill(column.isNull, rowId, rowId + n, false);
      return 0;
    }
    int nulls = bitPackedLevelReader == null
        ? rleLevelReader.readDefinitionLevels(n, maxDefLevel, column.isNull, definitionLevels, rowId)
        : readLevelsPerValue(n, column.isNull, rowId);
    column.noNulls &= nulls == 0;
    return nulls;
  }

  /** Levels in an encoding other than RLE, BIT_PACKED from writers before parquet-mr 1.0, one at a time. */
  private int readLevelsPerValue(int n, boolean[] isNull, int rowId) {
    int nulls = 0;
    for (int i = rowId; i < rowId + n; i++) {
      int level = bitPackedLevelReader.readInteger();
      isNull[i] = level < maxDefLevel;
      nulls += isNull[i] ? 1 : 0;
      if (definitionLevels != null) {
        definitionLevels[i] = level;
      }
    }
    return nulls;
  }

  private void readNextPage() throws IOException {
    DataPage page = pageReader.readPage();
    if (page == null) {
      throw new IOException("no more pages in col " + descriptor);
    }
    rowsLeftInPage = page.getValueCount();
    try {
      bitPackedLevelReader = null;
      if (page instanceof DataPageV1 v1) {
        ByteBufferInputStream in = v1.getBytes().toInputStream();
        if (rleLevelReader != null && v1.getDlEncoding() == Encoding.RLE) {
          rleLevelReader.initDefinitionLevels(in.slice(BytesUtils.readIntLittleEndian(in)));
        } else if (rleLevelReader != null) {
          bitPackedLevelReader = v1.getDlEncoding().getValuesReader(descriptor, DEFINITION_LEVEL);
          bitPackedLevelReader.initFromPage(rowsLeftInPage, in);
        }
        initDataReader(v1.getValueEncoding(), in);
      } else {
        DataPageV2 v2 = (DataPageV2) page;
        if (rleLevelReader != null) {
          rleLevelReader.initDefinitionLevels(v2.getDefinitionLevels().toByteBuffer());
        }
        initDataReader(v2.getDataEncoding(), v2.getData().toInputStream());
      }
    } catch (IOException | RuntimeException e) {
      throw new IOException("could not read page " + page + " in col " + descriptor, e);
    }
  }

  /** Positions the reader of the page's encoding at the first value. */
  private void initDataReader(Encoding encoding, ByteBufferInputStream in) throws IOException {
    pageEncoding = encoding;
    if (encoding.usesDictionary()) {
      if (dictionary == null) {
        throw new IOException("the dictionary was missing for encoding " + encoding);
      }
      dictionaryIdReader.initDictionaryIds(in.slice(in.available()));
    } else if (usesPlainUpdater()) {
      plainReader.initFromPage(in.slice(in.available()));
    } else {
      ValuesReader valuesReader = encoding.getValuesReader(descriptor, VALUES);
      valuesReader.initFromPage(rowsLeftInPage, in);
      perValueReader.setSource(valuesReader);
    }
  }

  @Override
  public int[] getDefinitionLevels() {
    return definitionLevels;
  }
}
