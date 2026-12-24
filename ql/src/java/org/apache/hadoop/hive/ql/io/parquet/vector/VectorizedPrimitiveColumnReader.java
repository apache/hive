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
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.schema.Type;

import java.io.IOException;
import java.time.ZoneId;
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
 *       <li>dictionary pages: {@code dictionaryIdReader} decodes the ids, and the updater gathers the values from the
 *           dictionary, converted once per column chunk;</li>
 *       <li>PLAIN pages, when the updater reads them in bulk: {@link VectorizedPlainValuesReader} reads the values
 *           straight from the page buffer;</li>
 *       <li>every other encoding (DELTA_*, RLE booleans, and PLAIN for pairings without a bulk updater): parquet-mr's
 *           reader for the encoding, read through {@link PerValueUpdater}.</li>
 *     </ul>
 *   </li>
 * </ol>
 *
 * <p>{@link ParquetVectorUpdaterFactory} picks the updater once, at the first batch, from the Parquet type, the Hive
 * type and the class of the vector.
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
 * <p>After the last slice, the batch is marked repeating only if the caller allowed it, no row is NULL, and the updater
 * agrees. When every slice came from a dictionary page, every row reading the same id is enough; otherwise the values
 * are compared (doubles by their bits). String batches are never repeating, and HiveDecimal batches only when they
 * have one row.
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
  private final int maxDefLevel;
  private final boolean hasDictionary;
  private final boolean structField;
  private final ParquetVectorUpdaterFactory updaterFactory;
  /** Definition levels, null when maxDefLevel is 0. */
  private final VectorizedRleValuesReader levelReader;
  /** The definition levels of a page in the legacy BIT_PACKED encoding, or null. */
  private ValuesReader bitPackedLevelReader;
  private final VectorizedRleValuesReader dictionaryIdReader = new VectorizedRleValuesReader(0);
  private final VectorizedPlainValuesReader plainReader = new VectorizedPlainValuesReader();
  private ParquetVectorUpdater updater;
  /** Reads the pages the updater does not read in bulk. */
  private PerValueUpdater perValue;
  private ParquetVectorUpdater pageUpdater;
  private int[] ids = new int[0];
  /** A struct field's definition levels, where the struct reader finds its own NULLs. */
  private int[] definitionLevels;
  private int valuesLeftInPage;
  private boolean dictionaryEncoded;

  public VectorizedPrimitiveColumnReader(
      ColumnDescriptor descriptor,
      PageReader pageReader,
      boolean skipTimestampConversion,
      ZoneId writerTimezone,
      boolean skipProlepticConversion,
      boolean legacyConversionEnabled,
      Type type,
      TypeInfo hiveType)
      throws IOException {
    if (descriptor.getMaxRepetitionLevel() != 0) {
      throw new IOException("repeated column " + descriptor + " cannot be read as a primitive column");
    }
    this.descriptor = descriptor;
    this.pageReader = pageReader;
    this.maxDefLevel = descriptor.getMaxDefinitionLevel();
    this.levelReader = maxDefLevel == 0
        ? null
        : new VectorizedRleValuesReader(BytesUtils.getWidthFromMaxInt(maxDefLevel));
    this.structField = descriptor.getPath().length > 1;
    DictionaryPage dictionary = pageReader.readDictionaryPage();
    this.hasDictionary = dictionary != null;
    this.updaterFactory = new ParquetVectorUpdaterFactory(descriptor, type.asPrimitiveType(), hiveType,
        dictionary, skipTimestampConversion, writerTimezone, skipProlepticConversion, legacyConversionEnabled);
  }

  @Override
  public void readBatch(int total, ColumnVector column, TypeInfo columnType) throws IOException {
    if (total == 0) {
      return;
    }
    beginBatch(total, column);
    boolean dictionaryOnly = true;
    boolean sameIds = true;
    int firstId = 0;
    int rowId = 0;
    while (rowId < total) {
      if (valuesLeftInPage == 0) {
        readNextPage();
      }
      int n = Math.min(total - rowId, valuesLeftInPage);
      int nonNull = n - readLevels(n, column, rowId);
      if (dictionaryEncoded) {
        dictionaryIdReader.readIntegers(nonNull, ids, 0);
        if (rowId == 0 && nonNull > 0) {
          firstId = ids[0];
        }
        sameIds = sameIds && allEqual(ids, nonNull, firstId);
        updater.decodeDictionaryIds(n, nonNull, rowId, column, ids);
      } else {
        dictionaryOnly = false;
        pageUpdater.readValues(n, nonNull, rowId, column, plainReader);
      }
      valuesLeftInPage -= n;
      rowId += n;
    }
    // A NULL makes a batch non-repeating, as does a caller that did not allow it (a struct field).
    column.isRepeating = column.isRepeating && column.noNulls
        && updater.isRepeating(column, total, dictionaryOnly, sameIds);
  }

  /** Whether {@code ids[0 .. n)} all equal {@code id}. */
  private static boolean allEqual(int[] ids, int n, int id) {
    for (int i = 0; i < n; i++) {
      if (ids[i] != id) {
        return false;
      }
    }
    return true;
  }

  /** Picks the updater at the first batch, once the vector type is known, and sizes the arrays of a batch. */
  private void beginBatch(int total, ColumnVector column) throws IOException {
    if (updater == null) {
      updater = updaterFactory.create(column);
      perValue = updaterFactory.perValue(updater);
    }
    if (ids.length < total) {
      ids = new int[total];
      definitionLevels = structField ? new int[total] : null;
    }
    updater.beginBatch(column);
  }

  /**
   * The definition levels of the next {@code n} rows into the NULL flags and, for a struct field, into
   * {@link #definitionLevels}; returns how many rows are NULL. A field with no definition level stays at level 0.
   */
  private int readLevels(int n, ColumnVector column, int rowId) {
    if (levelReader == null) {
      Arrays.fill(column.isNull, rowId, rowId + n, false);
      return 0;
    }
    int nulls = bitPackedLevelReader == null
        ? levelReader.readDefinitionLevels(n, maxDefLevel, column.isNull, definitionLevels, rowId)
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
    valuesLeftInPage = page.getValueCount();
    try {
      bitPackedLevelReader = null;
      if (page instanceof DataPageV1 v1) {
        ByteBufferInputStream in = v1.getBytes().toInputStream();
        if (levelReader != null && v1.getDlEncoding() == Encoding.RLE) {
          levelReader.initFromPage(in.slice(BytesUtils.readIntLittleEndian(in)));
        } else if (levelReader != null) {
          bitPackedLevelReader = v1.getDlEncoding().getValuesReader(descriptor, DEFINITION_LEVEL);
          bitPackedLevelReader.initFromPage(valuesLeftInPage, in);
        }
        initValues(v1.getValueEncoding(), in);
      } else {
        DataPageV2 v2 = (DataPageV2) page;
        if (levelReader != null) {
          levelReader.initFromPage(v2.getDefinitionLevels().toByteBuffer());
        }
        initValues(v2.getDataEncoding(), v2.getData().toInputStream());
      }
    } catch (IOException e) {
      throw new IOException("could not read page " + page + " in col " + descriptor, e);
    }
  }

  /**
   * Sets up the values of a page: dictionary ids; the page buffer itself for a PLAIN page the updater reads in bulk;
   * otherwise parquet-mr's reader for the encoding, read per value.
   */
  private void initValues(Encoding encoding, ByteBufferInputStream in) throws IOException {
    dictionaryEncoded = encoding.usesDictionary();
    if (dictionaryEncoded) {
      if (!hasDictionary) {
        throw new IOException("the dictionary was missing for encoding " + encoding);
      }
      dictionaryIdReader.initDictionaryIds(in.slice(in.available()));
    } else if (encoding == Encoding.PLAIN && updater.readsPlainInBulk()) {
      plainReader.initFromPage(in.slice(in.available()));
      pageUpdater = updater;
    } else {
      ValuesReader values = encoding.getValuesReader(descriptor, VALUES);
      values.initFromPage(valuesLeftInPage, in);
      perValue.startPage(values);
      pageUpdater = perValue;
    }
  }

  @Override
  public int[] getDefinitionLevels() {
    return definitionLevels;
  }
}
