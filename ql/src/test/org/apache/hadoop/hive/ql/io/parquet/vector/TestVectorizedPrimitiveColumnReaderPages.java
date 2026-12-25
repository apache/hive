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

import static org.apache.parquet.schema.MessageTypeParser.parseMessageType;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Iterator;

import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.io.parquet.vector.ParquetRowGroupDecoder.TimestampConversionOptions;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfoFactory;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.bitpacking.ByteBitPackingValuesWriter;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.MessageType;
import org.junit.Test;

/** {@link VectorizedPrimitiveColumnReader} on pages that Hive's writer doesn't produce: legacy, cached and corrupt. */
public class TestVectorizedPrimitiveColumnReaderPages {

  private static final MessageType INT_COLUMN = parseMessageType("message m { required int32 c; }");
  private static final MessageType STRING_COLUMN = parseMessageType("message m { required binary c (UTF8); }");

  /** BIT_PACKED definition levels, from writers before parquet-mr 1.0. A struct field also keeps its levels. */
  @Test
  public void testBitPackedDefinitionLevels() throws IOException {
    int batchSize = 1000;
    int rows = 3 * batchSize;
    MessageType schema = parseMessageType("message m { optional int32 x; optional group s { optional int32 y; } }");
    for (String[] path : new String[][] {{"x"}, {"s", "y"}}) {
      ColumnDescriptor descriptor = schema.getColumnDescription(path);
      int maxLevel = descriptor.getMaxDefinitionLevel();
      ByteBitPackingValuesWriter levels = new ByteBitPackingValuesWriter(maxLevel, Packer.BIG_ENDIAN);
      ByteBuffer values = littleEndianBuffer(rows * Integer.BYTES);
      for (int row = 0; row < rows; row++) {
        levels.writeInteger(level(row, maxLevel));
        if (level(row, maxLevel) == maxLevel) {
          values.putInt(row);
        }
      }
      BytesInput bytes = BytesInput.concat(levels.getBytes(), BytesInput.from(values.flip()));
      VectorizedPrimitiveColumnReader reader = columnReader(schema, path, TypeInfoFactory.intTypeInfo, null,
          page(descriptor, bytes, rows, Encoding.PLAIN));
      for (int first = 0; first < rows; first += batchSize) {
        LongColumnVector vector = new LongColumnVector(batchSize);
        reader.readBatch(batchSize, vector, TypeInfoFactory.intTypeInfo);
        for (int i = 0; i < batchSize; i++) {
          int row = first + i;
          int level = level(row, maxLevel);
          String label = String.join(".", path) + " row " + row;
          assertEquals(label, level < maxLevel, vector.isNull[i]);
          if (level == maxLevel) {
            assertEquals(label, row, vector.vector[i]);
          }
          if (path.length > 1) {
            assertEquals(label, level, reader.getDefinitionLevels()[i]);
          }
        }
      }
    }
  }

  /** Every fifth row is NULL, at each level below the maximum in turn. */
  private static int level(int row, int maxLevel) {
    return row % 5 == 0 ? (row / 5) % maxLevel : maxLevel;
  }

  /** PLAIN values in a buffer of the LLAP cache: direct, read-only, and inside a larger one. */
  @Test
  public void testPlainValuesInACacheBuffer() throws IOException {
    ByteBuffer ints = littleEndianBuffer(2 * Integer.BYTES).putInt(Integer.MIN_VALUE).putInt(42).flip();
    LongColumnVector vector = new LongColumnVector(2);
    columnReader(INT_COLUMN, TypeInfoFactory.intTypeInfo, null, page(INT_COLUMN, cacheBuffer(ints), 2, Encoding.PLAIN))
        .readBatch(2, vector, TypeInfoFactory.intTypeInfo);
    assertEquals(Integer.MIN_VALUE, vector.vector[0]);
    assertEquals(42, vector.vector[1]);

    BytesColumnVector strings = new BytesColumnVector(2);
    strings.initBuffer();
    columnReader(STRING_COLUMN, TypeInfoFactory.stringTypeInfo, null,
        page(STRING_COLUMN, cacheBuffer(plainStrings("first", "second")), 2, Encoding.PLAIN))
        .readBatch(2, strings, TypeInfoFactory.stringTypeInfo);
    assertEquals("first", strings.toString(0));
    assertEquals("second", strings.toString(1));
  }

  /** Strings stay valid after the cache reuses the buffers of the pages they were read from. */
  @Test
  public void testStringsOutliveTheirPages() throws IOException {
    ByteBuffer dictionary = plainStrings("zero", "one");
    // an RLE run of two ids 1 at bit width 1
    ByteBuffer ids = ByteBuffer.wrap(new byte[] {1, 2 << 1, 1});
    ByteBuffer plain = plainStrings("two");
    VectorizedPrimitiveColumnReader reader = columnReader(STRING_COLUMN, TypeInfoFactory.stringTypeInfo,
        new DictionaryPage(BytesInput.from(dictionary), 2, Encoding.PLAIN),
        page(STRING_COLUMN, ids, 2, Encoding.RLE_DICTIONARY), page(STRING_COLUMN, plain, 1, Encoding.PLAIN));
    BytesColumnVector vector = new BytesColumnVector(3);
    vector.initBuffer();
    reader.readBatch(3, vector, TypeInfoFactory.stringTypeInfo);

    for (ByteBuffer released : new ByteBuffer[] {dictionary, ids, plain}) {
      Arrays.fill(released.array(), (byte) 0xFF);
    }
    assertEquals("one", vector.toString(0));
    assertEquals("one", vector.toString(1));
    assertEquals("two", vector.toString(2));
  }

  /** A vector goes from one row group to the next: the strings of each have their own dictionary, or are PLAIN. */
  @Test
  public void testStringsOfRowGroupsInOneVector() throws IOException {
    BytesColumnVector vector = new BytesColumnVector(2);
    vector.initBuffer();
    columnReader(STRING_COLUMN, TypeInfoFactory.stringTypeInfo, null,
        page(STRING_COLUMN, plainStrings("plain", "plain"), 2, Encoding.PLAIN))
        .readBatch(2, vector, TypeInfoFactory.stringTypeInfo);
    for (String value : new String[] {"first", "second"}) {
      // an RLE run of two ids 0 at bit width 1
      ByteBuffer ids = ByteBuffer.wrap(new byte[] {1, 2 << 1, 0});
      vector.reset();
      columnReader(STRING_COLUMN, TypeInfoFactory.stringTypeInfo,
          new DictionaryPage(BytesInput.from(plainStrings(value)), 1, Encoding.PLAIN),
          page(STRING_COLUMN, ids, 2, Encoding.RLE_DICTIONARY)).readBatch(2, vector, TypeInfoFactory.stringTypeInfo);
      assertEquals(value, vector.toString(0));
      assertEquals(value, vector.toString(1));
    }
  }

  /** The length of a corrupt string is rejected before memory is allocated for it. */
  @Test
  public void testCorruptStringLength() throws IOException {
    for (int length : new int[] {-1, 5, Integer.MAX_VALUE}) {
      ByteBuffer page = littleEndianBuffer(2 * Integer.BYTES).putInt(length).putInt(0).flip();
      BytesColumnVector vector = new BytesColumnVector(1);
      vector.initBuffer();
      VectorizedPrimitiveColumnReader reader =
          columnReader(STRING_COLUMN, TypeInfoFactory.stringTypeInfo, null,
              page(STRING_COLUMN, page, 1, Encoding.PLAIN));
      assertThrows("length " + length, ParquetDecodingException.class,
          () -> reader.readBatch(1, vector, TypeInfoFactory.stringTypeInfo));
    }
  }

  @Test
  public void testMissingPage() throws IOException {
    ByteBuffer values = littleEndianBuffer(Integer.BYTES).putInt(1).flip();
    VectorizedPrimitiveColumnReader reader =
        columnReader(INT_COLUMN, TypeInfoFactory.intTypeInfo, null, page(INT_COLUMN, values, 1, Encoding.PLAIN));
    IOException e = assertThrows(IOException.class,
        () -> reader.readBatch(2, new LongColumnVector(2), TypeInfoFactory.intTypeInfo));
    assertTrue(e.getMessage(), e.getMessage().startsWith("no more pages in col [c]"));
  }

  @Test
  public void testDictionaryIdsTooWide() throws IOException {
    ByteBuffer dictionary = littleEndianBuffer(Integer.BYTES).putInt(1).flip();
    ByteBuffer ids = ByteBuffer.wrap(new byte[] {33, 2, 0});
    VectorizedPrimitiveColumnReader reader = columnReader(INT_COLUMN, TypeInfoFactory.intTypeInfo,
        new DictionaryPage(BytesInput.from(dictionary), 1, Encoding.PLAIN),
        page(INT_COLUMN, ids, 1, Encoding.RLE_DICTIONARY));
    IOException e = assertThrows(IOException.class,
        () -> reader.readBatch(1, new LongColumnVector(1), TypeInfoFactory.intTypeInfo));
    assertTrue(e.getMessage(), e.getMessage().startsWith("could not read page"));
    assertEquals("dictionary ids of 33 bits", e.getCause().getMessage());
  }

  /** The reader doesn't read repetition levels, so it rejects a column that has them. */
  @Test
  public void testRepeatedColumn() {
    MessageType schema = parseMessageType("message m { repeated int32 c; }");
    IOException e = assertThrows(IOException.class, () -> columnReader(schema, TypeInfoFactory.intTypeInfo, null));
    assertTrue(e.getMessage(), e.getMessage().startsWith("repeated column"));
  }

  private static ByteBuffer littleEndianBuffer(int size) {
    return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
  }

  /** PLAIN strings: each after its length. */
  private static ByteBuffer plainStrings(String... values) {
    ByteBuffer buffer = littleEndianBuffer(Arrays.stream(values).mapToInt(v -> Integer.BYTES + v.length()).sum());
    for (String value : values) {
      buffer.putInt(value.length()).put(value.getBytes(StandardCharsets.US_ASCII));
    }
    return buffer.flip();
  }

  private static ByteBuffer cacheBuffer(ByteBuffer bytes) {
    int padding = 13;
    ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.remaining() + 2 * padding);
    int end = padding + bytes.remaining();
    buffer.position(padding);
    buffer.put(bytes.duplicate());
    return buffer.limit(end).position(padding).asReadOnlyBuffer();
  }

  private static DataPage page(MessageType schema, ByteBuffer values, int rows, Encoding encoding) {
    return page(schema.getColumns().get(0), BytesInput.from(values), rows, encoding);
  }

  /** A v1 page; its definition levels, if the column has any, are BIT_PACKED. */
  private static DataPage page(ColumnDescriptor column, BytesInput bytes, int rows, Encoding encoding) {
    return new DataPageV1(bytes, rows, (int) bytes.size(), Statistics.createStats(column.getPrimitiveType()),
        Encoding.BIT_PACKED, Encoding.BIT_PACKED, encoding);
  }

  private static VectorizedPrimitiveColumnReader columnReader(MessageType schema, TypeInfo hiveType,
      DictionaryPage dictionary, DataPage... pages) throws IOException {
    return columnReader(schema, new String[] {"c"}, hiveType, dictionary, pages);
  }

  private static VectorizedPrimitiveColumnReader columnReader(MessageType schema, String[] path, TypeInfo hiveType,
      DictionaryPage dictionary, DataPage... pages) throws IOException {
    Iterator<DataPage> next = Arrays.asList(pages).iterator();
    PageReader pageReader = new PageReader() {
      @Override
      public DictionaryPage readDictionaryPage() {
        return dictionary;
      }

      @Override
      public long getTotalValueCount() {
        return Arrays.stream(pages).mapToLong(DataPage::getValueCount).sum();
      }

      @Override
      public DataPage readPage() {
        return next.hasNext() ? next.next() : null;
      }
    };
    return new VectorizedPrimitiveColumnReader(schema.getColumnDescription(path), pageReader,
        new TimestampConversionOptions(false, null, false, true), schema.getType(path), hiveType);
  }
}
