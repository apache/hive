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

import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.bitpacking.BytePacker;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridDecoder;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.io.ParquetDecodingException;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * {@link VectorizedRleValuesReader} against the values parquet-mr's encoder was given, for every bit width and read in
 * slices of random size; and against streams the encoder doesn't write.
 */
public class TestVectorizedRleValuesReader {

  private static final int MAX_BIT_WIDTH = Integer.SIZE;
  private static final int GROUP_SIZE = 8;
  /** The longest run {@link #randomRuns} makes, and the longest slice {@link #forEachSlice} reads. */
  private static final int MAX_RUN = 40;
  private static final int MAX_SLICE = 300;
  private static final byte ALL_ONES = (byte) 0xFF;

  /** Where the bytes of a page are: a heap array, or an LLAP cache buffer. */
  private enum Layout {
    HEAP(false, false), READ_ONLY_HEAP(false, true), DIRECT(true, false), READ_ONLY_DIRECT(true, true);

    private final boolean direct;
    private final boolean readOnly;

    Layout(boolean direct, boolean readOnly) {
      this.direct = direct;
      this.readOnly = readOnly;
    }

    /** {@code bytes} inside a larger buffer of ones, which a read past the limit would return. */
    ByteBuffer bufferOf(byte[] bytes) {
      int padding = 13;
      int size = bytes.length + 2 * padding;
      ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(size) : ByteBuffer.allocate(size);
      while (buffer.hasRemaining()) {
        buffer.put(ALL_ONES);
      }
      buffer.position(padding);
      buffer.put(bytes);
      buffer.limit(padding + bytes.length).position(padding);
      return readOnly ? buffer.asReadOnlyBuffer() : buffer;
    }
  }

  private final Random rnd = new Random(7);

  @Test
  public void testReadIntegers() throws IOException {
    for (int bitWidth = 0; bitWidth <= MAX_BIT_WIDTH; bitWidth++) {
      for (Layout layout : Layout.values()) {
        int[] values = randomRuns(bitWidth);
        VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
        reader.initFromPage(layout.bufferOf(encode(bitWidth, values)));
        assertArrayEquals("bitWidth " + bitWidth + " " + layout, values, readInSlices(reader, values.length));
      }
    }
  }

  /** The ids of each page come after their bit width; an all-NULL page may hold no byte at all. */
  @Test
  public void testDictionaryIds() throws IOException {
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(0);
    for (int bitWidth : new int[] {3, 11, 1, 0, 20}) {
      int[] ids = randomRuns(bitWidth);
      byte[] encoded = encode(bitWidth, ids);
      reader.initDictionaryIds(
          ByteBuffer.allocate(1 + encoded.length).put((byte) bitWidth).put(encoded).flip());
      assertArrayEquals("bitWidth " + bitWidth, ids, readInSlices(reader, ids.length));
    }
    reader.initDictionaryIds(ByteBuffer.allocate(0));
    reader.readIntegers(0, new int[0], 0);
  }

  @Test
  public void testDefinitionLevels() throws IOException {
    for (int maxLevel = 1; maxLevel <= 7; maxLevel++) {
      int bitWidth = BytesUtils.getWidthFromMaxInt(maxLevel);
      for (Layout layout : Layout.values()) {
        int[] written = randomRuns(bitWidth);
        for (int i = 0; i < written.length; i++) {
          written[i] %= maxLevel + 1;
        }
        byte[] bytes = encode(bitWidth, written);
        assertReadsLevels(layout.bufferOf(bytes), maxLevel, written, new int[written.length]);
        if (maxLevel == 1) {
          // a top-level column doesn't keep its levels
          assertReadsLevels(layout.bufferOf(bytes), maxLevel, written, null);
        }
      }
    }
  }

  private void assertReadsLevels(ByteBuffer page, int maxLevel, int[] written, int[] levels) {
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(BytesUtils.getWidthFromMaxInt(maxLevel));
    reader.initFromPage(page);
    boolean[] isNull = new boolean[written.length];
    forEachSlice(written.length, (offset, n) -> {
      long nulls = Arrays.stream(written, offset, offset + n).filter(level -> level < maxLevel).count();
      assertEquals("NULLs of " + n + " rows from " + offset, nulls,
          reader.readDefinitionLevels(n, maxLevel, isNull, levels, offset));
    });
    for (int i = 0; i < written.length; i++) {
      assertEquals("maxLevel " + maxLevel + " row " + i, written[i] < maxLevel, isNull[i]);
    }
    if (levels != null) {
      assertArrayEquals("maxLevel " + maxLevel, written, levels);
    }
  }

  /** The example of the {@link VectorizedRleValuesReader} Javadoc, byte by byte. */
  @Test
  public void testKnownBytes() {
    byte[] bytes = {
        (1 << 1) | 1,                          // a bit-packed run of one group
        (byte) 0x88, (byte) 0xC6, (byte) 0xFA, // 0 to 7 in 3 bits each
        20 << 1,                               // an RLE run of 20 values
        5};
    int[] expected = new int[GROUP_SIZE + 20];
    Arrays.setAll(expected, i -> i < GROUP_SIZE ? i : 5);

    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(3);
    reader.initFromPage(ByteBuffer.wrap(bytes));
    assertArrayEquals(expected, readInSlices(reader, expected.length));
  }

  /** Runs longer than the encoder's, whose headers take more than one byte. */
  @Test
  public void testMultiByteRunHeaders() throws IOException {
    int groups = 100;
    int rleCount = 100_000;
    for (int bitWidth : new int[] {1, 5, 17, 32}) {
      int[] values = Arrays.copyOf(randomValues(bitWidth, groups * GROUP_SIZE), groups * GROUP_SIZE + rleCount);
      int repeated = randomValue(bitWidth);
      Arrays.fill(values, groups * GROUP_SIZE, values.length, repeated);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      writeBitPacked(out, bitWidth, values, groups);
      BytesUtils.writeUnsignedVarInt(rleCount << 1, out);
      for (int i = 0; i < BytesUtils.paddedByteCountFromBits(bitWidth); i++) {
        out.write(repeated >>> (Byte.SIZE * i));
      }
      VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
      reader.initFromPage(ByteBuffer.wrap(out.toByteArray()));
      assertArrayEquals("bitWidth " + bitWidth, values, readInSlices(reader, values.length));
    }
  }

  /** Groups are unpacked by 8-byte loads up to where a load would cross the limit: runs that end around there. */
  @Test
  public void testWordLoadBoundary() throws IOException {
    for (int bitWidth = 1; bitWidth <= MAX_BIT_WIDTH; bitWidth++) {
      for (int groups = 1; groups <= 10; groups++) {
        int[] values = randomValues(bitWidth, groups * GROUP_SIZE);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeBitPacked(out, bitWidth, values, groups);
        for (int bytesAfterRun = 0; bytesAfterRun <= Long.BYTES; bytesAfterRun++) {
          VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
          reader.initFromPage(Layout.HEAP.bufferOf(out.toByteArray()));
          int[] decoded = new int[values.length];
          reader.readIntegers(values.length, decoded, 0);
          assertArrayEquals("bitWidth " + bitWidth + " groups " + groups + " bytes after " + bytesAfterRun, values,
              decoded);
          out.write(ALL_ONES);
        }
      }
    }
  }

  /** The bytes missing from the last group of a page are zeros, as for parquet-mr's decoder. */
  @Test
  public void testTruncatedGroup() throws IOException {
    int bitWidth = 3;
    // the group of testKnownBytes without its last byte, which has the values from the sixth on
    byte[] bytes = {(1 << 1) | 1, (byte) 0x88, (byte) 0xC6};
    int[] expected = {0, 1, 2, 3, 4, 1, 0, 0};
    assertArrayEquals(expected, readWithParquet(bitWidth, bytes, GROUP_SIZE));

    int[] whole = new int[GROUP_SIZE];
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
    reader.initFromPage(Layout.HEAP.bufferOf(bytes));
    reader.readIntegers(GROUP_SIZE, whole, 0);
    assertArrayEquals(expected, whole);

    int[] inTwoSlices = new int[GROUP_SIZE];
    reader.initFromPage(Layout.HEAP.bufferOf(bytes));
    reader.readIntegers(5, inTwoSlices, 0);
    reader.readIntegers(3, inTwoSlices, 5);
    assertArrayEquals(expected, inTwoSlices);
  }

  /** The levels missing from a page that ends groups before its run does are zeros too: NULLs. */
  @Test
  public void testMissingGroups() throws IOException {
    int rows = 4 * GROUP_SIZE;
    byte[] bytes = {(4 << 1) | 1, ALL_ONES};
    int[] levels = readWithParquet(1, bytes, rows);
    assertEquals("levels in the page", GROUP_SIZE, Arrays.stream(levels).sum());

    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(1);
    reader.initFromPage(Layout.HEAP.bufferOf(bytes));
    boolean[] isNull = new boolean[rows];
    assertEquals(4, reader.readDefinitionLevels(12, 1, isNull, null, 0));
    assertEquals(20, reader.readDefinitionLevels(20, 1, isNull, null, 12));
    for (int i = 0; i < rows; i++) {
      assertEquals("row " + i, levels[i] == 0, isNull[i]);
    }
  }

  /** The value count of a bit-packed run, 8 times the group count of its header, overflows an int. */
  @Test
  public void testRunLengthOverflow() throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    BytesUtils.writeUnsignedVarInt(((1 << 28) << 1) | 1, out);
    out.writeBytes(new byte[Long.BYTES]);
    ByteBuffer page = ByteBuffer.wrap(out.toByteArray());

    VectorizedRleValuesReader ids = new VectorizedRleValuesReader(4);
    ids.initFromPage(page);
    assertThrows(ParquetDecodingException.class, () -> ids.readIntegers(16, new int[16], 0));
    VectorizedRleValuesReader levels = new VectorizedRleValuesReader(1);
    levels.initFromPage(page);
    assertThrows(ParquetDecodingException.class,
        () -> levels.readDefinitionLevels(16, 1, new boolean[16], null, 0));
  }

  /** An int takes at most 5 bytes in a run header. */
  @Test
  public void testRunHeaderTooLong() {
    byte moreBytesFollow = (byte) 0x80;
    byte[] bytes = {moreBytesFollow, moreBytesFollow, moreBytesFollow, moreBytesFollow, moreBytesFollow, 1, 5};
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(3);
    reader.initFromPage(ByteBuffer.wrap(bytes));
    assertThrows(ParquetDecodingException.class, () -> reader.readIntegers(4, new int[4], 0));
  }

  private int randomValue(int bitWidth) {
    return (int) (rnd.nextLong() & ((1L << bitWidth) - 1));
  }

  private int[] randomValues(int bitWidth, int n) {
    int[] values = new int[n];
    Arrays.setAll(values, i -> randomValue(bitWidth));
    return values;
  }

  /** Stretches of one repeated value and of different ones, so the encoder writes both RLE and bit-packed runs. */
  private int[] randomRuns(int bitWidth) {
    int[] values = randomValues(bitWidth, 1 + rnd.nextInt(5000));
    for (int from = 0; from < values.length;) {
      int to = Math.min(values.length, from + 1 + rnd.nextInt(MAX_RUN));
      if (rnd.nextBoolean()) {
        Arrays.fill(values, from, to, values[from]);
      }
      from = to;
    }
    return values;
  }

  private interface Slice {
    void read(int offset, int n);
  }

  private void forEachSlice(int total, Slice slice) {
    for (int offset = 0; offset < total;) {
      int n = Math.min(total - offset, 1 + rnd.nextInt(MAX_SLICE));
      slice.read(offset, n);
      offset += n;
    }
  }

  private int[] readInSlices(VectorizedRleValuesReader reader, int total) {
    int[] out = new int[total];
    forEachSlice(total, (offset, n) -> reader.readIntegers(n, out, offset));
    return out;
  }

  private static int[] readWithParquet(int bitWidth, byte[] bytes, int n) throws IOException {
    RunLengthBitPackingHybridDecoder decoder =
        new RunLengthBitPackingHybridDecoder(bitWidth, new ByteArrayInputStream(bytes));
    int[] values = new int[n];
    for (int i = 0; i < n; i++) {
      values[i] = decoder.readInt();
    }
    return values;
  }

  /** A bit-packed run of the first {@code groups} groups of {@code values}, with its header. */
  private static void writeBitPacked(ByteArrayOutputStream out, int bitWidth, int[] values, int groups)
      throws IOException {
    BytesUtils.writeUnsignedVarInt((groups << 1) | 1, out);
    BytePacker packer = Packer.LITTLE_ENDIAN.newBytePacker(bitWidth);
    byte[] group = new byte[bitWidth];
    for (int g = 0; g < groups; g++) {
      packer.pack8Values(values, g * GROUP_SIZE, group, 0);
      out.write(group, 0, bitWidth);
    }
  }

  private static byte[] encode(int bitWidth, int[] values) throws IOException {
    int slabSize = 64;
    int pageSize = 64 * 1024;
    try (RunLengthBitPackingHybridEncoder encoder =
        new RunLengthBitPackingHybridEncoder(bitWidth, slabSize, pageSize, new HeapByteBufferAllocator())) {
      for (int v : values) {
        encoder.writeInt(v);
      }
      return encoder.toBytes().toByteArray();
    }
  }
}
