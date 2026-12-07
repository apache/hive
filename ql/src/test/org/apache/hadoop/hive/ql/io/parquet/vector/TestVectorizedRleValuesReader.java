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
 * The hybrid decoder against parquet's own encoder and decoder, over every bit width and random run structure, read
 * in random slice sizes; against known bytes; over the buffer layouts LLAP hands over; across the end of the 8-byte
 * loads; on run headers parquet-mr never writes; and definition levels decoded into NULL flags.
 */
public class TestVectorizedRleValuesReader {

  @Test
  public void testReadIntegers() throws IOException {
    Random rnd = new Random(7);
    for (int bitWidth = 0; bitWidth <= 32; bitWidth++) {
      for (int round = 0; round < 4; round++) {
        int n = 1 + rnd.nextInt(5000);
        int[] values = randomRuns(rnd, bitWidth, n);
        byte[] bytes = encode(bitWidth, values);
        RunLengthBitPackingHybridDecoder reference =
            new RunLengthBitPackingHybridDecoder(bitWidth, new ByteArrayInputStream(bytes));
        VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
        reader.initFromPage(ByteBuffer.wrap(bytes));
        int[] out = new int[n];
        for (int pos = 0; pos < n; ) {
          int slice = Math.min(n - pos, 1 + rnd.nextInt(300));
          reader.readIntegers(slice, out, pos);
          pos += slice;
        }
        for (int k = 0; k < n; k++) {
          int expected = reference.readInt();
          assertEquals(values[k], expected);
          assertEquals("bitWidth " + bitWidth + " round " + round + " value " + k, expected, out[k]);
        }
      }
    }
  }

  /** A dictionary id stream starts with its bit width; an all-NULL page may hold no byte at all. */
  @Test
  public void testDictionaryIds() throws IOException {
    Random rnd = new Random(3);
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(0);
    for (int bitWidth : new int[] { 3, 11, 1, 0, 20 }) {
      int[] values = randomRuns(rnd, bitWidth, 3000);
      byte[] encoded = encode(bitWidth, values);
      byte[] page = new byte[encoded.length + 1];
      page[0] = (byte) bitWidth;
      System.arraycopy(encoded, 0, page, 1, encoded.length);
      reader.initDictionaryIds(ByteBuffer.wrap(page));
      int[] out = new int[values.length];
      reader.readIntegers(values.length, out, 0);
      for (int k = 0; k < values.length; k++) {
        assertEquals("bitWidth " + bitWidth + " id " + k, values[k], out[k]);
      }
    }
    reader.initDictionaryIds(ByteBuffer.allocate(0));
    reader.readIntegers(0, new int[0], 0);
  }

  /**
   * Definition levels of a column with one to seven levels, read in random slices into NULL flags, with and without
   * the struct field's level array, against the levels the stream holds.
   */
  @Test
  public void testDefinitionLevels() throws IOException {
    Random rnd = new Random(11);
    for (int maxLevel = 1; maxLevel <= 7; maxLevel++) {
      int bitWidth = 32 - Integer.numberOfLeadingZeros(maxLevel);
      for (int round = 0; round < 20; round++) {
        int n = 1 + rnd.nextInt(5000);
        int[] written = randomRuns(rnd, bitWidth, n);
        for (int k = 0; k < n; k++) {
          written[k] = written[k] % (maxLevel + 1);
        }
        byte[] bytes = encode(bitWidth, written);
        // Only a one-bit stream may come without the struct field's level array.
        for (boolean withLevels : bitWidth == 1 ? new boolean[] { false, true } : new boolean[] { true }) {
          VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
          reader.initFromPage(ByteBuffer.wrap(bytes));
          boolean[] isNull = new boolean[n];
          int[] levels = withLevels ? new int[n] : null;
          String label = "maxLevel " + maxLevel + " round " + round + " levels " + withLevels;
          for (int pos = 0; pos < n; ) {
            int slice = Math.min(n - pos, 1 + rnd.nextInt(300));
            int expectedNulls = 0;
            for (int k = pos; k < pos + slice; k++) {
              expectedNulls += written[k] < maxLevel ? 1 : 0;
            }
            assertEquals(label + " nulls at " + pos, expectedNulls,
                reader.readDefinitionLevels(slice, maxLevel, isNull, levels, pos));
            pos += slice;
          }
          for (int k = 0; k < n; k++) {
            assertEquals(label + " isNull " + k, written[k] < maxLevel, isNull[k]);
            if (withLevels) {
              assertEquals(label + " level " + k, written[k], levels[k]);
            }
          }
        }
      }
    }
  }

  /** A bit-packed run whose last group the writer truncated decodes the missing levels as NULL. */
  @Test
  public void testTruncatedGroup() {
    // Two groups announced, one byte present: eight non-NULLs, then the missing group.
    byte[] bytes = { (2 << 1) | 1, (byte) 0xFF };
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(1);
    reader.initFromPage(ByteBuffer.wrap(bytes));
    boolean[] isNull = new boolean[16];
    assertEquals(3, reader.readDefinitionLevels(11, 1, isNull, null, 0));
    assertEquals(5, reader.readDefinitionLevels(5, 1, isNull, null, 11));
    for (int k = 0; k < 16; k++) {
      assertEquals("level " + k, k >= 8, isNull[k]);
    }
  }

  /** A one-bit run the stream ends groups before its end decodes every missing level as NULL, as parquet-mr does. */
  @Test
  public void testMissingGroups() throws IOException {
    // Four groups announced, one byte present.
    byte[] bytes = { (4 << 1) | 1, (byte) 0xFF };
    RunLengthBitPackingHybridDecoder reference =
        new RunLengthBitPackingHybridDecoder(1, new ByteArrayInputStream(bytes));
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(1);
    reader.initFromPage(ByteBuffer.wrap(bytes));
    boolean[] isNull = new boolean[32];
    assertEquals(4, reader.readDefinitionLevels(12, 1, isNull, null, 0));
    assertEquals(20, reader.readDefinitionLevels(20, 1, isNull, null, 12));
    for (int k = 0; k < 32; k++) {
      assertEquals("level " + k, reference.readInt() == 0, isNull[k]);
    }
  }

  /**
   * Decodes a fixed byte stream taken from the format description in the {@link VectorizedRleValuesReader} Javadoc:
   *
   * <pre>{@code
   *   03            header (1 << 1) | 1: a bit-packed run of one group
   *   88 C6 FA      the group: values 0..7 at width 3, LSB-first
   *   28            header 20 << 1: an RLE run of 20 values
   *   05            the run's value, ceil(3 / 8) = 1 byte
   * }</pre>
   *
   * <p>The other tests compare the decoder with parquet-mr's encoder and decoder. This one checks it against known
   * bytes instead, so it doesn't depend on how parquet-mr happens to lay out runs. It fails if the decoder:
   *
   * <ul>
   *   <li>reads the run kind from the wrong header bit, or the count from the wrong bits;</li>
   *   <li>takes a bit-packed run's count as values instead of groups of 8;</li>
   *   <li>unpacks the bits of a group in the wrong order, e.g. MSB-first, or reads a group as other than
   *       {@code bitWidth} bytes;</li>
   *   <li>reads an RLE value with the wrong number of bytes;</li>
   *   <li>loses its position when one run ends and the next header starts.</li>
   * </ul>
   *
   * <p>It doesn't cover: draining a run across several calls (see {@link #testReadIntegers}), multi-byte headers, or
   * the 8-byte word loads of {@code unpackWords}. The stream is too short for those (6 bytes, less than one group plus
   * {@code Long.BYTES}), so the group goes through the byte-wise packer.
   */
  @Test
  public void testKnownBytes() {
    // values 0..7 as one bit-packed group of width 3, then an RLE run of 20 x 5
    byte[] bytes = { 0x03, (byte) 0x88, (byte) 0xC6, (byte) 0xFA, 0x28, 0x05 };
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(3);
    reader.initFromPage(ByteBuffer.wrap(bytes));
    int[] out = new int[28];
    reader.readIntegers(28, out, 0);
    for (int k = 0; k < 8; k++) {
      assertEquals(k, out[k]);
    }
    for (int k = 8; k < 28; k++) {
      assertEquals(5, out[k]);
    }
  }

  /**
   * The stream as LLAP hands it over: at a non-zero position inside a larger buffer whose other bytes are 0xFF, on the
   * heap or direct, writable or read-only. A read past the limit would pick up the 0xFF bytes.
   */
  @Test
  public void testBufferLayouts() throws IOException {
    Random rnd = new Random(5);
    for (int bitWidth = 0; bitWidth <= 32; bitWidth++) {
      int n = 1 + rnd.nextInt(3000);
      int[] values = randomRuns(rnd, bitWidth, n);
      byte[] bytes = encode(bitWidth, values);
      int[] levels = new int[n];
      for (int k = 0; k < n; k++) {
        levels[k] = values[k] & 1;
      }
      byte[] levelBytes = encode(1, levels);
      for (boolean direct : new boolean[] { false, true }) {
        for (boolean readOnly : new boolean[] { false, true }) {
          String label = "bitWidth " + bitWidth + " direct " + direct + " readOnly " + readOnly;
          VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
          reader.initFromPage(embed(bytes, direct, readOnly));
          assertArrayEquals(label, values, readInSlices(reader, n, rnd));

          VectorizedRleValuesReader nulls = new VectorizedRleValuesReader(1);
          nulls.initFromPage(embed(levelBytes, direct, readOnly));
          boolean[] isNull = new boolean[n];
          for (int pos = 0; pos < n; ) {
            int slice = Math.min(n - pos, 1 + rnd.nextInt(300));
            nulls.readDefinitionLevels(slice, 1, isNull, null, pos);
            pos += slice;
          }
          for (int k = 0; k < n; k++) {
            assertEquals(label + " isNull " + k, levels[k] == 0, isNull[k]);
          }
        }
      }
    }
  }

  /**
   * Run headers of more than one varint byte: a bit-packed run of 100 groups, longer than the 63 groups parquet-mr's
   * encoder writes in one run, then an RLE run of 100,000 values.
   */
  @Test
  public void testMultiByteRunHeaders() throws IOException {
    for (int bitWidth : new int[] { 1, 5, 17, 32 }) {
      Random rnd = new Random(bitWidth);
      int groups = 100;
      int rle = 100_000;
      int[] values = new int[groups * 8 + rle];
      for (int k = 0; k < groups * 8; k++) {
        values[k] = (int) (rnd.nextLong() & ((1L << bitWidth) - 1));
      }
      Arrays.fill(values, groups * 8, values.length, (int) ((1L << bitWidth) - 1));
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      writeBitPacked(out, bitWidth, values, groups);
      writeUnsignedVarInt(out, rle << 1);
      for (int i = 0; i < (bitWidth + 7) / 8; i++) {
        out.write(values[values.length - 1] >>> (8 * i));
      }
      byte[] bytes = out.toByteArray();
      RunLengthBitPackingHybridDecoder reference =
          new RunLengthBitPackingHybridDecoder(bitWidth, new ByteArrayInputStream(bytes));
      for (int k = 0; k < values.length; k++) {
        assertEquals("bitWidth " + bitWidth + " reference " + k, values[k], reference.readInt());
      }
      VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
      reader.initFromPage(ByteBuffer.wrap(bytes));
      assertArrayEquals("bitWidth " + bitWidth, values, readInSlices(reader, values.length, rnd));
    }
  }

  /**
   * Bit-packed runs ending exactly at the limit and 1 to 8 bytes before it, for every bit width: the groups whose
   * 8-byte loads would cross the limit go through the byte-wise packer, and the switch must not drop, repeat or
   * misread a value. The bytes after the run and past the limit are 0xFF.
   */
  @Test
  public void testWordLoadBoundary() throws IOException {
    Random rnd = new Random(17);
    for (int bitWidth = 1; bitWidth <= 32; bitWidth++) {
      for (int groups = 1; groups <= 10; groups++) {
        int[] values = new int[groups * 8];
        for (int k = 0; k < values.length; k++) {
          values[k] = (int) (rnd.nextLong() & ((1L << bitWidth) - 1));
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeBitPacked(out, bitWidth, values, groups);
        byte[] run = out.toByteArray();
        for (int tail = 0; tail <= Long.BYTES; tail++) {
          byte[] bytes = Arrays.copyOf(run, run.length + tail);
          Arrays.fill(bytes, run.length, bytes.length, (byte) 0xFF);
          VectorizedRleValuesReader reader = new VectorizedRleValuesReader(bitWidth);
          reader.initFromPage(embed(bytes, false, false));
          int[] decoded = new int[values.length];
          reader.readIntegers(values.length, decoded, 0);
          assertArrayEquals("bitWidth " + bitWidth + " groups " + groups + " tail " + tail, values, decoded);
        }
      }
    }
  }

  /** A bit-packed run header whose value count overflows an int fails, as parquet-mr's decoder does. */
  @Test
  public void testRunLengthOverflow() {
    // varint (2^28 << 1) | 1: a bit-packed run of 2^28 groups, 2^31 values
    byte[] bytes = { (byte) 0x81, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x02, 1, 2, 3, 4, 5, 6, 7, 8 };
    VectorizedRleValuesReader ids = new VectorizedRleValuesReader(4);
    ids.initFromPage(ByteBuffer.wrap(bytes));
    assertThrows(ParquetDecodingException.class, () -> ids.readIntegers(16, new int[16], 0));
    VectorizedRleValuesReader levels = new VectorizedRleValuesReader(1);
    levels.initFromPage(ByteBuffer.wrap(bytes));
    assertThrows(ParquetDecodingException.class,
        () -> levels.readDefinitionLevels(16, 1, new boolean[16], null, 0));
  }

  /** A run header longer than the 5 bytes an int takes fails rather than wrapping around. */
  @Test
  public void testRunHeaderTooLong() {
    byte[] bytes = { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x01, 0x05 };
    VectorizedRleValuesReader reader = new VectorizedRleValuesReader(3);
    reader.initFromPage(ByteBuffer.wrap(bytes));
    assertThrows(ParquetDecodingException.class, () -> reader.readIntegers(4, new int[4], 0));
  }

  /** Runs of repeated values and runs of random ones, so the encoder writes both RLE and bit-packed runs. */
  private static int[] randomRuns(Random rnd, int bitWidth, int n) {
    long bound = 1L << bitWidth;
    int[] values = new int[n];
    int i = 0;
    while (i < n) {
      int run = 1 + rnd.nextInt(40);
      boolean repeat = rnd.nextBoolean();
      int v = (int) (rnd.nextLong() & (bound - 1));
      for (int k = 0; k < run && i < n; k++, i++) {
        values[i] = repeat ? v : (int) (rnd.nextLong() & (bound - 1));
      }
    }
    return values;
  }

  private static int[] readInSlices(VectorizedRleValuesReader reader, int n, Random rnd) {
    int[] out = new int[n];
    for (int pos = 0; pos < n; ) {
      int slice = Math.min(n - pos, 1 + rnd.nextInt(300));
      reader.readIntegers(slice, out, pos);
      pos += slice;
    }
    return out;
  }

  /** {@code bytes} at position 13 of a buffer of 0xFF bytes, with the limit at their end. */
  private static ByteBuffer embed(byte[] bytes, boolean direct, boolean readOnly) {
    int pad = 13;
    ByteBuffer whole = direct ? ByteBuffer.allocateDirect(bytes.length + 2 * pad)
        : ByteBuffer.allocate(bytes.length + 2 * pad);
    while (whole.hasRemaining()) {
      whole.put((byte) 0xFF);
    }
    whole.position(pad);
    whole.put(bytes);
    whole.limit(pad + bytes.length).position(pad);
    return readOnly ? whole.asReadOnlyBuffer() : whole;
  }

  /** A bit-packed run of the first {@code groups} groups of {@code values}, with its header. */
  private static void writeBitPacked(ByteArrayOutputStream out, int bitWidth, int[] values, int groups) {
    writeUnsignedVarInt(out, (groups << 1) | 1);
    BytePacker packer = Packer.LITTLE_ENDIAN.newBytePacker(bitWidth);
    byte[] group = new byte[bitWidth];
    for (int g = 0; g < groups; g++) {
      packer.pack8Values(values, g * 8, group, 0);
      out.write(group, 0, bitWidth);
    }
  }

  private static void writeUnsignedVarInt(ByteArrayOutputStream out, int value) {
    while ((value & ~0x7F) != 0) {
      out.write((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    out.write(value);
  }

  private static byte[] encode(int bitWidth, int[] values) throws IOException {
    try (RunLengthBitPackingHybridEncoder encoder =
        new RunLengthBitPackingHybridEncoder(bitWidth, 64, 64 << 10, new HeapByteBufferAllocator())) {
      for (int v : values) {
        encoder.writeInt(v);
      }
      return encoder.toBytes().toByteArray();
    }
  }
}
