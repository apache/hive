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
import org.apache.parquet.column.values.bitpacking.BytePacker;
import org.apache.parquet.column.values.bitpacking.Packer;
import org.apache.parquet.io.ParquetDecodingException;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Decoder of Parquet's RLE / bit-packed hybrid encoding, used here for definition levels and dictionary ids. It reads
 * the page buffer by absolute index from {@code position()} to {@code limit()}, and keeps its run state between calls,
 * so a page can be drained in batch slices of any size.
 *
 * <h2>Format</h2>
 *
 * <p>The stream is a sequence of runs. Each starts with an unsigned varint header whose lowest bit says what follows:
 *
 * <pre>{@code
 *   header = (count << 1) | 0    RLE run:        one value of ceil(bitWidth / 8) bytes, little-endian,
 *                                                 repeated count times
 *   header = (groups << 1) | 1   bit-packed run: groups x 8 values, each group exactly bitWidth bytes
 * }</pre>
 *
 * <p>Within a bit-packed group, value {@code k} is bits {@code [k * bitWidth, (k + 1) * bitWidth)}, counting from the
 * least significant bit of the group's first byte. With a bit width of 3, eight values fill three bytes:
 *
 * <pre>{@code
 *   bit       7  6  5  4  3  2  1  0       7  6  5  4  3  2  1  0       7  6  5  4  3  2  1  0
 *   byte 0   v2 v2 v1 v1 v1 v0 v0 v0  byte 1 v5 v4 v4 v4 v3 v3 v3 v2  byte 2 v7 v7 v7 v6 v6 v6 v5 v5
 * }</pre>
 *
 * <p>A level stream is the whole buffer: a v1 page's levels after their 4-byte length, or a v2 page's level buffer. A
 * dictionary id stream starts with one byte giving the bit width; an all-NULL page may have no bytes at all.
 *
 * <h2>Run state between calls</h2>
 *
 * <p>{@code valuesLeftInRun} counts the values left in the current run, so the next call continues the run instead of
 * reading a header. A bit-packed run can only be unpacked a group of 8 at a time, so a call that ends inside a group
 * unpacks the whole group into {@code bufferedGroup} and leaves the rest for the next call, counted by
 * {@code valuesLeftInGroup}:
 *
 * <pre>{@code
 *   bit-packed run:   [ group 0 ][ group 1 ][ group 2 ][ group 3 ] ...
 *   call 1, n = 21:   |  16 values: whole groups  |5 |              21 / 8 = 2 whole groups, then 5 of group 2
 *   call 2, n = ...:                                 |3 | ...        the 3 values left in group 2, then the stream
 * }</pre>
 *
 * <h2>Unpacking bit-packed groups</h2>
 *
 * <p>Whole groups unpack with little-endian 8-byte loads. Up to a bit width of 16, a load holds the 4 values of half a
 * group, which starts at a byte or in the middle of one. A wider value takes a load of its own, shifted by the value's
 * bit offset within its first byte (at most 7); up to 32 bits plus that offset fit in the 64 loaded bits. The last load
 * of {@code g} groups starts at byte {@code g * bitWidth - 1} at the latest, so it stays inside the stream while
 * {@code g * bitWidth + Long.BYTES <= limit - position}, which bounds the groups unpacked this way. The groups past
 * that bound use parquet's byte-wise {@code BytePacker}. A writer may truncate the last group of a page; its missing
 * bytes decode as zeros. A bit width of 0, as for a dictionary of one entry, takes no bytes and decodes as zeros.
 *
 * <p>Definition levels of bit width 1, the levels of every optional top-level column, take a faster path in
 * {@code readNullFlags}: an RLE run is one fill of the NULL flags, and each byte of a bit-packed run is 8 NULL flags at
 * once, its NULL count being {@code 8 - bitCount(byte)}.
 */
final class VectorizedRleValuesReader {

  /** Values in a bit-packed group. */
  private static final int GROUP_SIZE = 8;

  /** A run header byte holds 7 bits of the header, the low ones first, and a flag that more bytes follow. */
  private static final int VARINT_BITS = 7;
  private static final int VARINT_PAYLOAD = 0x7F;
  private static final int VARINT_MORE = 0x80;

  /** Bit {@code i} of a stream is bit {@code i & BIT_MASK} of byte {@code i >>> BYTE_SHIFT}. */
  static final int BYTE_SHIFT = 3;
  static final int BIT_MASK = Byte.SIZE - 1;

  private int bitWidth;
  /** The bytes that the value of an RLE run takes. */
  private int byteWidth;
  private BytePacker packer;

  private ByteBuffer buffer;
  private int position;
  private int limit;

  /** Whether the current run is bit-packed; otherwise it repeats {@link #rleValue}. */
  private boolean isBitPackedRun;
  private int rleValue;
  private int valuesLeftInRun;

  /** The values of a group that a call ended inside; the last {@link #valuesLeftInGroup} are still unread. */
  private final int[] bufferedGroup = new int[GROUP_SIZE];
  private int valuesLeftInGroup;
  /** The bytes of a group that the writer truncated, followed by zeros. */
  private byte[] paddedGroupBytes;

  VectorizedRleValuesReader(int bitWidth) {
    setBitWidth(bitWidth);
  }

  private void setBitWidth(int bitWidth) {
    this.bitWidth = bitWidth;
    this.byteWidth = BytesUtils.paddedByteCountFromBits(bitWidth);
    this.packer = Packer.LITTLE_ENDIAN.newBytePacker(bitWidth);
    this.paddedGroupBytes = new byte[bitWidth];
  }

  /** A level stream: the whole buffer. */
  void initDefinitionLevels(ByteBuffer page) {
    reset(page, page.position(), page.limit());
  }

  /** A dictionary id stream, whose first byte is the bit width; an all-NULL page may carry no byte at all. */
  void initDictionaryIds(ByteBuffer page) {
    int start = page.position();
    int width = page.hasRemaining() ? Byte.toUnsignedInt(page.get(start)) : 0;
    if (width > Integer.SIZE) {
      throw new ParquetDecodingException("dictionary ids of " + width + " bits");
    }
    if (width != bitWidth) {
      setBitWidth(width);
    }
    reset(page, Math.min(start + 1, page.limit()), page.limit());
  }

  private void reset(ByteBuffer page, int start, int end) {
    buffer = page.order() == ByteOrder.LITTLE_ENDIAN
        ? page
        : page.duplicate().order(ByteOrder.LITTLE_ENDIAN);
    position = start;
    limit = end;
    valuesLeftInRun = 0;
    valuesLeftInGroup = 0;
  }

  /**
   * Decode the next {@code n} definition levels into {@code isNull[offset ..)}, a level below {@code maxLevel} being
   * NULL, and into {@code levels[offset ..)} unless it is null; returns how many are NULL.
   */
  int readDefinitionLevels(int n, int maxLevel, boolean[] isNull, int[] levels, int offset) {
    int end = offset + n;
    if (bitWidth == 1) {
      int nulls = readNullFlags(n, isNull, offset);
      if (levels != null) {
        for (int i = offset; i < end; i++) {
          levels[i] = isNull[i] ? 0 : 1;
        }
      }
      return nulls;
    }
    // A column with more than one level is a struct field, which always keeps its levels.
    readIntegers(n, levels, offset);
    int nulls = 0;
    for (int i = offset; i < end; i++) {
      boolean nullValue = levels[i] < maxLevel;
      isNull[i] = nullValue;
      nulls += nullValue ? 1 : 0;
    }
    return nulls;
  }

  /**
   * Decode the next {@code n} values into {@code out[offset .. offset + n)}. Each step takes one source: the rest of
   * the buffered group, an RLE run, or the whole groups of a bit-packed run; {@link #prepareNextValues} first
   * starts the next run or buffers a group the slice ends inside.
   */
  void readIntegers(int n, int[] out, int offset) {
    int end = offset + n;
    while (offset < end) {
      int left = end - offset;
      if (valuesLeftInGroup == 0) {
        prepareNextValues(left);
      }
      int k;
      if (valuesLeftInGroup > 0) {
        k = Math.min(left, valuesLeftInGroup);
        System.arraycopy(bufferedGroup, GROUP_SIZE - valuesLeftInGroup, out, offset, k);
        valuesLeftInGroup -= k;
      } else if (!isBitPackedRun) {
        k = Math.min(left, valuesLeftInRun);
        Arrays.fill(out, offset, offset + k, rleValue);
        valuesLeftInRun -= k;
      } else {
        k = unpackGroups(out, offset, Math.min(left, valuesLeftInRun) / GROUP_SIZE);
      }
      offset += k;
    }
  }

  /**
   * With no buffered values: read the next run header if the run is used up, then buffer the next group of a
   * bit-packed run when the slice ends inside it.
   */
  private void prepareNextValues(int left) {
    if (valuesLeftInRun == 0) {
      readRunHeader();
    }
    if (isBitPackedRun && left < GROUP_SIZE && valuesLeftInRun > 0) {
      bufferGroup();
    }
  }

  /**
   * Decode the next {@code n} values of a bit width 1 stream as NULL flags, value 0 being NULL, into
   * {@code isNull[offset .. offset + n)}; returns how many are NULL. A bit-packed group is one byte.
   */
  private int readNullFlags(int n, boolean[] isNull, int offset) {
    int end = offset + n;
    int nulls = 0;
    while (offset < end) {
      int left = end - offset;
      if (valuesLeftInGroup == 0) {
        prepareNextValues(left);
      }
      int k;
      if (valuesLeftInGroup > 0) {
        k = Math.min(left, valuesLeftInGroup);
        for (int i = GROUP_SIZE - valuesLeftInGroup, j = offset; j < offset + k; i++, j++) {
          boolean nullValue = bufferedGroup[i] == 0;
          isNull[j] = nullValue;
          nulls += nullValue ? 1 : 0;
        }
        valuesLeftInGroup -= k;
      } else if (!isBitPackedRun) {
        k = Math.min(left, valuesLeftInRun);
        boolean nullRun = rleValue == 0;
        Arrays.fill(isNull, offset, offset + k, nullRun);
        nulls += nullRun ? k : 0;
        valuesLeftInRun -= k;
      } else {
        // A run cut short by the end of the stream decodes its missing bytes as zeros, as parquet-mr's decoder does.
        int groups = Math.clamp(limit - position, 0, Math.min(left, valuesLeftInRun) / GROUP_SIZE);
        int j = offset;
        for (int stop = position + groups; position < stop; position++) {
          int levels = Byte.toUnsignedInt(buffer.get(position));
          for (int bit = 0; bit < GROUP_SIZE; bit++, j++) {
            isNull[j] = (levels & (1 << bit)) == 0;
          }
          nulls += GROUP_SIZE - Integer.bitCount(levels);
        }
        k = groups * GROUP_SIZE;
        valuesLeftInRun -= k;
        if (k == 0 && valuesLeftInRun > 0) {
          // A truncated last group goes through the group buffer.
          bufferGroup();
        }
      }
      offset += k;
    }
    return nulls;
  }

  /** Unpack {@code groups} whole groups of the bit-packed run into {@code out[offset ..)}; returns the value count. */
  private int unpackGroups(int[] out, int offset, int groups) {
    // Groups whose 8-byte loads stay inside the stream unpack by word; the rest byte-wise.
    int wordGroups = bitWidth == 0
        ? 0
        : Math.clamp((limit - position - Long.BYTES) / bitWidth, 0, groups);
    unpackGroupsByWord(out, offset, wordGroups);
    for (int g = wordGroups; g < groups; g++) {
      unpackGroup(out, offset + g * GROUP_SIZE);
    }
    int n = groups * GROUP_SIZE;
    valuesLeftInRun -= n;
    return n;
  }

  /** Unpack the next group of the bit-packed run into {@link #bufferedGroup}, for a slice that ends inside it. */
  private void bufferGroup() {
    unpackGroup(bufferedGroup, 0);
    valuesLeftInRun -= GROUP_SIZE;
    valuesLeftInGroup = GROUP_SIZE;
  }

  private void readRunHeader() {
    int header = readUnsignedVarInt();
    isBitPackedRun = (header & 1) == 1;
    if (isBitPackedRun) {
      int groups = header >>> 1;
      if (groups > Integer.MAX_VALUE / GROUP_SIZE) {
        throw runTooLongException(groups);
      }
      valuesLeftInRun = groups * GROUP_SIZE;
    } else {
      valuesLeftInRun = header >>> 1;
      rleValue = 0;
      for (int i = 0; i < byteWidth; i++) {
        rleValue |= Byte.toUnsignedInt(buffer.get(position++)) << (Byte.SIZE * i);
      }
    }
  }

  /** An unsigned LEB128 int, which takes at most 5 bytes; most run headers take one. */
  private int readUnsignedVarInt() {
    byte b = buffer.get(position++);
    // VARINT_MORE is a byte's sign bit
    return b >= 0 ? b : readMultiByteVarInt(b & VARINT_PAYLOAD);
  }

  /** The rest of a header longer than one byte, whose first byte held {@code value}; kept out of the common path. */
  private int readMultiByteVarInt(int value) {
    for (int shift = VARINT_BITS; shift < Integer.SIZE; shift += VARINT_BITS) {
      int b = buffer.get(position++);
      value |= (b & VARINT_PAYLOAD) << shift;
      if ((b & VARINT_MORE) == 0) {
        return value;
      }
    }
    throw new ParquetDecodingException("run header longer than 5 bytes");
  }

  /** The value count of the run overflows an int. Built out of line, so the header check stays small. */
  private static ParquetDecodingException runTooLongException(int groups) {
    return new ParquetDecodingException("bit-packed run of " + groups + " groups is too long");
  }

  /** Unpack {@code groups} groups with little-endian 8-byte loads; see the class Javadoc for the bound. */
  private void unpackGroupsByWord(int[] out, int offset, int groups) {
    if (bitWidth <= Short.SIZE) {
      unpackNarrowGroups(out, offset, groups);
    } else {
      unpackWideGroups(out, offset, groups);
    }
    position += groups * bitWidth;
  }

  /** Values of up to 16 bits: a load holds 4 of them, half a group. */
  private void unpackNarrowGroups(int[] out, int offset, int groups) {
    int width = bitWidth;
    int mask = (1 << width) - 1;
    int halfGroupBits = GROUP_SIZE / 2 * width;
    int halfGroupBytes = halfGroupBits >>> BYTE_SHIFT;
    int halfGroupShift = halfGroupBits & BIT_MASK;
    int p = position;
    for (int i = offset; i < offset + groups * GROUP_SIZE; i += GROUP_SIZE, p += width) {
      long low = buffer.getLong(p);
      long high = buffer.getLong(p + halfGroupBytes) >>> halfGroupShift;
      out[i] = (int) low & mask;
      out[i + 1] = (int) (low >>> width) & mask;
      out[i + 2] = (int) (low >>> 2 * width) & mask;
      out[i + 3] = (int) (low >>> 3 * width) & mask;
      out[i + 4] = (int) high & mask;
      out[i + 5] = (int) (high >>> width) & mask;
      out[i + 6] = (int) (high >>> 2 * width) & mask;
      out[i + 7] = (int) (high >>> 3 * width) & mask;
    }
  }

  /** Values of more than 16 bits: a load each. */
  private void unpackWideGroups(int[] out, int offset, int groups) {
    long mask = (1L << bitWidth) - 1;
    int n = groups * GROUP_SIZE;
    for (int i = 0, bit = 0; i < n; i++, bit += bitWidth) {
      long word = buffer.getLong(position + (bit >>> BYTE_SHIFT));
      out[offset + i] = (int) ((word >>> (bit & BIT_MASK)) & mask);
    }
  }

  /**
   * The writer may truncate the last bit-packed group of a page; the missing bytes decode as zeros.
   */
  private void unpackGroup(int[] out, int offset) {
    if (bitWidth == 0) {
      // A zero-width group packs into no bytes; the unpacker leaves the output untouched.
      Arrays.fill(out, offset, offset + GROUP_SIZE, 0);
      return;
    }
    if (position + bitWidth <= limit) {
      packer.unpack8Values(buffer, position, out, offset);
    } else {
      Arrays.fill(paddedGroupBytes, (byte) 0);
      for (int i = 0; position + i < limit; i++) {
        paddedGroupBytes[i] = buffer.get(position + i);
      }
      packer.unpack8Values(paddedGroupBytes, 0, out, offset);
    }
    position += bitWidth;
  }
}
