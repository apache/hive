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

import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.expressions.StringExpr;
import org.apache.parquet.io.ParquetDecodingException;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.IntBuffer;

import static org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedRleValuesReader.BIT_MASK;
import static org.apache.hadoop.hive.ql.io.parquet.vector.VectorizedRleValuesReader.BYTE_SHIFT;

/**
 * Reads PLAIN values straight from the page buffer: little-endian fixed-width values, LSB-first bit-packed booleans
 * and length-prefixed binaries.
 */
final class VectorizedPlainValuesReader {

  private ByteBuffer buffer;
  private int position;
  /** The next boolean, in bits from {@link #position}. */
  private int bitOffset;

  void initFromPage(ByteBuffer page) {
    buffer = page.order(ByteOrder.LITTLE_ENDIAN);
    position = page.position();
    bitOffset = 0;
  }

  /** Through a view, whose byte order is fixed: {@code ByteBuffer.getInt} checks the order at every value. */
  void readIntegers(int n, long[] out, int offset) {
    int bytes = n * Integer.BYTES;
    IntBuffer integers = buffer.slice(position, bytes).order(ByteOrder.LITTLE_ENDIAN).asIntBuffer();
    for (int i = 0; i < n; i++) {
      out[offset + i] = integers.get(i);
    }
    position += bytes;
  }

  void readLongs(int n, long[] out, int offset) {
    int p = position;
    for (int i = offset; i < offset + n; i++, p += Long.BYTES) {
      out[i] = buffer.getLong(p);
    }
    position = p;
  }

  void readFloats(int n, double[] out, int offset) {
    int p = position;
    for (int i = offset; i < offset + n; i++, p += Float.BYTES) {
      out[i] = buffer.getFloat(p);
    }
    position = p;
  }

  void readDoubles(int n, double[] out, int offset) {
    int p = position;
    for (int i = offset; i < offset + n; i++, p += Double.BYTES) {
      out[i] = buffer.getDouble(p);
    }
    position = p;
  }

  void readBooleans(int n, long[] out, int offset) {
    int b = bitOffset;
    for (int i = offset; i < offset + n; i++, b++) {
      out[i] = (buffer.get(position + (b >>> BYTE_SHIFT)) >>> (b & BIT_MASK)) & 1;
    }
    bitOffset = b;
  }

  /** The next value, for a conversion that reads a value at a time; an INT96 is a long, then an int. */
  long readLong() {
    long value = buffer.getLong(position);
    position += Long.BYTES;
    return value;
  }

  int readInt() {
    int value = buffer.getInt(position);
    position += Integer.BYTES;
    return value;
  }

  /** Big-endian two's-complement values of {@code byteWidth} bytes, as their low 64 bits. */
  void readBigEndianLongs(int n, int byteWidth, long[] out, int offset) {
    int p = position;
    for (int i = offset; i < offset + n; i++, p += byteWidth) {
      long v = buffer.get(p) < 0 ? -1L : 0L;
      for (int k = 0; k < byteWidth; k++) {
        v = (v << Byte.SIZE) | Byte.toUnsignedInt(buffer.get(p + k));
      }
      out[i] = v;
    }
    position = p;
  }

  /**
   * Length-prefixed values copied into the vector's own buffer, truncated to {@code maxLength} characters when it is
   * positive: the page is a cache buffer the consumer releases after decode, so it is never referenced.
   */
  void readBinaries(int n, BytesColumnVector out, int offset, int maxLength) {
    int p = position;
    for (int i = offset; i < offset + n; i++) {
      int length = buffer.getInt(p);
      p += Integer.BYTES;
      if (length < 0 || length > buffer.limit() - p) {
        throw corruptLengthException(length, buffer.limit() - p);
      }
      out.ensureValPreallocated(length);
      byte[] target = out.getValPreallocatedBytes();
      int start = out.getValPreallocatedStart();
      buffer.get(p, target, start, length);
      p += length;
      out.setValPreallocated(i, maxLength > 0 ? StringExpr.truncate(target, start, length, maxLength) : length);
    }
    position = p;
  }

  /** Built out of line, so the length check stays small. */
  private static ParquetDecodingException corruptLengthException(int length, int bytesLeft) {
    return new ParquetDecodingException(
        "corrupt page: a binary value of " + length + " bytes, with " + bytesLeft + " bytes left in the page");
  }
}
