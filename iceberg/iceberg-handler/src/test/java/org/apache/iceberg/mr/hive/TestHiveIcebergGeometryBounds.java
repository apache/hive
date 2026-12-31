/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iceberg.mr.hive;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.Stream;
import org.apache.hadoop.hive.serde2.geospatial.WkbValidator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.geospatial.GeospatialBound;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Hive validates GEOMETRY values on write, and Iceberg drops the file bounds of a column when it cannot bound one of
 * its values. Every value Hive accepts must therefore get bounds from Iceberg's Parquet writer, or pruning on the
 * column is silently lost. Empty geometries are accepted and legitimately have no bounds.
 */
class TestHiveIcebergGeometryBounds {
  private static final Schema SCHEMA = new Schema(
      required(1, "id", Types.LongType.get()),
      optional(2, "geom", Types.GeometryType.crs84()));

  private static final double[] SQUARE = {0, 0, 4, 0, 4, 4, 0, 4, 0, 0};
  private static final double[] HOLE = {1, 1, 2, 1, 2, 2, 1, 2, 1, 1};

  @TempDir
  private Path temp;

  private static Stream<Arguments> acceptedValues() {
    return Stream.of(
        bounded("point", Wkb.le().header(1).coords(1, 2), 1, 2, 1, 2),
        bounded("big endian point", Wkb.be().header(1).coords(1, 2), 1, 2, 1, 2),
        bounded("point z", Wkb.le().header(1001).coords(1, 2, 3), 1, 2, 1, 2),
        bounded("point m", Wkb.le().header(2001).coords(1, 2, 3), 1, 2, 1, 2),
        bounded("point zm", Wkb.le().header(3001).coords(1, 2, 3, 4), 1, 2, 1, 2),
        bounded("linestring", Wkb.le().header(2).count(2).coords(-3, 5, 7, -1), -3, -1, 7, 5),
        bounded("linestring z", Wkb.le().header(1002).count(2).coords(0, 0, 1, 3, 4, 2), 0, 0, 3, 4),
        bounded("polygon", Wkb.le().header(3).count(1).count(5).coords(SQUARE), 0, 0, 4, 4),
        bounded("polygon with hole", Wkb.le().header(3).count(2).count(5).coords(SQUARE).count(5).coords(HOLE),
            0, 0, 4, 4),
        bounded("multipoint with mixed byte order", Wkb.le().header(4).count(2)
            .append(Wkb.be().header(1).coords(-1, 5)).append(Wkb.le().header(1).coords(2, -3)), -1, -3, 2, 5),
        bounded("multilinestring", Wkb.le().header(5).count(2)
            .append(Wkb.le().header(2).count(2).coords(0, 0, 1, 1))
            .append(Wkb.le().header(2).count(2).coords(5, 6, 7, 8)), 0, 0, 7, 8),
        bounded("multipolygon", Wkb.le().header(6).count(1)
            .append(Wkb.le().header(3).count(1).count(5).coords(SQUARE)), 0, 0, 4, 4),
        bounded("geometrycollection", Wkb.le().header(7).count(2)
            .append(Wkb.le().header(1).coords(10, 20))
            .append(Wkb.le().header(2).count(2).coords(-10, -20, 0, 0)), -10, -20, 10, 20),
        bounded("nested geometrycollection", Wkb.le().header(7).count(1)
            .append(Wkb.le().header(7).count(1).append(Wkb.le().header(1).coords(3, 4))), 3, 4, 3, 4),
        unbounded("empty point", Wkb.le().header(1).coords(Double.NaN, Double.NaN)),
        unbounded("empty linestring", Wkb.le().header(2).count(0)),
        unbounded("empty polygon", Wkb.le().header(3).count(0)),
        unbounded("empty multipoint", Wkb.le().header(4).count(0)),
        unbounded("empty geometrycollection", Wkb.le().header(7).count(0)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("acceptedValues")
  void testAcceptedValueHasIcebergBounds(String name, byte[] wkb, double[] expectedBox) throws IOException {
    WkbValidator.validate(wkb);

    DataFile file = write(wkb);

    if (expectedBox == null) {
      assertThat(file.lowerBounds()).doesNotContainKey(2);
      assertThat(file.upperBounds()).doesNotContainKey(2);
    } else {
      assertThat(file.lowerBounds()).as("lower bound").containsKey(2);
      assertThat(file.upperBounds()).as("upper bound").containsKey(2);
      GeospatialBound lower = GeospatialBound.fromByteBuffer(file.lowerBounds().get(2));
      GeospatialBound upper = GeospatialBound.fromByteBuffer(file.upperBounds().get(2));
      assertThat(new double[] {lower.x(), lower.y(), upper.x(), upper.y()}).containsExactly(expectedBox);
    }
  }

  private DataFile write(byte[] wkb) throws IOException {
    Record geometryRecord = GenericRecord.create(SCHEMA);
    geometryRecord.set(0, 1L);
    geometryRecord.set(1, ByteBuffer.wrap(wkb));

    File file = temp.resolve("data.parquet").toFile();
    DataWriter<Record> writer = Parquet.writeData(Files.localOutput(file))
        .schema(SCHEMA)
        .createWriterFunc(GenericParquetWriter::create)
        .withSpec(PartitionSpec.unpartitioned())
        .overwrite()
        .build();
    try (DataWriter<Record> closeable = writer) {
      closeable.write(geometryRecord);
    }
    return writer.toDataFile();
  }

  private static Arguments bounded(String name, Wkb wkb, double minX, double minY, double maxX, double maxY) {
    return Arguments.of(name, wkb.bytes(), new double[] {minX, minY, maxX, maxY});
  }

  private static Arguments unbounded(String name, Wkb wkb) {
    return Arguments.of(name, wkb.bytes(), null);
  }

  private static final class Wkb {
    private final ByteBuffer buffer = ByteBuffer.allocate(1024);

    private Wkb(ByteOrder order) {
      buffer.order(order);
    }

    static Wkb le() {
      return new Wkb(ByteOrder.LITTLE_ENDIAN);
    }

    static Wkb be() {
      return new Wkb(ByteOrder.BIG_ENDIAN);
    }

    Wkb header(int type) {
      buffer.put((byte) (buffer.order() == ByteOrder.LITTLE_ENDIAN ? 1 : 0));
      buffer.putInt(type);
      return this;
    }

    Wkb count(int count) {
      buffer.putInt(count);
      return this;
    }

    Wkb coords(double... values) {
      for (double value : values) {
        buffer.putDouble(value);
      }
      return this;
    }

    Wkb append(Wkb member) {
      buffer.put(member.bytes());
      return this;
    }

    byte[] bytes() {
      return Arrays.copyOf(buffer.array(), buffer.position());
    }
  }
}
