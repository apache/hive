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
import org.apache.hadoop.hive.ql.exec.vector.Decimal64ColumnVector;
import org.apache.hadoop.hive.ql.io.parquet.convert.ETypeConverter;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory;
import org.apache.hadoop.hive.serde2.typeinfo.BaseCharTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hadoop.hive.serde2.typeinfo.TypeInfo;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

/**
 * Picks the updater that reads the PLAIN pages of a column in bulk, from the Parquet type, the Hive type and the class
 * of the vector.
 *
 * <p>A pairing has an updater if its values are read as they are, after a range check, or through a conversion that
 * can't fail. The PLAIN pages of the others are read by {@link PerValueReader} (IYM is INTERVAL_YEAR_MONTH):
 *
 * <pre>{@code
 *   Parquet column                         Hive type                       PLAIN pages
 *   INT32, signed, not a decimal           INT, BIGINT, IYM, DATE          bulk: LongUpdater; DATE: DateUpdater
 *   INT64, signed, not a decimal           BIGINT, IYM                     bulk: LongUpdater
 *   BOOLEAN                                BOOLEAN                         bulk: LongUpdater
 *   FLOAT                                  FLOAT, DOUBLE                   bulk: DoubleUpdater (DOUBLE: widened)
 *   DOUBLE                                 DOUBLE                          bulk: DoubleUpdater
 *   BINARY, not a decimal                  STRING, CHAR, VARCHAR, BINARY   bulk: BinaryUpdater (UTF8 truncates)
 *   INT32, signed, not a decimal           TINYINT, SMALLINT               bulk: RangeCheckedUpdater
 *   INT64, signed, not a decimal           TINYINT, SMALLINT, INT          bulk: RangeCheckedUpdater
 *   INT32 or INT64 decimal, or FIXED_LEN_  decimal64 vector                bulk: RangeCheckedUpdater
 *     BYTE_ARRAY of <= 18 digits; at the
 *     Hive scale
 *
 *   unsigned INT32 / INT64                 any                             per value: unsigned range check
 *   DOUBLE                                 FLOAT, integer types            per value: range check
 *   other decimals                         DECIMAL                         per value: HiveDecimal, rescale
 *   INT96, INT64 timestamps                TIMESTAMP                       per value: time zone and calendar
 *   any other pairing                      -                               per value: conversion
 * }</pre>
 */
final class ParquetVectorUpdaterFactory {

  private ParquetVectorUpdaterFactory() {
  }

  /** The updater of the pairing, or null if its PLAIN pages are read per value. */
  static ParquetVectorUpdater create(PrimitiveType type, TypeInfo hiveType, boolean skipProlepticConversion,
      ColumnVector column) {
    if (column instanceof Decimal64ColumnVector) {
      DecimalTypeInfo decimal = (DecimalTypeInfo) hiveType;
      long absMax = HiveDecimalWritable.getDecimal64AbsMax(decimal.getPrecision());
      return isDecimal64(type, decimal) ? new ParquetVectorUpdaters.RangeCheckedUpdater(type, -absMax, absMax) : null;
    }
    PrimitiveCategory category = ((PrimitiveTypeInfo) hiveType).getPrimitiveCategory();
    PrimitiveTypeName physical = type.getPrimitiveTypeName();
    return switch (category) {
      case BYTE -> isSignedInteger(type)
          ? new ParquetVectorUpdaters.RangeCheckedUpdater(type, Byte.MIN_VALUE, Byte.MAX_VALUE)
          : null;
      case SHORT -> isSignedInteger(type)
          ? new ParquetVectorUpdaters.RangeCheckedUpdater(type, Short.MIN_VALUE, Short.MAX_VALUE)
          : null;
      case INT -> isSignedInteger(type) ? intUpdater(type) : null;
      case LONG, INTERVAL_YEAR_MONTH -> isSignedInteger(type)
          ? new ParquetVectorUpdaters.LongUpdater(physical)
          : null;
      case DATE -> isSignedInteger(type) && physical == PrimitiveTypeName.INT32
          ? new ParquetVectorUpdaters.DateUpdater(skipProlepticConversion)
          : null;
      case BOOLEAN -> physical == PrimitiveTypeName.BOOLEAN
          ? new ParquetVectorUpdaters.LongUpdater(physical)
          : null;
      case FLOAT -> physical == PrimitiveTypeName.FLOAT
          ? new ParquetVectorUpdaters.DoubleUpdater(physical)
          : null;
      case DOUBLE -> physical == PrimitiveTypeName.FLOAT || physical == PrimitiveTypeName.DOUBLE
          ? new ParquetVectorUpdaters.DoubleUpdater(physical)
          : null;
      case STRING, CHAR, VARCHAR, BINARY -> physical == PrimitiveTypeName.BINARY && !isDecimal(type)
          ? new ParquetVectorUpdaters.BinaryUpdater(maxLength(type, hiveType))
          : null;
      default -> null;
    };
  }

  private static ParquetVectorUpdater intUpdater(PrimitiveType type) {
    return type.getPrimitiveTypeName() == PrimitiveTypeName.INT32
        ? new ParquetVectorUpdaters.LongUpdater(PrimitiveTypeName.INT32)
        : new ParquetVectorUpdaters.RangeCheckedUpdater(type, Integer.MIN_VALUE, Integer.MAX_VALUE);
  }

  private static boolean isDecimal(PrimitiveType type) {
    return type.getLogicalTypeAnnotation() instanceof DecimalLogicalTypeAnnotation;
  }

  /** Whether the column is an INT32 or INT64 of signed integers, rather than unsigned ones or unscaled decimals. */
  private static boolean isSignedInteger(PrimitiveType type) {
    return (type.getPrimitiveTypeName() == PrimitiveTypeName.INT32
        || type.getPrimitiveTypeName() == PrimitiveTypeName.INT64)
        && !isDecimal(type) && !ETypeConverter.isUnsignedInteger(type);
  }

  /** The length of a CHAR or VARCHAR read from a UTF8 column; -1 for any other, which is never truncated. */
  private static int maxLength(PrimitiveType type, TypeInfo hiveType) {
    return type.getLogicalTypeAnnotation() instanceof StringLogicalTypeAnnotation
        && hiveType instanceof BaseCharTypeInfo charType ? charType.getLength() : -1;
  }

  /**
   * A decimal stored at the Hive scale, as INT32, INT64 or a FIXED_LEN_BYTE_ARRAY of at most 18 digits, whose unscaled
   * value is the decimal64 value.
   */
  private static boolean isDecimal64(PrimitiveType type, DecimalTypeInfo hiveType) {
    if (!(type.getLogicalTypeAnnotation() instanceof DecimalLogicalTypeAnnotation decimal)
        || decimal.getScale() != hiveType.getScale()) {
      return false;
    }
    return switch (type.getPrimitiveTypeName()) {
      case INT32, INT64 -> true;
      case FIXED_LEN_BYTE_ARRAY -> HiveDecimalWritable.isPrecisionDecimal64(decimal.getPrecision());
      default -> false;
    };
  }
}
