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

package org.apache.hadoop.hive.ql.exec.vector.ptf;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector.Type;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.expressions.ConstantVectorExpression;
import org.apache.hadoop.hive.ql.exec.vector.expressions.IdentityExpression;
import org.apache.hadoop.hive.ql.exec.vector.expressions.VectorExpression;
import org.apache.hadoop.hive.ql.plan.ptf.WindowFrameDef;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.hive.serde2.typeinfo.DecimalTypeInfo;

/**
 * Base of the lead and lag evaluators. Both write their results into the output column while the
 * batches are forwarded, so they read the input and the default columns at their original
 * positions. The default value is a constant, a column, or computed by an expression that is
 * evaluated together with the input expression (e.g. a column converted from DECIMAL_64). A missing
 * default is NULL, and a default of another type is converted to the type of the first argument by
 * the Vectorizer (a constant once, any other default by a cast).
 */
public abstract class VectorPTFEvaluatorAbstractLeadLag extends VectorPTFEvaluatorBase {

  protected final int amt;
  protected final Type type;
  private int defaultValueColumn = -1;
  private ColumnVector defaultValueVector;
  private VectorExpression defaultValueVecExpr;

  public VectorPTFEvaluatorAbstractLeadLag(WindowFrameDef windowFrameDef,
      VectorExpression inputVecExpr, int outputColumnNum, Type type, int amt,
      VectorExpression defaultValueExpression) {
    super(windowFrameDef, inputVecExpr, outputColumnNum);
    this.type = type;
    this.amt = amt;
    initDefaultValue(defaultValueExpression);
  }

  private void initDefaultValue(VectorExpression defaultValueExpression) {
    if (defaultValueExpression == null || defaultValueExpression instanceof ConstantVectorExpression) {
      initConstantDefaultValue((ConstantVectorExpression) defaultValueExpression);
      return;
    }

    // A column, or an expression that is evaluated together with the input expression.
    if (!(defaultValueExpression instanceof IdentityExpression)) {
      defaultValueVecExpr = defaultValueExpression;
    }
    defaultValueColumn = defaultValueExpression.getOutputColumnNum();
  }

  private void initConstantDefaultValue(ConstantVectorExpression constant) {
    final boolean isNullValue = constant == null || constant.getIsNullValue();
    // A single repeating row holding the default value. A decimal has the precision and scale of
    // the constant, which is the type of the input.
    if (type == Type.DECIMAL && !isNullValue) {
      final DecimalTypeInfo decimalTypeInfo = (DecimalTypeInfo) constant.getOutputTypeInfo();
      defaultValueVector =
          createColumnVector(type, 1, decimalTypeInfo.getPrecision(), decimalTypeInfo.getScale());
    } else {
      defaultValueVector = createColumnVector(type, 1, HiveDecimal.SYSTEM_DEFAULT_PRECISION,
          HiveDecimal.SYSTEM_DEFAULT_SCALE);
    }
    defaultValueVector.isRepeating = true;
    if (isNullValue) {
      defaultValueVector.noNulls = false;
      defaultValueVector.isNull[0] = true;
      return;
    }
    defaultValueVector.isNull[0] = false;
    switch (type) {
      case LONG:
        ((LongColumnVector) defaultValueVector).vector[0] = constant.getLongValue();
        break;
      case DOUBLE:
        ((DoubleColumnVector) defaultValueVector).vector[0] = constant.getDoubleValue();
        break;
      case DECIMAL:
        // set() enforces the precision and scale, and nulls the row if the value does not fit
        ((DecimalColumnVector) defaultValueVector).set(0, constant.getDecimalValue());
        break;
      default:
        throw new RuntimeException(
            "Unexpected column vector type " + type + " for " + getClass().getSimpleName());
    }
  }

  @Override
  public List<VectorExpression> getInputVecExprs() {
    if (defaultValueVecExpr == null) {
      return super.getInputVecExprs();
    }
    final List<VectorExpression> vecExprs = new ArrayList<>(super.getInputVecExprs());
    vecExprs.add(defaultValueVecExpr);
    return vecExprs;
  }

  protected ColumnVector getDefaultValueVector(VectorizedRowBatch batch) {
    return defaultValueColumn >= 0 ? batch.cols[defaultValueColumn] : defaultValueVector;
  }

  /**
   * Copies rows [sourceStart, sourceStart + length) of source into rows [targetStart, targetStart +
   * length) of target (same column vector type). The isNull flag of every target row is set, so
   * target.noNulls is only ever cleared.
   */
  protected static void copyRows(ColumnVector source, int sourceStart, ColumnVector target,
      int targetStart, int length) {
    if (length <= 0) {
      return;
    }
    if (source.isRepeating) {
      fillRows(source, target, targetStart, targetStart + length);
    } else {
      copyNonRepeatingRows(source, sourceStart, target, targetStart, length);
    }
  }

  // Fills rows [targetStart, targetEnd) of target with the repeated value of source.
  private static void fillRows(ColumnVector source, ColumnVector target, int targetStart,
      int targetEnd) {
    if (!source.noNulls && source.isNull[0]) {
      Arrays.fill(target.isNull, targetStart, targetEnd, true);
      target.noNulls = false;
      return;
    }
    Arrays.fill(target.isNull, targetStart, targetEnd, false);
    switch (source.type) {
      case LONG:
        Arrays.fill(((LongColumnVector) target).vector, targetStart, targetEnd,
            ((LongColumnVector) source).vector[0]);
        break;
      case DOUBLE:
        Arrays.fill(((DoubleColumnVector) target).vector, targetStart, targetEnd,
            ((DoubleColumnVector) source).vector[0]);
        break;
      case DECIMAL:
        // set() enforces the precision and scale of the target, and may null the row
        final HiveDecimalWritable repeatingValue = ((DecimalColumnVector) source).vector[0];
        final DecimalColumnVector repeatingTarget = (DecimalColumnVector) target;
        for (int i = targetStart; i < targetEnd; i++) {
          repeatingTarget.set(i, repeatingValue);
        }
        break;
      default:
        throw unexpectedType(source.type);
    }
  }

  private static void copyNonRepeatingRows(ColumnVector source, int sourceStart,
      ColumnVector target, int targetStart, int length) {
    if (source.noNulls) {
      Arrays.fill(target.isNull, targetStart, targetStart + length, false);
    } else {
      System.arraycopy(source.isNull, sourceStart, target.isNull, targetStart, length);
      target.noNulls = false;
    }
    switch (source.type) {
      case LONG:
        System.arraycopy(((LongColumnVector) source).vector, sourceStart,
            ((LongColumnVector) target).vector, targetStart, length);
        break;
      case DOUBLE:
        System.arraycopy(((DoubleColumnVector) source).vector, sourceStart,
            ((DoubleColumnVector) target).vector, targetStart, length);
        break;
      case DECIMAL:
        final DecimalColumnVector decimalSource = (DecimalColumnVector) source;
        final DecimalColumnVector decimalTarget = (DecimalColumnVector) target;
        for (int i = 0; i < length; i++) {
          if (!decimalTarget.isNull[targetStart + i]) {
            decimalTarget.set(targetStart + i, decimalSource.vector[sourceStart + i]);
          }
        }
        break;
      default:
        throw unexpectedType(source.type);
    }
  }

  /**
   * Returns a vector like {@code like} with room for at least {@code minCapacity} rows that keeps
   * the rows of {@code storage}. It grows geometrically, but never beyond {@code maxCapacity},
   * which must not be less than {@code minCapacity}.
   */
  protected static ColumnVector ensureCapacity(ColumnVector storage, ColumnVector like,
      int minCapacity, int maxCapacity) {
    final int capacity = storage == null ? 0 : storage.isNull.length;
    if (capacity >= minCapacity) {
      return storage;
    }
    final int newCapacity = Math.clamp(
        Math.max(2L * capacity, VectorizedRowBatch.DEFAULT_SIZE), minCapacity, maxCapacity);
    if (storage == null) {
      if (like instanceof DecimalColumnVector decimalLike) {
        return createColumnVector(like.type, newCapacity, decimalLike.precision, decimalLike.scale);
      }
      return createColumnVector(like.type, newCapacity, 0, 0);
    }
    // Storage vectors are never repeating, and ensureSize only drops isNull when noNulls is true,
    // which is consistent as copyRows always writes isNull and only clears noNulls.
    storage.ensureSize(newCapacity, true);
    return storage;
  }

  private static ColumnVector createColumnVector(Type type, int size, int precision, int scale) {
    switch (type) {
      case LONG:
        return new LongColumnVector(size);
      case DOUBLE:
        return new DoubleColumnVector(size);
      case DECIMAL:
        return new DecimalColumnVector(size, precision, scale);
      default:
        throw unexpectedType(type);
    }
  }

  private static RuntimeException unexpectedType(Type type) {
    return new RuntimeException("Unexpected column vector type " + type + " for lead/lag");
  }

  @Override
  public boolean streamsResult() {
    return true;
  }

  @Override
  public Type getResultColumnVectorType() {
    return type;
  }
}
