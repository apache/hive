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
package org.apache.hadoop.hive.ql.exec.vector.expressions;

import java.nio.ByteBuffer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorExpressionDescriptor;
import org.apache.hadoop.hive.ql.exec.vector.VectorExpressionDescriptor.Builder;
import org.apache.hadoop.hive.ql.exec.vector.expressions.MurmurHashExpression;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector.PrimitiveCategory;
import org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo;
import org.apache.hive.common.util.Murmur3;

/**
 * Vectorized expression for hash(Column[string], Column[int]).
 */
public class MurmurHashStringColIntCol extends MurmurHashExpression {
  private static final long serialVersionUID = 1L;

  private transient PrimitiveCategory category2;

  public MurmurHashStringColIntCol() {
    super();
  }

  public MurmurHashStringColIntCol(int colNumFirst, int colNumSecond, int outputColumnNum) {
    super(colNumFirst, colNumSecond, outputColumnNum);
  }

  @Override
  public void transientInit(Configuration conf) throws HiveException {
    super.transientInit(conf);
    category2 = ((PrimitiveTypeInfo) inputTypeInfos[1]).getPrimitiveCategory();
  }

  @Override
  protected void hash(ColumnVector inputColVector1, ColumnVector inputColVector2,
      LongColumnVector outputColVector, int i, ByteBuffer byteBuffer) {
    BytesColumnVector inV1 = (BytesColumnVector) inputColVector1;
    LongColumnVector inV2 = (LongColumnVector) inputColVector2;

    int idx1 = inputColVector1.isRepeating ? 0 : i;
    int idx2 = inputColVector2.isRepeating ? 0 : i;

    // hash of value from 1. column
    int hash = !inV1.noNulls && inV1.isNull[idx1] ? 0
      : Murmur3.hash32(inV1.vector[idx1], inV1.start[idx1], inV1.length[idx1], Murmur3.DEFAULT_SEED);

    // hash of value from 2. column
    int hash2 = 0;
    if (inV2.noNulls || !inV2.isNull[idx2]) {
      hash2 = hashIntFamily(inV2.vector[idx2], category2, byteBuffer);
    }

    outputColVector.vector[i] = 31 * hash + hash2;
  }

  @Override
  protected void setArguments(Builder builder) {
    builder.setArgumentTypes(VectorExpressionDescriptor.ArgumentType.STRING_FAMILY,
        VectorExpressionDescriptor.ArgumentType.INT_FAMILY);
  }
}
