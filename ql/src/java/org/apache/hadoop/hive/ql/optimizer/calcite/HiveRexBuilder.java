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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hive.ql.optimizer.calcite;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

/**
 * Hive's {@link RexBuilder}.
 */
public class HiveRexBuilder extends RexBuilder {

  public HiveRexBuilder(RelDataTypeFactory typeFactory) {
    super(typeFactory);
  }

  /**
   * <p>Since CALCITE-7529, {@link RexBuilder#makeCast} eagerly folds a cast from a TIME/TIMESTAMP literal to a
   * character type, formatting the value with Calcite semantics: the fractional seconds are padded to the declared
   * precision of the literal, e.g. {@code CAST(TIMESTAMP(9) '2018-03-08 23:04:59' AS STRING)} becomes
   * {@code '2018-03-08 23:04:59.000000000'}. Hive's {@code CAST(timestamp AS STRING)} yields
   * {@code '2018-03-08 23:04:59'} instead. Since the folding happens inside {@link RexBuilder#makeCast}, it is also
   * applied by Calcite components (e.g. {@link org.apache.calcite.rex.RexSimplify} via
   * {@link org.apache.calcite.rel.rules.ReduceExpressionsRule}) before the
   * {@link org.apache.calcite.rex.RexExecutor} gets a chance to evaluate the expression.
   *
   * <p>This method keeps such casts as CAST calls, so that they are folded by {@link HiveRexExecutorImpl} using Hive
   * semantics (as it happened before Calcite 1.43).
   */
  @Override
  public RexNode makeCast(SqlParserPos pos, RelDataType type, RexNode exp, boolean matchNullability, boolean safe,
      RexLiteral format) {
    if (isTemporalLiteralToCharacterCast(type, exp, format)) {
      return makeAbstractCast(pos, type, exp, safe, format);
    }
    return super.makeCast(pos, type, exp, matchNullability, safe, format);
  }

  private static boolean isTemporalLiteralToCharacterCast(RelDataType type, RexNode exp, RexLiteral format) {
    if (!(exp instanceof RexLiteral) || !SqlTypeUtil.isCharacter(type)) {
      return false;
    }
    if (format != null && !format.isNull()) {
      return false;
    }
    SqlTypeName literalType = exp.getType().getSqlTypeName();
    return literalType == SqlTypeName.TIMESTAMP || literalType == SqlTypeName.TIME;
  }
}
