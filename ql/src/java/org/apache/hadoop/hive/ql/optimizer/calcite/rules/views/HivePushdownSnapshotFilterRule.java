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

package org.apache.hadoop.hive.ql.optimizer.calcite.rules.views;

import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexTableInputRef;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.hadoop.hive.ql.metadata.VirtualColumn;
import org.apache.hadoop.hive.ql.optimizer.calcite.RelOptHiveTable;
import org.apache.hadoop.hive.ql.optimizer.calcite.reloperators.HiveFilter;
import org.apache.hadoop.hive.ql.optimizer.calcite.rules.HiveRuleConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Calcite rule to push down predicates contains {@link VirtualColumn#SNAPSHOT_ID} reference to TableScan.
 * <p>
 * This rule traverse the logical expression in {@link HiveFilter} operators and search for
 * predicates like
 * <p>
 * <code>
 *   snapshotId &lt;= 12345677899
 * </code>
 * <p>
 * The literal is set in the {@link RelOptHiveTable#getHiveTableMD()} object wrapped by
 * {@link org.apache.hadoop.hive.ql.optimizer.calcite.reloperators.HiveTableScan}
 * and the original predicate in the {@link HiveFilter} is replaced with literal true.
 *
 * @see HiveAugmentSnapshotMaterializationRule
 */
public class HivePushdownSnapshotFilterRule extends RelRule<HivePushdownSnapshotFilterRule.Config> {

  public static final RelOptRule INSTANCE =
      new Config().withOperandSupplier(operandBuilder -> operandBuilder.operand(HiveFilter.class).anyInputs())
          .withDescription("HivePushdownSnapshotFilterRule")
          .toRule();

  public static class Config extends HiveRuleConfig {
    @Override
    public HivePushdownSnapshotFilterRule toRule() {
      return new HivePushdownSnapshotFilterRule(this);
    }
  }

  private HivePushdownSnapshotFilterRule(Config config) {
    super(config);
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    HiveFilter filter = call.rel(0);
    RexNode newCondition = filter.getCondition().accept(new SnapshotIdShuttle(call.builder().getRexBuilder(), call.getMetadataQuery(), filter));
    call.transformTo(call.builder().push(filter.getInput()).filter(newCondition).build());
  }

  static class SnapshotIdShuttle extends RexShuttle {

    private final RexBuilder rexBuilder;
    private final RelMetadataQuery metadataQuery;
    private final RelNode startNode;

    public SnapshotIdShuttle(RexBuilder rexBuilder, RelMetadataQuery metadataQuery, RelNode startNode) {
      this.rexBuilder = rexBuilder;
      this.metadataQuery = metadataQuery;
      this.startNode = startNode;
    }

    @Override
    public RexNode visitCall(RexCall call) {
      // Calcite 1.43 changed the compensation predicate produced by the MV union rewrite from
      //   >($snapshotId, N)                                  (single source table)
      //   OR(>($t1.snapshotId, N1), >($t2.snapshotId, N2))   (multiple source tables)
      // to the null-aware forms
      //   IS_NOT_TRUE(<=($snapshotId, N))
      //   IS_NOT_TRUE(AND(<=($t1.snapshotId, N1), <=($t2.snapshotId, N2)))
      // Without special handling, the inner comparison would be replaced by TRUE below, turning the
      // whole predicate into IS_NOT_TRUE(TRUE), i.e. FALSE, which prunes the delta branch of the rewrite.
      if (call.isA(SqlKind.IS_NOT_TRUE) || call.isA(SqlKind.NOT)) {
        RexNode operand = call.operands.get(0);
        if (operand.isA(SqlKind.AND)) {
          // DeMorgan: IS_NOT_TRUE(AND(a, b, ...)) == OR(IS_NOT_TRUE(a), IS_NOT_TRUE(b), ...),
          // and NOT(AND(a, b, ...)) == OR(NOT(a), NOT(b), ...); both are null-safe in three-valued logic.
          // The rewrite is only applied if at least one snapshot id predicate is pushed down.
          List<RexNode> newOperands = new ArrayList<>();
          boolean pushedDown = false;
          for (RexNode andOperand : ((RexCall) operand).operands) {
            RexNode negatedOperand = rexBuilder.makeCall(call.getOperator(), andOperand);
            RexNode newOperand = negatedOperand.accept(this);
            pushedDown |= newOperand != negatedOperand;
            newOperands.add(newOperand);
          }
          if (pushedDown) {
            return RexUtil.composeDisjunction(rexBuilder, newOperands);
          }
          return super.visitCall(call);
        }
        if (isSnapshotIdComparison(operand)) {
          // The negated comparison selects the records added after the snapshot: push it down to the TableScan
          return rexBuilder.makeLiteral(true);
        }
        return super.visitCall(call);
      }

      if (call.operands.size() == 2 &&
              (setSnapShotId(call.operands.get(0), call.operands.get(1)) ||
                      setSnapShotId(call.operands.get(1), call.operands.get(0)))) {
        return rexBuilder.makeLiteral(true);
      }

      return super.visitCall(call);
    }

    /**
     * Checks whether the expression is a comparison between the snapshot id column and a literal
     * (in any operand order). If it is, the snapshot id is set as the version interval start of the table.
     */
    private boolean isSnapshotIdComparison(RexNode node) {
      if (!(node instanceof RexCall) || !node.isA(SqlKind.COMPARISON)) {
        return false;
      }
      RexCall call = (RexCall) node;
      return call.operands.size() == 2 &&
          (setSnapShotId(call.operands.get(0), call.operands.get(1)) ||
              setSnapShotId(call.operands.get(1), call.operands.get(0)));
    }

    private boolean setSnapShotId(RexNode op1, RexNode op2) {
      if (!op1.isA(SqlKind.LITERAL)) {
        return false;
      }

      RexLiteral literal = (RexLiteral) op1;
      if (literal.getTypeName() != SqlTypeName.DECIMAL) {
        return false;
      }

      Long snapshotId = literal.getValueAs(Long.class);
      if (snapshotId != null && snapshotId == -1L) {
        // HiveAugmentSnapshotMaterializationRule uses snapshotId -1 (instead of null) to avoid generating
        // an incorrect predicate ($snapshotIdInputRef <= NULL), so replace it back here
        snapshotId = null;
      }

      RelOptTable relOptTable = getRelOptTableOf(op2);
      if (relOptTable == null) {
        return false;
      }

      RelOptHiveTable hiveTable = (RelOptHiveTable) relOptTable;
      hiveTable.getHiveTableMD().setVersionIntervalFrom(Objects.toString(snapshotId, null));
      return true;
    }

    private RelOptTable getRelOptTableOf(RexNode rexNode) {
      if (!(rexNode instanceof RexInputRef)) {
        return null;
      }

      RexInputRef rexInputRef = (RexInputRef) rexNode;
      Set<RexNode> rexNodeSet = metadataQuery.getExpressionLineage(startNode, rexInputRef);
      if (rexNodeSet == null || rexNodeSet.size() != 1) {
        return null;
      }

      RexNode resultRexNode = rexNodeSet.iterator().next();
      if (!(resultRexNode instanceof RexTableInputRef)) {
        return null;
      }
      RexTableInputRef tableInputRef = (RexTableInputRef) resultRexNode;

      RelOptTable relOptTable = tableInputRef.getTableRef().getTable();
      RelDataTypeField snapshotIdField = relOptTable.getRowType().getField(
              VirtualColumn.SNAPSHOT_ID.getName(), false, false);
      if (snapshotIdField == null) {
        return null;
      }

      return snapshotIdField.getIndex() == tableInputRef.getIndex() ? relOptTable : null;
    }
  }
}
