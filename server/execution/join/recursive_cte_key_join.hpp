////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/execution/operator.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/join_type.hpp"

namespace duckdb {

class LogicalComparisonJoin;
class PhysicalRecursiveCTEStateScan;

struct RecursiveCTEKeyProbe {
  idx_t state_key_idx;
  ExpressionType comparison;
  std::unique_ptr<Expression> value;
};

struct RecursiveCTEKeyJoinSpec {
  JoinType join_type;
  bool state_on_left;
  std::vector<RecursiveCTEKeyProbe> keys;
  std::unique_ptr<Expression> condition;
  std::vector<idx_t> left_projection_map;
  std::vector<idx_t> right_projection_map;
};

//! Validated key and projection ordinals for a recursive state probe.
class RecursiveCTEKeyJoinLayout {
 public:
  RecursiveCTEKeyJoinLayout(PhysicalRecursiveCTEStateScan& state_scan,
                            const PhysicalOperator& probe,
                            RecursiveCTEKeyJoinSpec spec);

  PhysicalRecursiveCTEStateScan& StateScan() const { return state_scan; }
  JoinType GetJoinType() const { return join_type; }
  bool StateOnLeft() const { return state_on_left; }
  bool IsPartial() const;
  const std::vector<idx_t>& StateColumns() const { return state_columns; }
  const std::vector<idx_t>& StateKeyIndices() const {
    return state_key_indices;
  }
  const std::vector<ExpressionType>& KeyComparisons() const {
    return key_comparisons;
  }
  const std::vector<std::unique_ptr<Expression>>& ProbeKeys() const {
    return probe_keys;
  }
  const std::vector<LogicalType>& ProbeKeyTypes() const {
    return probe_key_types;
  }
  const std::vector<idx_t>& LeftProjectionMap() const {
    return left_projection_map;
  }
  const std::vector<idx_t>& RightProjectionMap() const {
    return right_projection_map;
  }
  optional_ptr<const Expression> Condition() const { return condition.get(); }
  const std::vector<idx_t>& ConditionColumns() const {
    return condition_columns;
  }
  const std::vector<LogicalType>& ConditionTypes() const {
    return condition_types;
  }

 private:
  PhysicalRecursiveCTEStateScan& state_scan;
  JoinType join_type;
  bool state_on_left;
  std::vector<idx_t> state_columns;
  std::vector<idx_t> state_key_indices;
  std::vector<ExpressionType> key_comparisons;
  std::vector<std::unique_ptr<Expression>> probe_keys;
  std::vector<LogicalType> probe_key_types;
  std::vector<idx_t> left_projection_map;
  std::vector<idx_t> right_projection_map;
  std::unique_ptr<Expression> condition;
  std::vector<idx_t> condition_columns;
  std::vector<LogicalType> condition_types;
};

//! Probes a frozen USING KEY recursive state using a complete or indexed
//! partial key.
class PhysicalRecursiveCTEKeyJoin : public CachingPhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::RECURSIVE_KEY_JOIN;

  PhysicalRecursiveCTEKeyJoin(PhysicalPlan& physical_plan,
                              LogicalComparisonJoin& op,
                              PhysicalOperator& probe,
                              PhysicalRecursiveCTEStateScan& state_scan,
                              RecursiveCTEKeyJoinSpec spec);

  PhysicalRecursiveCTEStateScan& StateScan() const {
    return layout.StateScan();
  }
  const RecursiveCTEKeyJoinLayout& Layout() const { return layout; }

  bool ParallelOperator() const override { return true; }
  OrderPreservationType OperatorOrder() const override {
    return OrderPreservationType::NO_ORDER;
  }

  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;
  std::string GetName() const override;
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 protected:
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& state) const override;

 private:
  RecursiveCTEKeyJoinLayout layout;
};

}  // namespace duckdb
