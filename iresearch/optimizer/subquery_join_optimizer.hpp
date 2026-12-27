////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

struct JoinCondition;
class ClientContext;
class LogicalAggregate;
class LogicalComparisonJoin;
class Optimizer;

class SubqueryJoinOptimizer : private LogicalOperatorVisitor {
 public:
  SubqueryJoinOptimizer(Optimizer& optimizer,
                        std::unique_ptr<LogicalOperator>& root);

  void Optimize();

  static bool BoundsDecideInequality(ClientContext& context,
                                     const LogicalType& type);
  static optional_ptr<LogicalOperator> RowSource(const LogicalOperator& op);
  static bool HoldsFewKeys(ClientContext& context, LogicalComparisonJoin& join,
                           idx_t side);
  static bool HasUniqueKeys(LogicalComparisonJoin& join);
  static bool RepeatsKeys(ClientContext& context, LogicalComparisonJoin& join);

 private:
  class JoinEstimates;
  class OuterRows;
  struct GroupedKeys {
    optional_ptr<LogicalAggregate> aggregate;
    std::vector<std::unique_ptr<Expression>> keys;
  };

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;
  void VisitChildren(LogicalOperator& op);
  bool ReadsAllRows(LogicalOperator& op);
  bool RestrictBelowOuterJoin(std::unique_ptr<LogicalOperator>& op);
  bool HasSmallerOuterSide(LogicalComparisonJoin& join,
                           JoinEstimates& estimates,
                           bool groups_inner_rows = false);
  bool SearchesOuterPairs(LogicalComparisonJoin& join,
                          const JoinCondition& inequality,
                          JoinEstimates& estimates);
  bool HasFewMatchingOuterRows(LogicalComparisonJoin& join,
                               JoinEstimates& estimates);
  bool IsNeverNull(LogicalComparisonJoin& join);
  optional_idx CountRepeatedKeys(LogicalComparisonJoin& join,
                                 const JoinCondition& inequality,
                                 JoinEstimates& estimates,
                                 bool only_known = false);
  void ReduceInnerSide(LogicalComparisonJoin& join, JoinCondition& inequality,
                       idx_t key_count);
  void GroupInnerSide(std::unique_ptr<LogicalOperator>& op, idx_t inequality,
                      idx_t key_count);
  std::vector<ExpressionType> ComparisonsOfKeys(LogicalComparisonJoin& join);
  static GroupedKeys FindGroupedKeys(LogicalComparisonJoin& join,
                                     bool only_null_safe_keys);
  void RestrictInnerSide(std::unique_ptr<LogicalOperator>& op, idx_t key_count,
                         bool only_null_safe_keys = false);
  void RestrictByNullSafeKeys(std::unique_ptr<LogicalOperator>& op);
  void RestrictGroupedSide(std::unique_ptr<LogicalOperator>& op);
  void SearchDistinctOuterKeys(std::unique_ptr<LogicalOperator>& op,
                               idx_t inequality);

  Optimizer& optimizer;
  std::unique_ptr<LogicalOperator>& root;
  irs::containers::FlatHashSet<TableIndex> null_is_false;
  bool in_recursive_step = false;
  bool streams_outer_rows = false;
};

}  // namespace duckdb
