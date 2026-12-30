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

#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/planner/column_binding.hpp"

namespace duckdb {

class LogicalOperator;
class LogicalCTERef;

struct CTEJoinFilter {
  TableIndex source;
  TableIndex target;
  TableIndex target_scan;
  std::vector<ProjectionIndex> source_columns;
  std::vector<ProjectionIndex> target_columns;
  std::vector<ExpressionType> comparisons;
};

class CTEJoinFilterCollector {
 public:
  static std::vector<CTEJoinFilter> Collect(
    LogicalOperator& op,
    const irs::containers::FlatHashMap<TableIndex, TableIndex>& targets);

 private:
  explicit CTEJoinFilterCollector(
    const irs::containers::FlatHashMap<TableIndex, TableIndex>& targets)
    : join_targets(targets) {}
  void VisitOperator(LogicalOperator& op);
  void PushFilter(LogicalOperator& op, const LogicalCTERef& source,
                  const std::vector<ColumnBinding>& source_keys,
                  std::vector<ColumnBinding> target_keys,
                  const std::vector<ExpressionType>& comparisons);
  void AddFilter(const LogicalCTERef& source, const LogicalCTERef& target,
                 const std::vector<ColumnBinding>& source_keys,
                 const std::vector<ColumnBinding>& target_keys,
                 const std::vector<ExpressionType>& comparisons);

 private:
  const irs::containers::FlatHashMap<TableIndex, TableIndex>& join_targets;
  std::vector<CTEJoinFilter> join_filters;
};

}  // namespace duckdb
