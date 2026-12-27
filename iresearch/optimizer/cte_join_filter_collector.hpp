////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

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
    const irs::containers::NodeHashMap<TableIndex, TableIndex>& targets);

 private:
  explicit CTEJoinFilterCollector(
    const irs::containers::NodeHashMap<TableIndex, TableIndex>& targets);
  void VisitOperator(LogicalOperator& op);
  void PushFilter(LogicalOperator& op, const LogicalCTERef& source,
                  std::span<const ColumnBinding> source_keys,
                  std::vector<ColumnBinding> target_keys,
                  const std::vector<ExpressionType>& comparisons);
  void AddFilter(const LogicalCTERef& source, const LogicalCTERef& target,
                 std::span<const ColumnBinding> source_keys,
                 std::span<const ColumnBinding> target_keys,
                 const std::vector<ExpressionType>& comparisons);

 private:
  const irs::containers::NodeHashMap<TableIndex, TableIndex>& join_targets;
  std::vector<CTEJoinFilter> join_filters;
};

}  // namespace duckdb
