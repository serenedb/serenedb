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

#include "server/planner/bound_query_node.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct DynamicFilterData;

//! LogicalTopN represents a comibination of ORDER BY and LIMIT clause, using
//! Min/Max Heap
class LogicalTopN : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_TOP_N;

 public:
  LogicalTopN(std::vector<BoundOrderByNode> orders, idx_t limit, idx_t offset)
    : LogicalOperator(LogicalOperatorType::LOGICAL_TOP_N),
      orders(std::move(orders)),
      limit(limit),
      offset(offset) {}

  std::vector<BoundOrderByNode> orders;
  //! The maximum amount of elements to emit
  idx_t limit;
  //! The offset from the start to begin emitting elements
  idx_t offset;
  //! SQL offset before row group pruning removed rows from the scan.
  optional_idx unpruned_offset;
  //! Dynamic table filter (if any)
  std::shared_ptr<DynamicFilterData> dynamic_filter;
  std::vector<ProjectionIndex> projection_map;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }

  bool HasProjectionMap() const override { return !projection_map.empty(); }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  idx_t EstimateCardinality(ClientContext& context) override;
  static bool KeepsFewRows(ClientContext& context, idx_t kept,
                           LogicalOperator& input);
  bool KeepsFewRows(ClientContext& context) const {
    return KeepsFewRows(context, limit + offset, *children[0]);
  }

 protected:
  void ResolveTypes() override {
    const auto child_types = children[0]->types;
    if (!HasProjectionMap()) {
      types = child_types;
    } else {
      types = MapTypes(child_types, projection_map);
    }
  }
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }
  void DeriveColumnBindings(std::vector<ColumnBinding>& bindings) override {
    if (HasProjectionMap()) {
      bindings = MapBindings(bindings, projection_map);
    }
  }
};

}  // namespace duckdb
