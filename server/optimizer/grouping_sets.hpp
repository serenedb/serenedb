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

#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

class Optimizer;

//! The GroupingSetsOptimizer rewrites aggregates over multiple grouping sets
//! (ROLLUP/CUBE/GROUPING SETS) into explicit aggregate branches. Compatible
//! aggregates use a cascade that combines exported states; other aggregates use
//! one branch per grouping set over a shared materialized input.
class GroupingSetsOptimizer : public LogicalOperatorVisitor {
 public:
  enum class Expands : uint8_t {
    //! Every aggregate over several grouping sets
    ALL,
    //! Those with an aggregate that has to be lowered
    MANDATORY,
    //! Those with a DISTINCT aggregate too
    DISTINCT,
  };

  GroupingSetsOptimizer(Optimizer& optimizer_p, Expands expands_p)
    : optimizer(optimizer_p), expands(expands_p) {}

  void VisitOperator(std::unique_ptr<LogicalOperator>& op) override;
  bool ExpandsLater() const { return expands_later; }

 private:
  bool TryRewriteGroupingSets(std::unique_ptr<LogicalOperator>& op);
  bool MustExpand(const LogicalAggregate& aggr) const;
  bool TryExpandGroupingSets(std::unique_ptr<LogicalOperator>& op);
  void MapOutputs(const LogicalAggregate& aggr, TableIndex outputs);

 private:
  Optimizer& optimizer;
  Expands expands;
  bool expands_later = false;
  column_binding_map_t<ColumnBinding> replacement_map;
};

}  // namespace duckdb
