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

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_cte.hpp"

namespace duckdb {

class LogicalCTERef;

//! Retaining outer rows preserves every domain partition needed for their
//! results. The domain scan has no consumers independent of the outer-row scan.
struct CTEFilterDependency {
  CTEFilterDependency(TableIndex row_scan, TableIndex domain_scan)
    : row_scan(row_scan), domain_scan(domain_scan) {}

  bool MatchesConsumers(
    const std::vector<std::reference_wrapper<LogicalCTERef>>& references) const;

  TableIndex row_scan;
  TableIndex domain_scan;
};

class LogicalMaterializedCTE : public LogicalCTE {
  explicit LogicalMaterializedCTE()
    : LogicalCTE(LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {}

 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_MATERIALIZED_CTE;

 public:
  LogicalMaterializedCTE(Identifier ctename_p, TableIndex table_index,
                         idx_t column_count,
                         std::unique_ptr<LogicalOperator> cte,
                         std::unique_ptr<LogicalOperator> child,
                         CTEMaterialize materialize)
    : LogicalCTE(std::move(ctename_p), table_index, column_count,
                 std::move(cte), std::move(child),
                 LogicalOperatorType::LOGICAL_MATERIALIZED_CTE),
      materialize(materialize) {}

  CTEMaterialize materialize = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
  //! Valid only for the original generated consumers, until CTE filter
  //! pushdown. Deliberately not serialized.
  std::unique_ptr<CTEFilterDependency> filter_dependency;
  bool holds_outer_rows = false;
  bool selected_by_subquery = false;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  std::vector<TableIndex> GetTableIndex() const override;

 protected:
  void ResolveTypes() override { types = children[1]->types; }
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[1].get();
  }
};

}  // namespace duckdb
