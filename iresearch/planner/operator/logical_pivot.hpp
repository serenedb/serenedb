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

#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/tableref/bound_pivotref.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

class LogicalPivot : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_PIVOT;

 public:
  LogicalPivot(TableIndex pivot_idx, std::unique_ptr<LogicalOperator> plan,
               BoundPivotInfo info);

  TableIndex pivot_index;
  //! The bound pivot info
  BoundPivotInfo bound_pivot;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
  std::vector<TableIndex> GetTableIndex() const override;
  std::string GetName() const override;

 protected:
  void ResolveTypes() override;

 private:
  LogicalPivot();
};

}  // namespace duckdb
