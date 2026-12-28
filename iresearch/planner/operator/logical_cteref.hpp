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

#include "iresearch/common/enums/cte_materialize.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! LogicalCTERef represents a reference to a recursive CTE
class LogicalCTERef : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_CTE_REF;

 public:
  LogicalCTERef(TableIndex table_index, TableIndex cte_index,
                std::vector<LogicalType> types,
                std::vector<Identifier> colnames, bool is_recurring = false)
    : LogicalOperator(LogicalOperatorType::LOGICAL_CTE_REF),
      is_recurring(is_recurring),
      table_index(table_index),
      cte_index(cte_index),
      correlated_columns(0) {
    D_ASSERT(!types.empty());
    chunk_types = std::move(types);
    bound_columns = std::move(colnames);
  }

  //! Does this operator read the recurring CTE table
  bool is_recurring = false;
  std::vector<Identifier> bound_columns;
  //! The table index in the current bind context
  TableIndex table_index;
  //! CTE index
  TableIndex cte_index;
  //! The types of the chunk
  std::vector<LogicalType> chunk_types;
  //! Number of correlated columns
  idx_t correlated_columns;
  bool is_searched = false;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  std::vector<ColumnBinding> GetColumnBindings() override {
    return GenerateColumnBindings(table_index, chunk_types.size());
  }
  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
  std::vector<TableIndex> GetTableIndex() const override;
  std::string GetName() const override;

 protected:
  void ResolveTypes() override {
    // types are resolved in the constructor
    this->types = chunk_types;
  }
};

}  // namespace duckdb
