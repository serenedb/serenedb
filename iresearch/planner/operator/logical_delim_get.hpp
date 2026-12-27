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

namespace duckdb {

//! LogicalDelimGet represents a duplicate eliminated scan belonging to a
//! DelimJoin
class LogicalDelimGet : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_DELIM_GET;

 public:
  LogicalDelimGet(TableIndex table_index, std::vector<LogicalType> types)
    : LogicalOperator(LogicalOperatorType::LOGICAL_DELIM_GET),
      table_index(table_index) {
    D_ASSERT(!types.empty());
    chunk_types = std::move(types);
  }

  //! The table index in the current bind context
  TableIndex table_index;
  //! The types of the chunk
  std::vector<LogicalType> chunk_types;

 public:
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
