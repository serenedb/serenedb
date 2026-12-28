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

#include "server/parser/tableref/empty.hpp"

namespace duckdb {

std::string EmptyTableRef::ToString() const { return ""; }

bool EmptyTableRef::Equals(const TableRef& other) const {
  return TableRef::Equals(other);
}

std::unique_ptr<TableRef> EmptyTableRef::Copy() {
  auto copy = std::make_unique<EmptyTableRef>();
  CopyProperties(*copy);
  return std::move(copy);
}

}  // namespace duckdb
