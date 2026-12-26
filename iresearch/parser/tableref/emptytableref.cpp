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

#include "iresearch/parser/tableref/emptytableref.hpp"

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
