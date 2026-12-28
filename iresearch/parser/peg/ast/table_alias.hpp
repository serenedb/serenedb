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

#include <optional>

#include "iresearch/common/common.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

struct TableAlias {
  Identifier name;
  std::vector<Identifier> column_name_alias;
};

inline void SetTableAlias(TableRef& ref, std::optional<TableAlias> alias) {
  if (alias) {
    ref.alias = std::move(alias->name);
    ref.column_name_alias = std::move(alias->column_name_alias);
  }
}

}  // namespace duckdb
