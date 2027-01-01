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

#include <optional>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/parser/tableref.hpp"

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
