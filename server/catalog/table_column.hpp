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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

struct TableColumn {
  TableColumn() = default;
  TableColumn(Identifier name_p, LogicalType type_p)
    : name(std::move(name_p)), type(std::move(type_p)) {}

  Identifier name;
  LogicalType type;
};

using virtual_column_map_t =
  irs::containers::FlatHashMap<column_t, TableColumn>;

}  // namespace duckdb
