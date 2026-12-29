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

#include <absl/functional/function_ref.h>

#include <memory>
#include <span>
#include <vector>

#include "server/formats/multi_file/data.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {

using IcebergColumnPath = std::vector<idx_t>;

struct IcebergEqualityDeleteColumns {
  static void ForEachFieldId(
    std::span<const MultiFileColumnDefinition> columns,
    absl::FunctionRef<void(int32_t, const IcebergColumnPath&)> visit);
  //! The definitions from the column of the table down to the field, empty if a
  //! list or a map holds it
  static std::vector<std::reference_wrapper<const IcebergColumnDefinition>>
  PathOf(const IcebergTableSchema& schema, int32_t field_id);
  static void Add(
    std::vector<MultiFileColumnDefinition>& columns,
    std::span<const std::reference_wrapper<const IcebergColumnDefinition>>
      path);
  static void Finish(MultiFileColumnDefinition& column);
  static std::unique_ptr<Expression> Extract(
    ClientContext& context, std::span<const MultiFileColumnDefinition> columns,
    std::span<const idx_t> path);
};

}  // namespace duckdb
