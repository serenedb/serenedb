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

#include "server/parser/tableref/column_data.hpp"

#include <absl/strings/str_cat.h>

#include "server/planner/binder.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

BoundStatement Binder::Bind(ColumnDataRef& ref) {
  auto types = ref.collection->Types();
  ColumnNames names{.bound = std::move(ref.expected_names)};
  names.bound.reserve(types.size());
  for (idx_t i = names.bound.size(); i < types.size(); i++) {
    names.bound.emplace_back(absl::StrCat("column", i + 1));
  }
  const auto index = GenerateTableIndex();
  auto alias = AliasOrUnnamed(ref);
  auto columns =
    AliasColumnNames(alias, std::move(names), ref.column_name_alias);
  auto binding = std::make_unique<Binding>(BindingType::BASE, std::move(alias),
                                           types, std::move(columns), index);
  BoundStatement result{.types = types,
                        .names = binding->GetColumnDisplayNames()};
  bind_context.AddBinding(std::move(binding));
  result.plan = std::make_unique<LogicalColumnDataGet>(
    index, std::move(types), std::move(ref.collection));
  return result;
}

}  // namespace duckdb
