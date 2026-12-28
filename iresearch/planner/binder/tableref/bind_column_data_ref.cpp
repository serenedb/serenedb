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

#include <absl/strings/str_cat.h>

#include "iresearch/parser/tableref/column_data_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_column_data_get.hpp"
#include "iresearch/planner/table_binding.hpp"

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
