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

#include "server/parser/tableref.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/keyword_helper.hpp"

namespace duckdb {

std::string TableRef::AliasToString(
  const std::vector<Identifier>& column_name_alias) const {
  const bool has_columns = !column_name_alias.empty();
  D_ASSERT(!has_columns || !alias.empty());
  return absl::StrCat(
    alias.empty() ? "" : " AS ",
    alias.empty() ? std::string() : SQLIdentifier::ToString(alias),
    has_columns ? "(" : "",
    absl::StrJoin(column_name_alias, ", ", SQLIdentifierFormatter()),
    has_columns ? ")" : "");
}

std::string TableRef::SampleToString() const {
  if (!sample) {
    return {};
  }
  const bool has_seed = sample->seed.IsValid();
  return absl::StrCat(
    " TABLESAMPLE ", magic_enum::enum_name(sample->method), "(",
    sample->sample_size.ToString(), " ",
    sample->is_percentage ? "PERCENT" : "ROWS", ")",
    has_seed ? "REPEATABLE (" : "",
    has_seed ? absl::StrCat(sample->seed.GetIndex()) : std::string_view(),
    has_seed ? ")" : "");
}

std::string TableRef::BaseToString(
  std::string result, const std::vector<Identifier>& column_name_alias) const {
  absl::StrAppend(&result, AliasToString(column_name_alias), SampleToString());
  return result;
}

bool TableRef::Equals(const TableRef& other) const {
  StackDepth::Check();
  return type == other.type && alias == other.alias &&
         column_name_alias == other.column_name_alias &&
         SampleOptions::Equals(sample.get(), other.sample.get());
}

void TableRef::CopyProperties(TableRef& target) const {
  SDB_ASSERT(type == target.type);
  target.node = node;
  target.alias = alias;
  target.column_name_alias = column_name_alias;
  target.query_location = query_location;
  target.sample = sample ? sample->Copy() : nullptr;
}

bool TableRef::Equals(const std::unique_ptr<TableRef>& left,
                      const std::unique_ptr<TableRef>& right) {
  if (left.get() == right.get()) {
    return true;
  }
  if (!left || !right) {
    return false;
  }
  return left->Equals(*right);
}

}  // namespace duckdb
