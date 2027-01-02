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

#include "server/parser/expression/star.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"

namespace duckdb {
namespace {

std::string Sorted(const auto& list, const auto& text) {
  std::vector<std::string> entries;
  entries.reserve(list.size());
  for (const auto& entry : list) {
    entries.push_back(text(entry));
  }
  absl::c_sort(entries);
  return absl::StrJoin(entries, ", ");
}

}  // namespace

std::string StarExpression::ToString() const {
  StackDepth::Check();
  if (expr) {
    return columns ? absl::StrCat("COLUMNS(", expr->ToString(), ")")
                   : absl::StrCat("(", expr->ToString(), ").*");
  }
  const bool has_relation = !relation_name.empty();
  const bool has_exclude = !exclude_list.empty();
  const bool has_replace = !replace_list.empty();
  const bool has_rename = !rename_list.empty();
  const auto excludes =
    Sorted(exclude_list, [](const auto& entry) { return entry.ToString(); });
  const auto replaces = Sorted(replace_list, [](const auto& entry) {
    return absl::StrCat(entry.second->ToString(), " AS ",
                        SQLIdentifier::ToString(entry.first));
  });
  const auto renames = Sorted(rename_list, [](const auto& entry) {
    return absl::StrCat(entry.first.ToString(), " AS ",
                        SQLIdentifier::ToString(entry.second));
  });
  return absl::StrCat(
    columns ? "COLUMNS(" : "",
    has_relation ? SQLIdentifier::ToString(relation_name) : "",
    has_relation ? ".*" : "*", has_exclude ? " EXCLUDE (" : "", excludes,
    has_exclude ? ")" : "", has_replace ? " REPLACE (" : "", replaces,
    has_replace ? ")" : "", has_rename ? " RENAME (" : "", renames,
    has_rename ? ")" : "", columns ? ")" : "");
}

void StarExpression::SetNamesInLists(std::span<const SpelledColumn> listed) {
  for (const auto& [written, found] : listed) {
    const auto move = [&](auto& list, const auto& from, auto to,
                          std::string_view noun) {
      const auto entry = list.find(from);
      if (entry == list.end()) {
        return;
      }
      auto value = std::move(entry->second);
      list.erase(entry);
      if (!list.try_emplace(std::move(to), std::move(value)).second) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Duplicate entry \"", found.column, "\" in ", noun, " list"));
      }
    };
    if (exclude_list.erase(written) != 0) {
      exclude_list.insert(found);
    }
    move(replace_list, written.column, found.column, "REPLACE");
    move(rename_list, written, found, "RENAME");
  }
}

bool StarExpression::IsIn(const ParsedExpression& a) {
  return a.GetExpressionClass() == ExpressionClass::STAR ||
         absl::c_any_of(a.Children(), IsIn);
}

bool StarExpression::IsStar(const ParsedExpression& a) {
  if (a.GetExpressionClass() != ExpressionClass::STAR) {
    return false;
  }
  auto& star = downCast<StarExpression>(a);
  return star.columns == false;
}

bool StarExpression::IsRow(const ParsedExpression& a) {
  if (!IsStar(a)) {
    return false;
  }
  const auto& star = downCast<StarExpression>(a);
  return !star.relation_name.empty() && star.exclude_list.empty() &&
         star.replace_list.empty() && star.rename_list.empty();
}

bool StarExpression::IsColumns(const ParsedExpression& a) {
  if (a.GetExpressionClass() != ExpressionClass::STAR) {
    return false;
  }
  auto& star = downCast<StarExpression>(a);
  return star.columns == true;
}

bool StarExpression::IsColumnsUnpacked(const ParsedExpression& a) {
  if (a.GetExpressionType() != ExpressionType::OPERATOR_UNPACK) {
    return false;
  }
  return true;
}

}  // namespace duckdb
