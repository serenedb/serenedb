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

#include "server/parser/tableref/pivot.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/limits.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/keyword_helper.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// PivotColumn
//===--------------------------------------------------------------------===//
std::string PivotColumn::ToString() const {
  std::string result;
  if (!unpivot_names.empty()) {
    D_ASSERT(pivot_expressions.empty());
    // unpivot
    if (unpivot_names.size() == 1) {
      result = SQLIdentifier::ToString(unpivot_names[0]);
    } else {
      result = absl::StrCat(
        "(", absl::StrJoin(unpivot_names, ", ", SQLIdentifierFormatter()), ")");
    }
  } else if (!pivot_expressions.empty()) {
    // pivot
    result = absl::StrCat(
      "(", absl::StrJoin(pivot_expressions, ", ", ToStringFormatter()), ")");
  }
  if (!pivot_enum.empty()) {
    absl::StrAppend(&result, " IN ", SQLIdentifier::ToString(pivot_enum));
    return result;
  }
  if (subquery) {
    absl::StrAppend(&result, " IN (", subquery->ToString(), ")");
    return result;
  }
  const auto value_formatter = [](std::string* out, const Value& value) {
    out->append(value.ToSQLString());
  };
  const auto entry_formatter = [&](std::string* out,
                                   const PivotColumnEntry& entry) {
    if (entry.expr) {
      D_ASSERT(entry.values.empty());
      out->append(entry.expr->ToString());
    } else if (entry.values.size() == 1) {
      out->append(entry.values[0].ToSQLString());
    } else {
      absl::StrAppend(out, "(",
                      absl::StrJoin(entry.values, ", ", value_formatter), ")");
    }
    if (!entry.alias.empty()) {
      absl::StrAppend(out, " AS ", SQLIdentifier::ToString(entry.alias));
    }
  };
  absl::StrAppend(&result, " IN (",
                  absl::StrJoin(entries, ", ", entry_formatter), ")");
  return result;
}

bool PivotColumnEntry::Equals(const PivotColumnEntry& other) const {
  if (alias != other.alias || !ParsedExpression::Equals(expr, other.expr)) {
    return false;
  }
  return absl::c_equal(
    values, other.values, [](const Value& left, const Value& right) {
      return left.type() == right.type() && Value::NotDistinctFrom(left, right);
    });
}

bool PivotColumn::Equals(const PivotColumn& other) const {
  if (!ParsedExpression::ListEquals(pivot_expressions,
                                    other.pivot_expressions)) {
    return false;
  }
  if (other.unpivot_names != unpivot_names) {
    return false;
  }
  if (other.pivot_enum != pivot_enum) {
    return false;
  }
  if (other.entries.size() != entries.size()) {
    return false;
  }
  for (idx_t i = 0; i < entries.size(); i++) {
    if (!entries[i].Equals(other.entries[i])) {
      return false;
    }
  }
  return subquery ? subquery->Equals(other.subquery.get()) : !other.subquery;
}

PivotColumn PivotColumn::Copy() const {
  PivotColumn result;
  for (auto& expr : pivot_expressions) {
    result.pivot_expressions.push_back(expr->Copy());
  }
  result.unpivot_names = unpivot_names;
  for (auto& entry : entries) {
    result.entries.push_back(entry.Copy());
  }
  result.pivot_enum = pivot_enum;
  result.subquery = subquery ? subquery->Copy() : nullptr;
  return result;
}

//===--------------------------------------------------------------------===//
// PivotColumnEntry
//===--------------------------------------------------------------------===//
PivotColumnEntry PivotColumnEntry::Copy() const {
  PivotColumnEntry result;
  result.values = values;
  result.expr = expr ? expr->Copy() : nullptr;
  result.alias = alias;
  return result;
}

//===--------------------------------------------------------------------===//
// PivotRef
//===--------------------------------------------------------------------===//
void PivotRef::VerifyPivots(const Deserializer& deserializer) const {
  const bool unpivots = aggregates.empty();
  const auto is_written = [&](const Value& value) {
    return !deserializer.IsText() ||
           (value.type() == LogicalType::VARCHAR && !value.IsNull());
  };
  const auto fits = [&](const PivotColumn& column) {
    return column.pivot_expressions.empty() == unpivots &&
           column.unpivot_names.size() == unpivots &&
           absl::c_all_of(column.entries, [&](const PivotColumnEntry& entry) {
             return entry.expr ? entry.values.empty()
                               : !unpivots && !entry.values.empty() &&
                                   absl::c_all_of(entry.values, is_written);
           });
  };
  if (!absl::c_all_of(pivots, fits) ||
      (unpivots && (pivots.size() != 1 || !groups.empty()))) {
    deserializer.ThrowInvalid(absl::StrCat(
      unpivots ? "UNPIVOT" : "PIVOT", " can't have these columns to pivot"));
  }
}

std::string PivotRef::ToString() const {
  auto result = source->ToString();
  if (!aggregates.empty()) {
    // pivot
    absl::StrAppend(&result, " PIVOT (",
                    QueryNode::SelectListToString(aggregates));
  } else if (unpivot_names.size() == 1) {
    // unpivot
    absl::StrAppend(&result, " UNPIVOT ", include_nulls ? "INCLUDE NULLS " : "",
                    "(", SQLIdentifier::ToString(unpivot_names[0]));
  } else {
    absl::StrAppend(
      &result, " UNPIVOT ", include_nulls ? "INCLUDE NULLS " : "", "((",
      absl::StrJoin(unpivot_names, ", ", SQLIdentifierFormatter()), ")");
  }
  const bool has_column_aliases = !alias.empty() && !column_name_alias.empty();
  absl::StrAppend(
    &result, " FOR", pivots.empty() ? "" : " ",
    absl::StrJoin(pivots, " ", ToStringFormatter()),
    groups.empty() ? "" : " GROUP BY ",
    absl::StrJoin(groups, ", ", SQLIdentifierFormatter()), ")",
    alias.empty() ? "" : " AS ",
    alias.empty() ? std::string() : SQLIdentifier::ToString(alias),
    has_column_aliases ? "(" : "",
    has_column_aliases
      ? absl::StrJoin(column_name_alias, ", ", SQLIdentifierFormatter())
      : std::string(),
    has_column_aliases ? ")" : "");
  return result;
}

bool PivotRef::Equals(const TableRef& other_p) const {
  if (!TableRef::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<PivotRef>(other_p);
  if (!source->Equals(*other.source)) {
    return false;
  }
  if (!ParsedExpression::NamedListEquals(aggregates, other.aggregates)) {
    return false;
  }
  if (pivots.size() != other.pivots.size()) {
    return false;
  }
  for (idx_t i = 0; i < pivots.size(); i++) {
    if (!pivots[i].Equals(other.pivots[i])) {
      return false;
    }
  }
  if (unpivot_names != other.unpivot_names) {
    return false;
  }
  if (groups != other.groups) {
    return false;
  }
  if (include_nulls != other.include_nulls) {
    return false;
  }
  return true;
}

std::unique_ptr<TableRef> PivotRef::Copy() {
  auto copy = std::make_unique<PivotRef>();
  copy->source = source->Copy();
  for (auto& aggr : aggregates) {
    copy->aggregates.push_back(aggr->Copy());
  }
  copy->unpivot_names = unpivot_names;
  for (auto& entry : pivots) {
    copy->pivots.push_back(entry.Copy());
  }
  copy->groups = groups;
  copy->include_nulls = include_nulls;
  CopyProperties(*copy);
  return std::move(copy);
}

}  // namespace duckdb
