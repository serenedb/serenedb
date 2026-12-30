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

#include "server/parser/tableref/expression_list.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

namespace duckdb {

std::string ExpressionListRef::ToString() const {
  return BaseToString(absl::StrCat("(", ValuesToString(), ")"), expected_names);
}

std::string ExpressionListRef::ValuesToString() const {
  D_ASSERT(!values.empty());
  const auto row_formatter =
    [](std::string* out,
       const std::vector<std::unique_ptr<ParsedExpression>>& row) {
      absl::StrAppend(out, "(", absl::StrJoin(row, ", ", ToStringFormatter()),
                      ")");
    };
  return absl::StrCat("VALUES ", absl::StrJoin(values, ", ", row_formatter));
}

void ExpressionListRef::VerifyShape(const Deserializer& deserializer) const {
  const auto columns = values.front().size();
  deserializer.RequirePart("values", columns != 0);
  const auto fits = [&](const auto& list) { return list.size() == columns; };
  if (!absl::c_all_of(values, fits) ||
      !(expected_types.empty() || fits(expected_types)) ||
      !(expected_names.empty() || fits(expected_names))) {
    deserializer.ThrowInvalid(
      "The rows, types and names of a VALUES list differ in length");
  }
}

bool ExpressionListRef::Equals(const TableRef& other_p) const {
  if (!TableRef::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<ExpressionListRef>(other_p);
  return expected_names == other.expected_names &&
         expected_types == other.expected_types &&
         absl::c_equal(values, other.values, ParsedExpression::ListEquals);
}

std::unique_ptr<TableRef> ExpressionListRef::Copy() {
  // value list
  auto result = std::make_unique<ExpressionListRef>();
  for (auto& val_list : values) {
    std::vector<std::unique_ptr<ParsedExpression>> new_val_list;
    new_val_list.reserve(val_list.size());
    for (auto& val : val_list) {
      new_val_list.push_back(val->Copy());
    }
    result->values.push_back(std::move(new_val_list));
  }
  result->expected_names = expected_names;
  result->expected_types = expected_types;
  CopyProperties(*result);
  return std::move(result);
}

}  // namespace duckdb
