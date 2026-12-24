////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parser/parsed_data/create_function_info.hpp"

#include <absl/functional/overload.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {
namespace {

using Type = sdb::catalog::FunctionDefinition::Type;

bool IsMacro(Type type) {
  return type == Type::ScalarMacro || type == Type::TableMacro;
}

std::string ParameterToString(const ParsedParameter& parameter) {
  using Mode = sdb::catalog::Parameter::Mode;
  std::vector<std::string> parts;
  if (parameter.mode != Mode::In) {
    parts.push_back(
      absl::AsciiStrToUpper(magic_enum::enum_name(parameter.mode)));
  }
  if (!parameter.name.empty()) {
    parts.push_back(SQLIdentifier::ToString(parameter.name));
  }
  if (parameter.type) {
    parts.push_back(parameter.type->ToString());
  }
  if (parameter.default_value) {
    parts.push_back(
      absl::StrCat("DEFAULT ", parameter.default_value->ToString()));
  }
  return absl::StrJoin(parts, " ");
}

}  // namespace

std::string FunctionAttributes::ToString() const {
  std::string sql;
  if (volatility) {
    absl::StrAppend(&sql, " ",
                    absl::AsciiStrToUpper(magic_enum::enum_name(*volatility)));
  }
  if (strict) {
    absl::StrAppend(&sql, *strict ? " STRICT" : " CALLED ON NULL INPUT");
  }
  if (security_definer) {
    absl::StrAppend(&sql, " SECURITY ",
                    *security_definer ? "DEFINER" : "INVOKER");
  }
  if (search_path) {
    absl::StrAppend(&sql, " SET search_path TO ",
                    SQLString::ToString(*search_path));
  } else if (current_search_path) {
    absl::StrAppend(&sql, " SET search_path FROM CURRENT");
  } else if (reset_search_path) {
    absl::StrAppend(&sql, " RESET search_path");
  }
  return sql;
}

std::string ParsedFunction::ToString(Type type) const {
  auto sql = absl::StrCat(
    "(",
    absl::StrJoin(parameters, ", ",
                  [](std::string* out, const ParsedParameter& parameter) {
                    out->append(ParameterToString(parameter));
                  }),
    ")");
  if (returns_table) {
    absl::StrAppend(
      &sql, " RETURNS TABLE (",
      absl::StrJoin(result, ", ",
                    [](std::string* out, const ParsedResultColumn& column) {
                      absl::StrAppend(out,
                                      SQLIdentifier::ToString(column.name), " ",
                                      column.type.ToString());
                    }),
      ")");
  } else if (!result.empty()) {
    absl::StrAppend(&sql, " RETURNS ", returns_set ? "SETOF " : "",
                    result.front().type.ToString());
  }
  if (!IsMacro(type)) {
    absl::StrAppend(&sql, " LANGUAGE sql");
  }
  absl::StrAppend(&sql, attributes.ToString());
  std::visit(
    absl::Overload{
      [&](std::string_view text) {
        absl::StrAppend(&sql, " AS ", SQLString::ToString(text));
      },
      [&](const std::shared_ptr<const ParsedExpression>& expression) {
        absl::StrAppend(&sql, IsMacro(type) ? " AS " : " RETURN ",
                        expression->ToString());
      },
      [&](const std::vector<std::shared_ptr<const QueryNode>>& queries) {
        if (IsMacro(type)) {
          absl::StrAppend(&sql, " AS TABLE ", queries.front()->ToString());
          return;
        }
        absl::StrAppend(&sql, " BEGIN ATOMIC ");
        for (const auto& query : queries) {
          absl::StrAppend(&sql, query->ToString(), "; ");
        }
        absl::StrAppend(&sql, "END");
      },
    },
    body);
  return sql;
}

std::string CreateFunctionInfo::ToString() const {
  return absl::StrCat(
    Head(IsMacro(type)             ? "MACRO"
         : type == Type::Procedure ? "PROCEDURE"
                                   : "FUNCTION"),
    " ",
    absl::StrJoin(overloads, ", ",
                  [&](std::string* out, const ParsedFunction& overload) {
                    out->append(overload.ToString(type));
                  }),
    ";");
}

}  // namespace duckdb
