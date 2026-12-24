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
#include <utility>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/parsed_data/alter_role_info.hpp"

namespace duckdb {
namespace {

using Type = sdb::catalog::FunctionDefinition::Type;

bool IsMacro(Type type) {
  return type == Type::ScalarMacro || type == Type::TableMacro;
}

std::string MacroBody(const ParsedFunction& macro) {
  if (const auto* expression =
        std::get_if<std::shared_ptr<const ParsedExpression>>(&macro.body)) {
    return absl::StrCat("(", (*expression)->ToString(), ")");
  }
  const auto& queries =
    std::get<std::vector<std::shared_ptr<const QueryNode>>>(macro.body);
  return absl::StrCat("TABLE (", queries.front()->ToString(), ")");
}

}  // namespace

std::string FunctionAttributes::Flags() const {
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
  return sql;
}

std::string FunctionAttributes::SearchPath() const {
  if (!search_path && !current_search_path && !reset_search_path) {
    return {};
  }
  const SettingChange change{
    .name = "search_path",
    .value = search_path,
    .from_current = current_search_path,
  };
  return absl::StrCat(" ", change.ToString());
}

std::string FunctionAttributes::ToString() const {
  return absl::StrCat(Flags(), SearchPath());
}

std::string ParsedFunction::Arguments(Type type,
                                      std::string_view before_default) const {
  using Mode = sdb::catalog::Parameter::Mode;
  return absl::StrJoin(
    parameters, ", ", [&](std::string* out, const ParsedParameter& parameter) {
      std::string_view space;
      const auto add = [&](std::string_view part) {
        absl::StrAppend(out, std::exchange(space, " "), part);
      };
      if (parameter.mode != Mode::In || type == Type::Procedure) {
        add(absl::AsciiStrToUpper(magic_enum::enum_name(parameter.mode)));
      }
      if (!parameter.name.empty()) {
        add(SQLIdentifier::ToString(parameter.name));
      }
      if (parameter.type) {
        add(parameter.type->ToString());
      }
      if (parameter.default_value && !before_default.empty()) {
        absl::StrAppend(out, before_default,
                        parameter.default_value->ToString());
      }
    });
}

std::string ParsedFunction::Returns() const {
  if (returns_table) {
    return absl::StrCat(
      "TABLE(",
      absl::StrJoin(result, ", ",
                    [](std::string* out, const ParsedResultColumn& column) {
                      absl::StrAppend(out, SQLIdentifier::ToString(column.name),
                                      " ", column.type.ToString());
                    }),
      ")");
  }
  return result.empty()
           ? std::string{}
           : absl::StrCat(
               returns_set ? "SETOF " : "",
               result.size() > 1 ? "record" : result.front().type.ToString());
}

std::string ParsedFunction::ToString(Type type) const {
  if (IsMacro(type)) {
    const auto returns = Returns();
    return absl::StrCat("(", Arguments(type, " := "), ")",
                        returns.empty() ? "" : " RETURNS ", returns,
                        attributes.ToString(), " AS ", MacroBody(*this));
  }
  auto sql = absl::StrCat("(", Arguments(type, " DEFAULT "), ")\n");
  const auto add_line = [&](std::string_view keyword, std::string_view line) {
    if (!line.empty()) {
      absl::StrAppend(&sql, keyword, line, "\n");
    }
  };
  add_line(" RETURNS ", Returns());
  add_line(" LANGUAGE ", "sql");
  add_line({}, attributes.Flags());
  add_line({}, attributes.SearchPath());
  std::visit(
    absl::Overload{
      [&](std::string_view text) {
        std::string tag = type == Type::Procedure ? "$procedure" : "$function";
        while (text.contains(tag)) {
          tag.push_back('x');
        }
        absl::StrAppend(&sql, "AS ", tag, "$", text, tag, "$");
      },
      [&](const std::shared_ptr<const ParsedExpression>& expression) {
        absl::StrAppend(&sql, "RETURN ", expression->ToString());
      },
      [&](const std::vector<std::shared_ptr<const QueryNode>>& queries) {
        absl::StrAppend(&sql, "BEGIN ATOMIC\n");
        for (const auto& query : queries) {
          absl::StrAppend(&sql, " ", query->ToString(), ";\n");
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
    IsMacro(type) ? " " : "",
    absl::StrJoin(overloads, ", ",
                  [&](std::string* out, const ParsedFunction& overload) {
                    out->append(overload.ToString(type));
                  }),
    ";");
}

}  // namespace duckdb
