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

#include "iresearch/database_connector/sql_statement.hpp"

#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/window_expression.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>

#include "catalog/tree.h"

namespace sdb::remote {
namespace {

class Localizer final {
 public:
  Localizer(const SqlDialect& dialect, const catalog::Object& server,
            bool of_table) noexcept
    : _dialect{dialect}, _server{server}, _of_table{of_table} {}

  template<typename Tree>
  std::string Text(const Tree& tree) const {
    const auto copy = tree.Copy();
    catalog::VisitTree(
      *copy, {
               .expression =
                 [&](duckdb::ParsedExpression& node) { Localize(node); },
               .relation =
                 [&](std::unique_ptr<duckdb::TableRef>& relation) {
                   if (relation->type ==
                       duckdb::TableReferenceType::BASE_TABLE) {
                     Localize(relation->Cast<duckdb::BaseTableRef>()
                                .GetQualifiedNameMutable());
                   }
                 },
               .query = [](duckdb::QueryNode&) {},
             });
    return copy->ToString();
  }

 private:
  void Localize(duckdb::QualifiedName& name) const {
    if (name.temporary ||
        (!name.place.empty() && name.place != _server.header.name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot use \"", name.ToString(), "\" on server \"",
                _server.header.name, "\""),
        ERR_DETAIL("A statement for a server can only use what is on it."));
    }
    name.place = {};
  }

  template<typename Function>
  void LocalizeCall(Function& function) const {
    auto& name = function.GetQualifiedNameMutable();
    Localize(name);
    auto& arguments = function.GetArgumentsMutable();
    if (name.name == "count_star" && arguments.empty()) {
      name.name = duckdb::Identifier{"count"};
      arguments.emplace_back(std::make_unique<duckdb::StarExpression>());
    }
  }

  void Localize(duckdb::ParsedExpression& node) const {
    switch (node.GetExpressionClass()) {
      case duckdb::ExpressionClass::FUNCTION:
        LocalizeCall(node.Cast<duckdb::FunctionExpression>());
        return;
      case duckdb::ExpressionClass::WINDOW:
        LocalizeCall(node.Cast<duckdb::WindowExpression>());
        return;
      case duckdb::ExpressionClass::COLUMN_REF:
        if (auto& names =
              node.Cast<duckdb::ColumnRefExpression>().ColumnNamesMutable();
            _of_table && names.size() > 1) {
          names.erase(names.begin(), names.end() - 1);
        }
        return;
      case duckdb::ExpressionClass::CONSTANT:
        if (auto& literal =
              node.Cast<duckdb::ConstantExpression>().GetLiteralMutable();
            literal.kind == duckdb::LiteralKind::STRING &&
            _dialect.EscapesBackslash()) {
          literal.text = absl::StrReplaceAll(literal.text, {{"\\", "\\\\"}});
        }
        return;
      default:
        return;
    }
  }

  const SqlDialect& _dialect;
  const catalog::Object& _server;
  const bool _of_table;
};

}  // namespace

std::string LocalText(const SqlDialect& dialect, const catalog::Object& server,
                      const duckdb::ParsedExpression& expression) {
  return Localizer{dialect, server, true}.Text(expression);
}

std::string LocalText(const SqlDialect& dialect, const catalog::Object& server,
                      const duckdb::QueryNode& query) {
  return Localizer{dialect, server, false}.Text(query);
}

std::string JoinNames(const SqlDialect& dialect,
                      std::span<const duckdb::Identifier> names) {
  return absl::StrJoin(names, ", ",
                       [&](std::string* out, const duckdb::Identifier& name) {
                         dialect.AppendName(*out, name);
                       });
}

}  // namespace sdb::remote
