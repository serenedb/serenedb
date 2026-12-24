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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/file_ref.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/static_strings.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kAllTables = "all tables";
constexpr std::string_view kSpecialForms[] = {"databases", "schemas", "tables",
                                              "variables"};

std::unique_ptr<QueryNode> Show(ShowType type, QualifiedName name) {
  auto show = std::make_unique<ShowRef>();
  show->show_type = type;
  show->name = std::move(name);
  return PEGTransformerFactory::AllOf(std::move(show));
}

std::unique_ptr<QueryNode> Describe(ShowType type,
                                    std::unique_ptr<QueryNode> query) {
  auto show = std::make_unique<ShowRef>();
  show->show_type = type;
  show->query = std::move(query);
  return PEGTransformerFactory::AllOf(std::move(show));
}

std::optional<QualifiedName> SpecialForm(const Identifier& name) {
  auto lower = absl::AsciiStrToLower(name.GetIdentifierName());
  if (!absl::c_linear_search(kSpecialForms, lower)) {
    return std::nullopt;
  }
  return Identifier{std::move(lower)};
}

}  // namespace

std::unique_ptr<SelectNode> PEGTransformerFactory::AllOf(
  std::unique_ptr<TableRef> table) {
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(std::make_unique<StarExpression>());
  select->from_table = std::move(table);
  return select;
}

std::unique_ptr<SelectStatement>
PEGTransformerFactory::TransformDescribeStatement(
  PEGTransformer& transformer, std::unique_ptr<QueryNode> query) {
  auto statement = std::make_unique<SelectStatement>();
  statement->node = std::move(query);
  return statement;
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformDescribeSelect(
  PEGTransformer& transformer, const ShowType& type,
  std::unique_ptr<SelectStatement> query) {
  return Describe(type, std::move(query->node));
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowTables(
  PEGTransformer& transformer, const ShowType& type,
  const QualifiedName& target) {
  if (!target.place.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Expected \"SHOW TABLES FROM database\", \"SHOW TABLES FROM "
              "schema\", or \"SHOW TABLES FROM database.schema\""));
  }
  return Show(ShowType::SHOW_FROM,
              QualifiedName::SchemaFromParts(target.Parts()));
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowAllTables(
  PEGTransformer& transformer, const ShowType& type) {
  return Show(ShowType::SHOW_SPECIAL, Identifier{kAllTables});
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowAllSettings(
  PEGTransformer& transformer, const ShowType& type) {
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(std::make_unique<ColumnRefExpression>("name"));
  select->select_list.push_back(
    std::make_unique<ColumnRefExpression>("setting"));
  select->select_list.push_back(
    std::make_unique<ColumnRefExpression>("short_desc"));
  select->select_list.back()->SetAlias("description");
  select->from_table = std::make_unique<BaseTableRef>(
    QualifiedName{Identifier{irs::StaticStrings::kPgCatalogSchema},
                  Identifier{"pg_settings"}});
  return select;
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowByName(
  PEGTransformer& transformer, const ShowType& type,
  const std::optional<Identifier>& name) {
  if (!name) {
    return Show(ShowType::SHOW_SPECIAL, Identifier{kAllTables});
  }
  if (auto special = SpecialForm(*name)) {
    return Show(ShowType::SHOW_SPECIAL, std::move(*special));
  }
  return Show(type, *name);
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformDescribeByName(
  PEGTransformer& transformer, const ShowType& type,
  std::optional<std::unique_ptr<TableRef>> target) {
  if (!target) {
    if (type == ShowType::SUMMARY) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Expected table name with SUMMARIZE"));
    }
    return Show(ShowType::SHOW_SPECIAL, Identifier{kAllTables});
  }
  if ((*target)->type == TableReferenceType::BASE_TABLE) {
    const auto& name = (*target)->Cast<BaseTableRef>().GetQualifiedName();
    if (auto special = name.IsQualified() ? std::nullopt
                                          : SpecialForm(name.name)) {
      return Show(ShowType::SHOW_SPECIAL, std::move(*special));
    }
  }
  return Describe(type, AllOf(std::move(*target)));
}

Identifier PEGTransformerFactory::TransformShowSettingName(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformDescribeBaseTableName(
  PEGTransformer& transformer, std::unique_ptr<BaseTableRef> table) {
  return table;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformDescribeStringLiteral(
  PEGTransformer& transformer, std::string path) {
  return std::make_unique<FileRef>(std::move(path));
}

std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowAliasedSetting(
  PEGTransformer& transformer, ParseResult& parse_result) {
  const auto setting =
    AliasedSetting(parse_result.Cast<ListParseResult>().GetChild(1));
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(ConstantExpression::String(std::string{setting}));
  auto call = std::make_unique<FunctionExpression>("current_setting",
                                                   std::move(arguments));
  call->SetAlias(Identifier{setting});
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(std::move(call));
  select->from_table = std::make_unique<EmptyTableRef>();
  return select;
}

ShowType PEGTransformerFactory::TransformSummarizeRule(
  PEGTransformer& transformer) {
  return ShowType::SUMMARY;
}

ShowType PEGTransformerFactory::TransformSummarize(PEGTransformer& transformer,
                                                   const ShowType& type) {
  return type;
}

ShowType PEGTransformerFactory::TransformShowRule(PEGTransformer& transformer) {
  return ShowType::SHOW;
}

ShowType PEGTransformerFactory::TransformDescribeLongRule(
  PEGTransformer& transformer) {
  return ShowType::DESCRIBE;
}

ShowType PEGTransformerFactory::TransformDescRule(PEGTransformer& transformer) {
  return ShowType::DESCRIBE;
}

}  // namespace duckdb
