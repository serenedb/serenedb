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

#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::unique_ptr<CommentInfo> CommentOn(AlterTarget target) {
  auto info = std::make_unique<CommentInfo>();
  info->target = std::move(target);
  return info;
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCommentStatement(
  PEGTransformer& transformer, std::unique_ptr<AlterInfo> info,
  const Value& comment) {
  if (!comment.IsNull()) {
    downCast<CommentInfo>(*info).comment = StringValue::Get(comment);
  }
  return std::make_unique<AlterStatement>(std::move(info));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformCommentRoutine(
  PEGTransformer& transformer, const ObjectType& type,
  const ObjectName& routine) {
  return CommentOn({.type = type, .object = routine});
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformCommentColumn(
  PEGTransformer& transformer, const std::vector<std::string>& path) {
  auto name = QualifiedColumnName::FromParts(StringsToIdentifiers(path));
  if (name.table.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("column name must be qualified"));
  }
  auto info = CommentOn(TargetOf(ObjectType::Table, false, name.table));
  info->column = std::move(name.column);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformCommentConstraint(
  PEGTransformer& transformer, const Identifier& name,
  const QualifiedName& table) {
  auto info = CommentOn(TargetOf(ObjectType::Table, false, table));
  info->constraint = name;
  return info;
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformCommentDomainConstraint(
  PEGTransformer& transformer, const Identifier& name,
  const QualifiedName& domain) {
  auto info = CommentOn(TargetOf(ObjectType::Domain, false, domain));
  info->constraint = name;
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformCommentTrigger(
  PEGTransformer& transformer, const Identifier& name,
  const QualifiedName& table) {
  auto info = CommentOn(TargetOf(ObjectType::Trigger, false, name));
  info->table = table;
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformCommentPlace(
  PEGTransformer& transformer, const ObjectType& type,
  const QualifiedName& name) {
  return CommentOn(TargetOf(type, false, name));
}

ObjectType PEGTransformerFactory::TransformCommentPlaceType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformCommentNamed(
  PEGTransformer& transformer, const ObjectType& type,
  const QualifiedName& name) {
  return CommentOn(TargetOf(type, false, name));
}

ObjectType PEGTransformerFactory::TransformCommentNamedType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

Value PEGTransformerFactory::TransformStringLiteralValue(
  PEGTransformer& transformer, std::string literal) {
  return Value{std::move(literal)};
}

}  // namespace duckdb
