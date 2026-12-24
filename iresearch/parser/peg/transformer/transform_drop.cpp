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

#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

DropInfo Drop(ObjectType type, const std::optional<bool>& if_exists,
              const std::vector<QualifiedName>& names) {
  DropInfo info{.type = type};
  info.objects.reserve(names.size());
  for (const auto& name : names) {
    info.objects.push_back(PEGTransformerFactory::NameOf(type, name));
  }
  info.if_exists = if_exists.value_or(false);
  return info;
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropStatement(
  PEGTransformer& transformer, DropInfo info,
  const std::optional<bool>& cascade) {
  if (cascade && info.type == ObjectType::Secret) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("CASCADE and RESTRICT are not supported for DROP SECRET"));
  }
  info.cascade = cascade.value_or(false);
  return std::make_unique<DropStatement>(std::move(info));
}

DropInfo PEGTransformerFactory::TransformDropTable(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists,
  std::vector<std::unique_ptr<BaseTableRef>> tables) {
  std::vector<QualifiedName> names;
  names.reserve(tables.size());
  for (const auto& table : tables) {
    names.push_back(table->GetQualifiedName());
  }
  return Drop(type, if_exists, names);
}

ObjectType PEGTransformerFactory::TransformTableOrView(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

DropInfo PEGTransformerFactory::TransformDropMacroTable(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const std::vector<ObjectName>& macros) {
  return {.type = ObjectType::TableMacro,
          .objects = macros,
          .if_exists = if_exists.value_or(false)};
}

DropInfo PEGTransformerFactory::TransformDropFunction(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists,
  const std::vector<ObjectName>& routines) {
  return {.type = type,
          .objects = routines,
          .if_exists = if_exists.value_or(false)};
}

ObjectType PEGTransformerFactory::TransformRoutineOrMacro(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

DropInfo PEGTransformerFactory::TransformDropSchema(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const std::vector<QualifiedName>& names) {
  return Drop(ObjectType::Schema, if_exists, names);
}

DropInfo PEGTransformerFactory::TransformDropIndex(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const std::vector<QualifiedName>& names) {
  return Drop(ObjectType::Index, if_exists, names);
}

QualifiedName PEGTransformerFactory::TransformQualifiedIndexNameString(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

QualifiedName PEGTransformerFactory::TransformSchemaReservedIndex(
  PEGTransformer& transformer, const Identifier& schema,
  const Identifier& name) {
  return QualifiedName::FromParts({schema, name});
}

QualifiedName PEGTransformerFactory::TransformCatalogReservedSchemaIndex(
  PEGTransformer& transformer, const Identifier& catalog,
  const std::vector<Identifier>& schemas, const Identifier& name) {
  return JoinParts(catalog, schemas, name);
}

DropInfo PEGTransformerFactory::TransformDropSequence(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const std::vector<QualifiedName>& names) {
  return Drop(ObjectType::Sequence, if_exists, names);
}

Identifier PEGTransformerFactory::TransformCollationName(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

DropInfo PEGTransformerFactory::TransformDropCollation(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const std::vector<Identifier>& names) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Cannot drop collation yet"));
}

DropInfo PEGTransformerFactory::TransformDropType(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists,
  const std::vector<QualifiedName>& names) {
  return Drop(type, if_exists, names);
}

ObjectType PEGTransformerFactory::TransformTypeOrDomain(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

DropInfo PEGTransformerFactory::TransformDropNamed(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists,
  const std::vector<QualifiedName>& names) {
  return Drop(type, if_exists, names);
}

ObjectType PEGTransformerFactory::TransformJobOrDictionary(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

DropInfo PEGTransformerFactory::TransformDropSecret(
  PEGTransformer& transformer, const std::optional<bool>& persistent,
  const std::optional<bool>& if_exists, const Identifier& name) {
  auto info = Drop(ObjectType::Secret, if_exists, {name});
  info.persistent = persistent;
  return info;
}

DropInfo PEGTransformerFactory::TransformDropTrigger(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const Identifier& name, std::unique_ptr<BaseTableRef> table) {
  auto info = Drop(ObjectType::Trigger, if_exists, {name});
  info.table = table->GetQualifiedName();
  return info;
}

DropInfo PEGTransformerFactory::TransformDropPlace(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists,
  const std::vector<QualifiedName>& names) {
  return Drop(type, if_exists, names);
}

ObjectType PEGTransformerFactory::TransformDroppedPlaceType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

DropInfo PEGTransformerFactory::TransformDropDatabase(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const QualifiedName& name, const std::optional<bool>& force) {
  auto info = Drop(ObjectType::Database, if_exists, {name});
  info.force = force.value_or(false);
  return info;
}

bool PEGTransformerFactory::TransformDropDatabaseForce(
  PEGTransformer& transformer) {
  return true;
}

DropInfo PEGTransformerFactory::TransformDropRole(
  PEGTransformer& transformer, std::string_view kind,
  const std::optional<bool>& if_exists, const std::vector<RoleSpec>& roles) {
  std::vector<QualifiedName> names;
  names.reserve(roles.size());
  for (const auto& role : roles) {
    if (role.type != RoleSpecType::NAME || role.IsPublic()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("cannot use special role specifier in DROP ROLE"));
    }
    names.emplace_back(role.name);
  }
  return Drop(ObjectType::Role, if_exists, names);
}

bool PEGTransformerFactory::TransformCascadeDropBehavior(
  PEGTransformer& transformer) {
  return true;
}

bool PEGTransformerFactory::TransformRestrictDropBehavior(
  PEGTransformer& transformer) {
  return false;
}

bool PEGTransformerFactory::TransformIfExists(PEGTransformer& transformer) {
  return true;
}

}  // namespace duckdb
