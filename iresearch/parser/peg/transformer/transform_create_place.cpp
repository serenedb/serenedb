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

#include <absl/strings/ascii.h>

#include "catalog/search_path.h"
#include "iresearch/parser/parsed_data/alter_object_info.hpp"
#include "iresearch/parser/parsed_data/create_database_info.hpp"
#include "iresearch/parser/parsed_data/create_dictionary_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_server_info.hpp"
#include "iresearch/parser/parsed_data/create_tablespace_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

void Add(DatabaseClauses& merged, const DatabaseClauses& added) {
  if ((merged.owner && added.owner) ||
      (merged.options.connection_limit && added.options.connection_limit) ||
      (merged.options.allow_connections && added.options.allow_connections)) {
    PEGTransformerFactory::ThrowRedundantOptions();
  }
  if (added.owner) {
    merged.owner = added.owner;
  }
  if (added.options.connection_limit) {
    merged.options.connection_limit = added.options.connection_limit;
  }
  if (added.options.allow_connections) {
    merged.options.allow_connections = added.options.allow_connections;
  }
}

}  // namespace

QualifiedName PEGTransformerFactory::TransformPlaceName(
  PEGTransformer& transformer, const std::optional<Identifier>& prefix,
  const Identifier& name) {
  if (prefix && *prefix != sdb::catalog::kTemporarySchema) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("syntax error at or near \".\""));
  }
  QualifiedName result{name};
  result.temporary = !!prefix;
  return result;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateDatabaseStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const QualifiedName& name, const std::optional<DatabaseClauses>& clauses,
  std::optional<ParsedOptions> options,
  const std::optional<Identifier>& tablespace) {
  auto info = std::make_unique<CreateDatabaseInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  if (clauses) {
    info->limits = clauses->options;
    if (clauses->owner) {
      info->owner = *clauses->owner;
    }
  }
  if (options) {
    info->options = ValuesOf(*options);
  }
  if (tablespace) {
    info->tablespace = *tablespace;
  }
  return info;
}

DatabaseClauses PEGTransformerFactory::TransformDatabaseClauses(
  PEGTransformer& transformer, const bool& with,
  const std::vector<DatabaseClauses>& clauses) {
  DatabaseClauses merged;
  for (const auto& clause : clauses) {
    Add(merged, clause);
  }
  return merged;
}

DatabaseClauses PEGTransformerFactory::TransformDatabaseOwner(
  PEGTransformer& transformer, const bool& equals, const RoleSpec& owner) {
  return {.owner = owner};
}

DatabaseClauses PEGTransformerFactory::TransformDatabaseConnectionLimit(
  PEGTransformer& transformer, const bool& equals, const int64_t& limit) {
  return {.options = {.connection_limit = static_cast<int32_t>(limit)}};
}

DatabaseClauses PEGTransformerFactory::TransformDatabaseAllowConnections(
  PEGTransformer& transformer, const bool& equals, const bool& allow) {
  return {.options = {.allow_connections = allow}};
}

Identifier PEGTransformerFactory::TransformDatabaseTablespace(
  PEGTransformer& transformer, const bool& with, const bool& equals,
  const Identifier& name) {
  return name;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterDatabaseStmt(
  PEGTransformer& transformer, const QualifiedName& name, const bool& with,
  const std::vector<DatabaseClauses>& options) {
  auto info = std::make_unique<AlterDatabaseInfo>();
  info->target = TargetOf(ObjectType::Database, false, name);
  info->options = TransformDatabaseClauses(transformer, with, options).options;
  return info;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateServerStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const QualifiedName& name, const std::optional<std::string>& type,
  const std::optional<std::string>& version, const Identifier& wrapper,
  const std::optional<std::vector<ServerOption>>& options) {
  auto info = std::make_unique<CreateServerInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->wrapper = wrapper;
  info->type = type.value_or("");
  info->version = version.value_or("");
  if (options) {
    info->options = *options;
  }
  return info;
}

std::string PEGTransformerFactory::TransformServerType(
  PEGTransformer& transformer, std::string type) {
  return type;
}

std::string PEGTransformerFactory::TransformServerVersion(
  PEGTransformer& transformer, std::string version) {
  return version;
}

std::vector<ServerOption> PEGTransformerFactory::TransformServerOptions(
  PEGTransformer& transformer, const std::vector<ServerOption>& options) {
  return options;
}

ServerOption PEGTransformerFactory::TransformServerOption(
  PEGTransformer& transformer, std::string name, std::string value) {
  return {.name = std::move(name), .value = std::move(value)};
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterServerStmt(
  PEGTransformer& transformer, const QualifiedName& name,
  const std::vector<AlterServerInfo::Option>& options) {
  auto info = std::make_unique<AlterServerInfo>();
  info->target = TargetOf(ObjectType::Server, false, name);
  info->options = options;
  return info;
}

AlterServerInfo::Option PEGTransformerFactory::TransformAddServerOption(
  PEGTransformer& transformer, std::string name, std::string value) {
  return {.action = AlterServerInfo::Action::Add,
          .name = std::move(name),
          .value = std::move(value)};
}

AlterServerInfo::Option PEGTransformerFactory::TransformSetServerOption(
  PEGTransformer& transformer, std::string name, std::string value) {
  return {.action = AlterServerInfo::Action::Set,
          .name = std::move(name),
          .value = std::move(value)};
}

AlterServerInfo::Option PEGTransformerFactory::TransformDropServerOption(
  PEGTransformer& transformer, std::string name) {
  return {.action = AlterServerInfo::Action::Drop, .name = std::move(name)};
}

AlterServerInfo::Option PEGTransformerFactory::TransformPlainServerOption(
  PEGTransformer& transformer, std::string name, std::string value) {
  return {.action = AlterServerInfo::Action::Add,
          .name = std::move(name),
          .value = std::move(value)};
}

std::unique_ptr<CreateInfo>
PEGTransformerFactory::TransformCreateTablespaceStmt(
  PEGTransformer& transformer, const Identifier& name,
  const std::optional<RoleSpec>& owner, std::string location) {
  auto info = std::make_unique<CreateTablespaceInfo>();
  info->name = name;
  info->owner = owner.value_or(RoleSpec{});
  info->location = std::move(location);
  return info;
}

RoleSpec PEGTransformerFactory::TransformTablespaceOwner(
  PEGTransformer& transformer, const RoleSpec& owner) {
  return owner;
}

Identifier PEGTransformerFactory::TransformTablespaceClause(
  PEGTransformer& transformer, const Identifier& name) {
  return name;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateSchemaStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const std::optional<QualifiedName>& name,
  const std::optional<RoleSpec>& owner, std::optional<ParsedOptions> options) {
  if (!name && !owner) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("CREATE SCHEMA requires a schema name or AUTHORIZATION"));
  }
  auto info = std::make_unique<CreateSchemaInfo>();
  if (name) {
    info->name = NameOf(ObjectType::Schema, *name).name;
  }
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->owner = owner.value_or(RoleSpec{});
  if (options) {
    info->options = std::move(*options);
  }
  return info;
}

RoleSpec PEGTransformerFactory::TransformSchemaAuthorization(
  PEGTransformer& transformer, const RoleSpec& owner) {
  return owner;
}

ParsedOptions PEGTransformerFactory::TransformWithOptionList(
  PEGTransformer& transformer, ParsedOptions options) {
  return options;
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateDictionaryStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const QualifiedName& name, std::unique_ptr<ParsedExpression> stages,
  std::optional<ParsedOptions> options) {
  auto info = std::make_unique<CreateDictionaryInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  info->stages = std::move(stages);
  if (options) {
    info->options = std::move(*options);
  }
  transformer.ClearParameters();
  return info;
}

}  // namespace duckdb
