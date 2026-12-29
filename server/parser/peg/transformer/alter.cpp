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

#include "server/parser/statement/alter.hpp"

#include <iterator>
#include <type_traits>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/info/alter_object.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/unbound_type.hpp"

namespace duckdb {
namespace {

using ConstraintType = sdb::catalog::Constraint::Type;

void ApplyOptions(TableActionClause& change, ParsedOptions& set,
                  std::vector<std::string>& reset) {
  if (auto* options = std::get_if<AlterTableInfo::SetOptions>(&change.action)) {
    set = std::move(options->options);
    return;
  }
  reset =
    std::move(std::get<AlterTableInfo::ResetOptions>(change.action).names);
}

TableActionClause Ignored(std::string written) {
  return AlterTableInfo::Ignored{.written = std::move(written)};
}

std::string NameOrDefault(const Identifier& name) {
  return name.empty() ? "DEFAULT" : SQLIdentifier::ToString(name);
}

void RequireColumnOptions(const ParsedOptions& options) {
  for (const auto& [name, _] : options) {
    if (name != "n_distinct" && name != "n_distinct_inherited") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("unrecognized parameter \"", name, "\""));
    }
  }
}

bool IsUntyped(const LogicalType& type) {
  if (!type.IsUnbound()) {
    return false;
  }
  const auto& written = *UnboundType::GetTypeExpression(type);
  if (written.GetExpressionClass() != ExpressionClass::TYPE) {
    return false;
  }
  const auto& name = downCast<TypeExpression>(written);
  return name.GetChildren().empty() && !name.GetQualifiedName().IsQualified() &&
         name.GetTypeName() == "unknown";
}

}  // namespace

ObjectName PEGTransformerFactory::NameOf(ObjectType type,
                                         const QualifiedName& name) {
  return ObjectName{type == ObjectType::Schema
                      ? QualifiedName::SchemaFromParts(name.Parts())
                      : name};
}

AlterTarget PEGTransformerFactory::TargetOf(
  ObjectType type, const std::optional<bool>& if_exists,
  const QualifiedName& name) {
  return {.type = type,
          .if_exists = if_exists.value_or(false),
          .object = NameOf(type, name)};
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterStatement(
  PEGTransformer& transformer, std::unique_ptr<AlterInfo> info) {
  return std::make_unique<AlterStatement>(std::move(info));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterOwnerStmt(
  PEGTransformer& transformer, AlterTarget target, const RoleSpec& owner) {
  auto info = std::make_unique<SetOwnerInfo>();
  info->target = std::move(target);
  info->owner = owner;
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterRenameStmt(
  PEGTransformer& transformer, AlterTarget target, const Identifier& name) {
  auto info = std::make_unique<RenameInfo>();
  info->target = std::move(target);
  info->new_name = name;
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterSetSchemaStmt(
  PEGTransformer& transformer, AlterTarget target, const Identifier& schema) {
  auto info = std::make_unique<SetSchemaInfo>();
  info->target = std::move(target);
  info->schema = schema;
  return info;
}

AlterTarget PEGTransformerFactory::TransformOwnedTarget(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists, const QualifiedName& name) {
  return TargetOf(type, if_exists, name);
}

AlterTarget PEGTransformerFactory::TransformOwnedPlaceTarget(
  PEGTransformer& transformer, const ObjectType& type,
  const QualifiedName& name) {
  return TargetOf(type, false, name);
}

AlterTarget PEGTransformerFactory::TransformRenamedTarget(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists, const bool& only,
  const QualifiedName& name) {
  return TargetOf(type, if_exists, name);
}

AlterTarget PEGTransformerFactory::TransformRenamedPlaceTarget(
  PEGTransformer& transformer, const ObjectType& type,
  const QualifiedName& name) {
  return TargetOf(type, false, name);
}

AlterTarget PEGTransformerFactory::TransformMovedTarget(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists, const QualifiedName& name) {
  return TargetOf(type, if_exists, name);
}

AlterTarget PEGTransformerFactory::TransformRoutineTarget(
  PEGTransformer& transformer, const ObjectType& type,
  const std::optional<bool>& if_exists, const ObjectName& routine) {
  return {
    .type = type, .if_exists = if_exists.value_or(false), .object = routine};
}

ObjectType PEGTransformerFactory::TransformOwnedType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

ObjectType PEGTransformerFactory::TransformOwnedPlaceType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

ObjectType PEGTransformerFactory::TransformRenamedType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

ObjectType PEGTransformerFactory::TransformRenamedPlaceType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

ObjectType PEGTransformerFactory::TransformMovedType(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

ObjectType PEGTransformerFactory::TransformRoutineKind(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return ObjectTypeOf(parse_result);
}

ObjectName PEGTransformerFactory::TransformRoutineSignature(
  PEGTransformer& transformer, const QualifiedName& name,
  const std::optional<std::vector<LogicalType>>& arguments) {
  ObjectName result{name};
  result.arguments = arguments;
  return result;
}

std::vector<LogicalType> PEGTransformerFactory::TransformFuncArgSignature(
  PEGTransformer& transformer,
  std::optional<std::vector<ParameterClause>> arguments) {
  std::vector<LogicalType> types;
  if (arguments) {
    types.reserve(arguments->size());
    for (auto& argument : *arguments) {
      if (argument.mode != ParameterMode::Out) {
        types.push_back(IsUntyped(*argument.type) ? LogicalType::UNKNOWN
                                                  : std::move(*argument.type));
      }
    }
  }
  return types;
}

LogicalType PEGTransformerFactory::TransformUntypedFuncArg(
  PEGTransformer& transformer) {
  return LogicalType::UNKNOWN;
}

ParameterClause PEGTransformerFactory::TransformNamedFuncArg(
  PEGTransformer& transformer, const std::optional<ParameterMode>& mode,
  const Identifier& name, const LogicalType& type) {
  return {.name = name, .type = type, .mode = mode.value_or(ParameterMode::In)};
}

ParameterClause PEGTransformerFactory::TransformUnnamedFuncArg(
  PEGTransformer& transformer, const std::optional<ParameterMode>& mode,
  const LogicalType& type) {
  return {.type = type, .mode = mode.value_or(ParameterMode::In)};
}

ParameterMode PEGTransformerFactory::TransformInArgMode(
  PEGTransformer& transformer) {
  return ParameterMode::In;
}

ParameterMode PEGTransformerFactory::TransformOutArgMode(
  PEGTransformer& transformer) {
  return ParameterMode::Out;
}

ParameterMode PEGTransformerFactory::TransformInoutArgMode(
  PEGTransformer& transformer) {
  return ParameterMode::InOut;
}

ParameterMode PEGTransformerFactory::TransformVariadicArgMode(
  PEGTransformer& transformer) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("VARIADIC parameters are not supported"));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const QualifiedName& name, std::unique_ptr<AlterInfo> action) {
  downCast<AlterJobInfo>(*action).target =
    TargetOf(ObjectType::Job, if_exists, name);
  return action;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobSuspend(
  PEGTransformer& transformer) {
  auto info = std::make_unique<AlterJobInfo>();
  info->suspended = true;
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobResume(
  PEGTransformer& transformer) {
  return std::make_unique<AlterJobInfo>();
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterJobSetSchedule(
  PEGTransformer& transformer, ParsedSchedule schedule) {
  auto info = std::make_unique<AlterJobInfo>();
  info->schedule = std::move(schedule);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterIndexStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  std::unique_ptr<BaseTableRef> name, TableActionClause action) {
  auto info = std::make_unique<AlterIndexInfo>();
  info->target =
    TargetOf(ObjectType::Index, if_exists, name->GetQualifiedName());
  ParsedOptions set;
  ApplyOptions(action, set, info->reset);
  info->set = ValuesOf(set);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterSchemaStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const QualifiedName& name, TableActionClause action) {
  auto info = std::make_unique<AlterSchemaInfo>();
  info->target = TargetOf(ObjectType::Schema, if_exists, name);
  ApplyOptions(action, info->set, info->reset);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterFunctionStmt(
  PEGTransformer& transformer, const ObjectType& type,
  const ObjectName& routine, FunctionClause clause, const bool& restrict) {
  if (clause.language) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("syntax error at or near \"LANGUAGE\""));
  }
  auto info = std::make_unique<AlterFunctionInfo>();
  info->target = {.type = type, .object = routine};
  info->attributes = std::move(clause.attributes);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterTableStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const bool& only, std::unique_ptr<BaseTableRef> table,
  std::vector<TableActionClause> actions) {
  auto info = std::make_unique<AlterTableInfo>();
  info->target =
    TargetOf(ObjectType::Table, if_exists, table->GetQualifiedName());
  info->actions.reserve(actions.size());
  for (auto& action : actions) {
    CheckConflict(action.conflict, table->Table());
    if (actions.size() > 1 &&
        (std::holds_alternative<AlterTableInfo::RenameColumn>(action.action) ||
         std::holds_alternative<AlterTableInfo::RenameConstraint>(
           action.action))) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("RENAME cannot be combined with other actions"));
    }
    info->actions.push_back(std::move(action.action));
  }
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterViewStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const QualifiedName& name, TableActionClause action) {
  auto info = std::make_unique<AlterTableInfo>();
  info->target = TargetOf(ObjectType::View, if_exists, name);
  info->actions.push_back(std::move(action.action));
  return info;
}

TableActionClause PEGTransformerFactory::TransformAddColumn(
  PEGTransformer& transformer, const bool& column_keyword,
  const std::optional<bool>& if_not_exists, ColumnWithClauses column) {
  if (column.column.IsGenerated()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Adding generated columns after table creation is "
                            "not supported yet"));
  }
  if (!column.parent.empty()) {
    const auto refuse = [](std::string_view what) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Adding ", what, " to nested fields is not supported"));
    };
    if (!column.constraints.empty()) {
      refuse("constraints");
    }
    if (column.column.serial) {
      refuse("a sequence");
    }
    if (column.column.compression != CompressionType::COMPRESSION_AUTO) {
      refuse("compression");
    }
  }
  TableActionClause change{AlterTableInfo::AddColumn{
    .parent = std::move(column.parent),
    .column = std::move(column.column),
    .constraints = std::move(column.constraints),
    .if_not_exists = if_not_exists.value_or(false),
  }};
  change.conflict = std::move(column.conflict);
  return change;
}

TableActionClause PEGTransformerFactory::TransformDropColumn(
  PEGTransformer& transformer, const bool& column_keyword,
  const std::optional<bool>& if_exists, const std::vector<Identifier>& column,
  const std::optional<bool>& cascade) {
  return AlterTableInfo::DropColumn{.column = column,
                                    .if_exists = if_exists.value_or(false),
                                    .cascade = cascade.value_or(false)};
}

TableActionClause PEGTransformerFactory::TransformAlterColumn(
  PEGTransformer& transformer, const bool& column_keyword,
  const std::vector<Identifier>& column, TableActionClause action) {
  std::visit(
    [&]<typename T>(T& change) {
      if constexpr (std::is_same_v<T, AlterTableInfo::SetCompression>) {
        if (column.size() != 1) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("SET COMPRESSION is not supported on a struct field"));
        }
        change.column = column.front();
      } else if constexpr (requires { change.column = column; }) {
        change.column = column;
      }
    },
    action.action);
  return action;
}

TableActionClause PEGTransformerFactory::TransformRenameColumn(
  PEGTransformer& transformer, const bool& column_keyword,
  const std::vector<Identifier>& column, const Identifier& name) {
  return AlterTableInfo::RenameColumn{.column = column, .new_name = name};
}

std::vector<Identifier> PEGTransformerFactory::TransformColumnPath(
  PEGTransformer& transformer,
  const std::optional<std::vector<Identifier>>& parents,
  const Identifier& name) {
  std::vector<Identifier> path;
  path.reserve(parents ? parents->size() + 1 : 1);
  if (parents) {
    path.assign(parents->begin(), parents->end());
  }
  path.push_back(name);
  return path;
}

TableActionClause PEGTransformerFactory::TransformSetDefault(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> value) {
  return AlterTableInfo::SetDefault{.value = std::move(value)};
}

TableActionClause PEGTransformerFactory::TransformDropDefault(
  PEGTransformer& transformer) {
  return AlterTableInfo::SetDefault{};
}

TableActionClause PEGTransformerFactory::TransformSetNotNull(
  PEGTransformer& transformer) {
  return AlterTableInfo::SetNotNull{.not_null = true};
}

TableActionClause PEGTransformerFactory::TransformDropNotNull(
  PEGTransformer& transformer) {
  return AlterTableInfo::SetNotNull{.not_null = false};
}

TableActionClause PEGTransformerFactory::TransformAlterType(
  PEGTransformer& transformer, const bool& set_data,
  const std::optional<LogicalType>& type, std::optional<ColumnClause> collation,
  std::optional<std::unique_ptr<ParsedExpression>> conversion) {
  if (!type && collation) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Specify the VARCHAR type to set a collation"));
  }
  if (!type && !conversion) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Omitting the type is only possible in combination with USING"));
  }
  AlterTableInfo::SetColumnType change{.type = type};
  if (collation) {
    change.type =
      WithCollation(*type, std::get<CollationClause>(*collation).name);
  }
  if (conversion) {
    change.expression = std::move(*conversion);
  }
  return change;
}

TableActionClause PEGTransformerFactory::TransformSetCompressionDefault(
  PEGTransformer& transformer) {
  return AlterTableInfo::SetCompression{};
}

TableActionClause PEGTransformerFactory::TransformSetCompressionCodec(
  PEGTransformer& transformer, const CompressionClause& codec) {
  return AlterTableInfo::SetCompression{.compression = codec.type,
                                        .level = codec.level};
}

TableActionClause PEGTransformerFactory::TransformSetToastCompression(
  PEGTransformer& transformer) {
  return Ignored("SET COMPRESSION pglz");
}

TableActionClause PEGTransformerFactory::TransformSetStorage(
  PEGTransformer& transformer, const Identifier& name) {
  RequireStorage(name);
  return Ignored(absl::StrCat("SET STORAGE ", NameOrDefault(name)));
}

TableActionClause PEGTransformerFactory::TransformSetStatistics(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> target) {
  return Ignored(absl::StrCat("SET STATISTICS ", target->ToString()));
}

TableActionClause PEGTransformerFactory::TransformSetColumnOptions(
  PEGTransformer& transformer, const ParsedOptions& options) {
  RequireColumnOptions(options);
  return Ignored(absl::StrCat("SET (", ToString(options), ")"));
}

TableActionClause PEGTransformerFactory::TransformResetColumnOptions(
  PEGTransformer& transformer, const ParsedOptions& options) {
  RequireColumnOptions(options);
  return Ignored(absl::StrCat("RESET (", ToString(options), ")"));
}

TableActionClause PEGTransformerFactory::TransformSetIndexStatistics(
  PEGTransformer& transformer, const bool& column_keyword,
  std::unique_ptr<ParsedExpression> column, TableActionClause statistics) {
  return AlterTableInfo::SetOptions{};
}

TableActionClause PEGTransformerFactory::TransformSetAccessMethod(
  PEGTransformer& transformer, const Identifier& name) {
  if (!name.empty()) {
    RequireTableAccessMethod(name);
  }
  return Ignored(absl::StrCat("SET ACCESS METHOD ", NameOrDefault(name)));
}

TableActionClause PEGTransformerFactory::TransformSetLogging(
  PEGTransformer& transformer, const std::string& logging) {
  return Ignored(absl::StrCat("SET ", logging));
}

TableActionClause PEGTransformerFactory::TransformSetWithout(
  PEGTransformer& transformer, const std::string& feature) {
  return Ignored(absl::StrCat("SET WITHOUT ", feature));
}

TableActionClause PEGTransformerFactory::TransformClusterOn(
  PEGTransformer& transformer, const Identifier& index) {
  return Ignored(absl::StrCat("CLUSTER ON ", SQLIdentifier::ToString(index)));
}

TableActionClause PEGTransformerFactory::TransformReplicaIdentity(
  PEGTransformer& transformer, const std::string& key) {
  return Ignored(absl::StrCat("REPLICA IDENTITY ", key));
}

std::string PEGTransformerFactory::TransformReplicaIdentityIndex(
  PEGTransformer& transformer, const Identifier& index) {
  return absl::StrCat("USING INDEX ", SQLIdentifier::ToString(index));
}

Identifier PEGTransformerFactory::TransformDefaultName(
  PEGTransformer& transformer) {
  return {};
}

TableActionClause PEGTransformerFactory::TransformAddConstraint(
  PEGTransformer& transformer, ParsedConstraint constraint,
  const std::optional<bool>& not_valid) {
  using Type = sdb::catalog::Constraint::Type;
  constraint.validated = !not_valid;
  if (not_valid && constraint.type != Type::Check &&
      constraint.type != Type::Foreign) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(constraint.type == Type::Primary ? "PRIMARY KEY" : "UNIQUE",
              " constraints cannot be marked NOT VALID"));
  }
  return AlterTableInfo::AddConstraint{.constraint = std::move(constraint)};
}

TableActionClause PEGTransformerFactory::TransformValidateTableConstraint(
  PEGTransformer& transformer, const Identifier& name) {
  return AlterTableInfo::ValidateConstraint{.name = name};
}

TableActionClause PEGTransformerFactory::TransformDropConstraint(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const Identifier& name, const std::optional<bool>& cascade) {
  return AlterTableInfo::DropConstraint{.name = name,
                                        .if_exists = if_exists.value_or(false),
                                        .cascade = cascade.value_or(false)};
}

TableActionClause PEGTransformerFactory::TransformRenameConstraint(
  PEGTransformer& transformer, const Identifier& name,
  const Identifier& new_name) {
  return AlterTableInfo::RenameConstraint{.name = name, .new_name = new_name};
}

TableActionClause PEGTransformerFactory::TransformSetPartitionedBy(
  PEGTransformer& transformer,
  std::vector<std::unique_ptr<ParsedExpression>> keys) {
  AlterTableInfo::SetPartition change;
  change.partition.assign(std::make_move_iterator(keys.begin()),
                          std::make_move_iterator(keys.end()));
  return change;
}

TableActionClause PEGTransformerFactory::TransformResetPartitionedBy(
  PEGTransformer& transformer) {
  return AlterTableInfo::SetPartition{};
}

TableActionClause PEGTransformerFactory::TransformSetSortedBy(
  PEGTransformer& transformer, std::vector<OrderByNode> orders) {
  return AlterTableInfo::SetSort{.sort = SortKeysOf(std::move(orders))};
}

TableActionClause PEGTransformerFactory::TransformResetSortedBy(
  PEGTransformer& transformer) {
  return AlterTableInfo::SetSort{};
}

TableActionClause PEGTransformerFactory::TransformSetTablespace(
  PEGTransformer& transformer, const Identifier& name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("SET TABLESPACE is not supported"));
}

TableActionClause PEGTransformerFactory::TransformSetOptions(
  PEGTransformer& transformer, ParsedOptions options) {
  return AlterTableInfo::SetOptions{.options = std::move(options)};
}

TableActionClause PEGTransformerFactory::TransformResetOptions(
  PEGTransformer& transformer, ParsedOptions options) {
  AlterTableInfo::ResetOptions change;
  change.names.reserve(options.size());
  for (const auto& [name, value] : options) {
    if (value) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Reset option \"", name,
                "\" cannot set any value. Did you mean to use SET?"));
    }
    change.names.push_back(name);
  }
  return change;
}

TableActionClause PEGTransformerFactory::TransformEnableTrigger(
  PEGTransformer& transformer, const std::optional<TriggerFiring>& firing,
  const Identifier& trigger) {
  return AlterTableInfo::SetTriggerFiring{
    .trigger = trigger,
    .firing = firing.value_or(TriggerFiring::ORIGIN),
  };
}

TableActionClause PEGTransformerFactory::TransformDisableTrigger(
  PEGTransformer& transformer, const Identifier& trigger) {
  return AlterTableInfo::SetTriggerFiring{.trigger = trigger,
                                          .firing = TriggerFiring::DISABLED};
}

TriggerFiring PEGTransformerFactory::TransformReplicaFireMode(
  PEGTransformer& transformer) {
  return TriggerFiring::REPLICA;
}

TriggerFiring PEGTransformerFactory::TransformAlwaysFireMode(
  PEGTransformer& transformer) {
  return TriggerFiring::ALWAYS;
}

Identifier PEGTransformerFactory::TransformAllTriggers(
  PEGTransformer& transformer) {
  return {};
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterSequenceStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const QualifiedName& name, const std::vector<AlterSequenceClause>& clauses) {
  auto info = std::make_unique<AlterSequenceInfo>();
  info->target = TargetOf(ObjectType::Sequence, if_exists, name);
  SequenceOptions options;
  for (const auto& clause : clauses) {
    if (!clause.restart) {
      Merge(options, clause.options);
      continue;
    }
    if (std::exchange(info->restart, true)) {
      ThrowRedundantOptions();
    }
    info->restart_with = clause.restart_with;
  }
  info->owned_by = std::move(options.owned_by);
  return info;
}

AlterSequenceClause PEGTransformerFactory::TransformAlterSequenceSetting(
  PEGTransformer& transformer, const SequenceOptions& option) {
  if (!option.owned_by) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("ALTER SEQUENCE option not yet supported"));
  }
  return {.options = option};
}

AlterSequenceClause PEGTransformerFactory::TransformSeqRestart(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> value) {
  AlterSequenceClause clause{.restart = true};
  if (value) {
    clause.restart_with = IntegerOf(**value);
  }
  return clause;
}

std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformSeqRestartValue(
  PEGTransformer& transformer, const bool& with,
  std::unique_ptr<ParsedExpression> value) {
  return value;
}

QualifiedName PEGTransformerFactory::TransformQualifiedSequenceName(
  PEGTransformer& transformer, const std::optional<Identifier>& catalog,
  const std::optional<Identifier>& schema, const Identifier& name) {
  std::vector<Identifier> parts;
  parts.reserve(3);
  if (catalog) {
    parts.push_back(*catalog);
  }
  if (schema) {
    parts.push_back(*schema);
  }
  parts.push_back(name);
  return QualifiedName::FromParts(std::move(parts));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::DomainChange(
  AlterDomainInfo::Action action) {
  auto info = std::make_unique<AlterDomainInfo>();
  info->action = std::move(action);
  return info;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterDomainStmt(
  PEGTransformer& transformer, const QualifiedName& name,
  std::unique_ptr<AlterInfo> action) {
  downCast<AlterDomainInfo>(*action).target =
    TargetOf(ObjectType::Domain, false, name);
  return action;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainSetDefault(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> value) {
  return DomainChange(AlterDomainInfo::SetDefault{.value = std::move(value)});
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainDropDefault(
  PEGTransformer& transformer) {
  return DomainChange(AlterDomainInfo::SetDefault{});
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainSetNotNull(
  PEGTransformer& transformer) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("ALTER DOMAIN ... SET NOT NULL is not supported"));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainDropNotNull(
  PEGTransformer& transformer) {
  return DomainChange(AlterDomainInfo::DropNotNull{});
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformDomainDropConstraint(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const Identifier& name, const std::optional<bool>& cascade) {
  return DomainChange(AlterDomainInfo::DropConstraint{
    .name = name,
    .if_exists = if_exists.value_or(false),
  });
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformDomainRenameConstraint(
  PEGTransformer& transformer, const Identifier& name,
  const Identifier& new_name) {
  return DomainChange(
    AlterDomainInfo::RenameConstraint{.name = name, .new_name = new_name});
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformValidateConstraint(
  PEGTransformer& transformer, const Identifier& name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("ALTER DOMAIN ... VALIDATE CONSTRAINT is not supported"));
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAddDomainConstraint(
  PEGTransformer& transformer, ColumnClause clause,
  const std::optional<bool>& not_valid) {
  auto* constraint = std::get_if<ParsedConstraint>(&clause);
  if (!constraint) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("a domain constraint must be NOT NULL or CHECK"));
  }
  if (constraint->type == ConstraintType::NotNull) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("ALTER DOMAIN ... ADD CONSTRAINT ... NOT NULL is "
                            "not supported"));
  }
  if (!not_valid) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("ALTER DOMAIN ... ADD CONSTRAINT without NOT VALID "
                            "is not supported"));
  }
  constraint->validated = false;
  return DomainChange(
    AlterDomainInfo::AddConstraint{.constraint = std::move(*constraint)});
}

bool PEGTransformerFactory::TransformNotValid(PEGTransformer& transformer) {
  return true;
}

}  // namespace duckdb
