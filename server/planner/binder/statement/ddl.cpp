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

#include "server/planner/binder/statement/ddl.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <span>
#include <variant>

#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/statement/alter.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/unbound_type.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/config_variable_names.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Asked;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace {

std::string NounOf(ObjectType type) {
  return IsRoutine(type) || type == ObjectType::Domain
           ? absl::AsciiStrToLower(magic_enum::enum_name(type))
           : std::string{sdb::catalog::NounOf(KindOf(type))};
}

int MissingCode(ObjectType type) noexcept {
  const bool is_plain = type == ObjectType::Index || type == ObjectType::Server;
  return is_plain
           ? ERRCODE_UNDEFINED_OBJECT
           : sdb::catalog::MissingCodeOf(sdb::catalog::SetOf(KindOf(type)));
}

std::string ArgumentsOf(const sdb::catalog::Lookup& names,
                        std::span<const LogicalType> types,
                        std::string_view separator) {
  return absl::StrCat(
    "(",
    absl::StrJoin(types, separator,
                  [&](std::string* out, const LogicalType& type) {
                    out->append(TypeName(names, type));
                  }),
    ")");
}

FoundTarget Missing(int code, std::string_view message, bool if_exists) {
  if (!if_exists) {
    THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG(message));
  }
  return {.missing = absl::StrCat(message, ", skipping")};
}

bool IsInSchema(Binder& binder, const QualifiedName& name) {
  return name.IsQualified() && name.place.empty() && !name.temporary &&
         binder.GetLookup().Find(NameSet::Schemas,
                                 Asked{.name = QualifiedName{name.schema}});
}

FoundTarget Missing(Binder& binder, const SoughtTarget& sought, NameSet set) {
  const auto& name = sought.name.name;
  const bool relation = !sought.dropped && set == NameSet::Relations;
  const bool explained =
    relation || (name.IsQualified() &&
                 !(set == NameSet::Relations && IsInSchema(binder, name)));
  if (!sought.if_exists && explained) {
    static_cast<void>(binder.GetLookup().Get(set, Asked{.name = name}));
  }
  return Missing(MissingCode(sought.type),
                 absl::StrCat(relation ? "relation" : NounOf(sought.type),
                              " \"", name.name, "\" does not exist"),
                 sought.if_exists);
}

std::string_view Article(std::string_view noun) noexcept {
  return noun.starts_with('i') ? "an " : "a ";
}

Kind KindOf(sdb::catalog::RemoteKind kind) noexcept {
  switch (kind) {
    using enum sdb::catalog::RemoteKind;
    case Namespace:
      return Kind::Schema;
    case Table:
      return Kind::Table;
    case View:
      return Kind::View;
    case Type:
      return Kind::Type;
    case Index:
      return Kind::Index;
  }
  SDB_ASSERT(false);
  return Kind::None;
}

void RequireType(const SoughtTarget& sought, std::string_view name, Kind kind,
                 bool of_key = false) {
  const bool any =
    sought.use == AclMode::Rename
      ? sought.type == ObjectType::Table || sought.type == ObjectType::Index
      : sought.any_relation && sought.type == ObjectType::Table && !of_key;
  if (any || kind == KindOf(sought.type)) {
    return;
  }
  const auto noun = NounOf(sought.type);
  const auto is = sdb::catalog::NounOf(kind);
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
    ERR_MSG("\"", name, "\" is not ", Article(noun), noun),
    ERR_HINT(sought.dropped
               ? absl::StrCat("Use DROP ", absl::AsciiStrToUpper(is),
                              " to remove ", Article(is), is, ".")
               : ""));
}

void Require(Binder& binder, const Object& object, AclMode use) {
  if (use != AclMode::NoRights) {
    Check(binder.View(), binder.CheckAs(), object, use).Require();
  }
}

void RequireRoutine(Binder& binder, const Object& function,
                    const SoughtTarget& sought) {
  if (sought.use == AclMode::NoRights) {
    return;
  }
  const auto check =
    Check(binder.View(), binder.CheckAs(), function, sought.use);
  if (check.Why() == sdb::catalog::PrivilegeCheck::Denial::NotOwner) {
    const bool with_noun =
      sought.named_as_written && (sought.type == ObjectType::Procedure ||
                                  sought.type == ObjectType::Routine);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("must be owner of ",
              with_noun ? NounOf(sought.type) : std::string{"function"}, " ",
              sought.named_as_written
                ? absl::StrJoin(sought.name.name.Parts(), ".")
                : function.header.name));
  }
  check.Require();
}

FoundTarget FindRelationTarget(Binder& binder, const SoughtTarget& sought) {
  const auto& name = sought.name.name;
  const auto found = binder.GetLookup().FindRelation(Asked{.name = name});
  if (!found) {
    return Missing(binder, sought, NameSet::Relations);
  }
  if (const auto* remote = std::get_if<sdb::catalog::RemoteRelation>(&*found)) {
    const auto& object = *remote->object;
    RequireType(sought, object.path.back(), KindOf(object.kind));
    return {.server = remote->server, .path = object.path};
  }
  if (const auto* system = std::get_if<sdb::catalog::SystemRelation>(&*found)) {
    if (sought.use != AclMode::Select) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("permission denied: \"", system->object->header.name,
                "\" is a system catalog"));
    }
    Require(binder, *system->object, sought.use);
    return {.object = system->object};
  }
  const auto& local = std::get<sdb::catalog::LocalRelation>(*found);
  if (local.directory) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("\"", absl::StrJoin(name.Parts(), "."),
              "\" belongs to the directory of another instance and is read "
              "only"));
  }
  const bool of_key = local.part != 0;
  RequireType(sought, name.name.GetIdentifierName(),
              of_key ? Kind::Index : local.object->header.kind, of_key);
  Require(binder, *local.object, sought.use);
  return {.object = local.object, .part = local.part};
}

const TypeExpression* FindMissingType(const sdb::catalog::Lookup& lookup,
                                      const LogicalType& type) {
  const TypeExpression* missing = nullptr;
  const auto visit = [&](this const auto& self,
                         const ParsedExpression& part) -> void {
    if (part.GetExpressionClass() == ExpressionClass::TYPE) {
      const auto& named = downCast<TypeExpression>(part);
      if (!missing && named.GetBoundType().id() == LogicalTypeId::INVALID &&
          !lookup.FindType(Asked{.name = named.GetQualifiedName()})) {
        missing = &named;
      }
    }
    ParsedExpressionIterator::EnumerateChildren(part, self);
  };
  TypeVisitor::Contains(type, [&](const LogicalType& part) -> bool {
    if (part.id() == LogicalTypeId::UNBOUND) {
      visit(*UnboundType::GetTypeExpression(part));
    }
    return missing;
  });
  return missing;
}

[[noreturn]] void ThrowIsArray(const Object& element,
                               const SoughtTarget& sought) {
  const std::string_view name = element.header.name;
  if (!sought.dropped) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("cannot alter array type ", name, "[]"),
                    ERR_HINT("You can alter type ", name,
                             ", which will alter the array type as well."));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                  ERR_MSG("cannot drop type ", name, "[] because type ", name,
                          " requires it"),
                  ERR_HINT("You can drop type ", name, " instead."));
}

FoundTarget FindTypeTarget(Binder& binder, const SoughtTarget& sought) {
  const auto found =
    binder.GetLookup().FindType(Asked{.name = sought.name.name});
  if (!found) {
    return Missing(binder, sought, NameSet::Types);
  }
  const auto* object = found.object;
  if (found.array) {
    ThrowIsArray(*object, sought);
  }
  if (const auto* remote = sdb::catalog::RemoteTypeOf(*object)) {
    return {.server = &binder.View().Get(object->header.parent),
            .path = remote->path};
  }
  if (object->header.kind != Kind::Type) {
    if (!sought.dropped) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG(object->header.name, " is a table's row type"),
                      ERR_HINT("Use ALTER TABLE instead."));
    }
    const auto on = Describe(binder.GetLookup(), *object);
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                    ERR_MSG("cannot drop type ", object->header.name,
                            " because ", on, " requires it"),
                    ERR_HINT("You can drop ", on, " instead."));
  }
  if (sought.type == ObjectType::Domain &&
      !object->As<sdb::catalog::TypeDefinition>().domain) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(object->header.name, " is not a domain"));
  }
  Require(binder, *object, sought.use);
  return {.object = object};
}

FoundTarget FindIn(Binder& binder, const SoughtTarget& sought, NameSet set) {
  const auto* object =
    binder.GetLookup().Find(set, Asked{.name = sought.name.name});
  if (!object ||
      (set == NameSet::Places && object->header.kind != KindOf(sought.type))) {
    return Missing(binder, sought, set);
  }
  Require(binder, *object, sought.use);
  return {.object = object};
}

FoundTarget FindSchemaTarget(Binder& binder, const SoughtTarget& sought) {
  const auto& name = sought.name.name;
  if (!name.temporary || !name.place.empty()) {
    const auto* place = PlaceOfSchema(binder, name);
    if (place && place->header.kind == Kind::Server) {
      return {.server = place, .path = {std::string{name.name}}};
    }
  }
  return FindIn(binder, sought, NameSet::Schemas);
}

bool IsAttached(Binder& binder, const Object& object) {
  const auto& view = binder.View();
  const auto& place = view.Find(view.PlaceOf(object));
  return place && place->header.kind == Kind::Server;
}

sdb::catalog::CreateTarget TargetFor(Binder& binder, const QualifiedName& name,
                                     bool temporary) {
  auto target = binder.GetLookup().WhereToCreate(
    Asked{.name = name, .use = AclMode::Create}, temporary);
  if (target.temporary && target.schema == 0) {
    target.schema =
      sdb::ConnectionContext::Get(binder.context).Session().NextOid();
  }
  return target;
}

}  // namespace

std::shared_ptr<Binder> BinderToRun(ClientContext& context,
                                    const sdb::catalog::RunScope* scope) {
  auto binder = Binder::CreateBinder(context);
  if (scope) {
    binder->Enter(binder->NewScope(sdb::catalog::RunLookup(context, scope)));
  }
  return binder;
}

void RunStatement(Binder& binder, SQLStatement&& statement) {
  const auto bound = binder.Bind(statement);
  downCast<LogicalCommand>(*bound.plan).command->Run(binder.context, nullptr);
}

void RunStatement(ClientContext& context, const sdb::catalog::RunScope* scope,
                  SQLStatement&& statement) {
  RunStatement(*BinderToRun(context, scope), std::move(statement));
}

void RunTogether(Binder& binder, std::vector<BoundStatement> statements) {
  if (statements.empty()) {
    return;
  }
  auto all = std::move(statements.front());
  if (statements.size() > 1) {
    std::vector<std::unique_ptr<LogicalOperator>> plans;
    plans.reserve(statements.size());
    plans.push_back(std::move(all.plan));
    for (auto& statement : std::span{statements}.subspan(1)) {
      plans.push_back(std::move(statement.plan));
    }
    all.plan = std::make_unique<LogicalSetOperation>(
      binder.GenerateTableIndex(), all.types.size(), std::move(plans),
      LogicalOperatorType::LOGICAL_UNION, true, false);
  }
  sdb::ConnectionContext::Get(binder.context).RunBound(binder, std::move(all));
}

BoundStatement BindCommand(Binder& binder,
                           std::unique_ptr<const Command> command,
                           std::unique_ptr<LogicalOperator> rows) {
  auto& properties = binder.GetStatementProperties();
  properties.return_type = StatementReturnType::NOTHING;
  properties.result_eagerness = ResultEagerness::FORCED;
  properties.always_require_rebind = true;
  properties.parallel_unsafe = true;
  return PlanCommand(std::move(command), std::move(rows));
}

BoundStatement PlanCommand(std::unique_ptr<const Command> command,
                           std::unique_ptr<LogicalOperator> rows) {
  BoundStatement result;
  result.names.emplace_back("Success");
  result.types.emplace_back(LogicalType::BOOLEAN);
  result.plan =
    rows ? std::make_unique<LogicalCommand>(std::move(command), std::move(rows))
         : std::make_unique<LogicalCommand>(std::move(command));
  return result;
}

BoundStatement BindTransaction(Binder& binder) {
  return BindRun(binder, "TRANSACTION", [](ClientContext&) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("a transaction statement cannot run inside of "
                            "another statement"));
  });
}

BoundStatement BindNotice(Binder& binder, std::string_view name,
                          std::string message) {
  return BindChange(
    binder, name, [message = std::move(message)](sdb::catalog::Change& change) {
      change.Notice(message);
    });
}

BoundStatement BindCreate(Binder& binder, std::string_view name,
                          sdb::catalog::NewObject created) {
  Writes(binder, created.object.header.oid);
  return BindChange(
    binder, name, [created = std::move(created)](sdb::catalog::Change& change) {
      Create(change, created);
    });
}

BoundStatement BindRedefine(
  Binder& binder, std::string_view name, const Object& object,
  std::shared_ptr<const sdb::catalog::Definition> after) {
  const auto oid = object.header.oid;
  Writes(binder, oid);
  return BindChange(binder, name,
                    [oid, before = object.definition,
                     after = std::move(after)](sdb::catalog::Change& change) {
                      const auto& now = change.Get(oid);
                      if (now.definition != before) {
                        sdb::catalog::ThrowConcurrentUpdate(now.header.name);
                      }
                      change.Put(now, after);
                    });
}

BoundStatement BindDropPart(Binder& binder, std::string_view name,
                            const Object& object, Oid part, bool default_only) {
  SDB_ASSERT(part != 0);
  const auto oid = object.header.oid;
  Writes(binder, oid);
  return BindChange(
    binder, name, [oid, part, default_only](sdb::catalog::Change& change) {
      const sdb::catalog::Dropped dropped{&change.Get(oid), part, default_only};
      Drop(change, {&dropped, 1}, false);
    });
}

std::optional<BoundStatement> AlterElsewhere(Binder& binder,
                                             std::string_view name,
                                             FoundTarget& found,
                                             const AlterInfo& info) {
  if (found.server) {
    return SendToServer(binder, name, *found.server, std::move(found.path),
                        std::make_unique<AlterStatement>(info.Copy()));
  }
  if (!found.object) {
    return BindNotice(binder, name, std::move(found.missing));
  }
  RefuseBuiltin(binder, *found.object, false);
  Writes(binder, found.object->header.oid);
  return std::nullopt;
}

void RefuseBuiltin(Binder& binder, const Object& object, bool dropped,
                   std::string_view arguments) {
  const auto& header = object.header;
  if (!sdb::catalog::IsBuiltin(header.oid)) {
    return;
  }
  if (dropped && header.kind != Kind::Tablespace) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("cannot drop ", Describe(binder.GetLookup(), object), arguments,
              " because it is required by the database system"));
  }
  if (header.kind != Kind::Role) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("permission denied for ",
                            sdb::catalog::NounOf(object), " ", header.name));
  }
}

FoundTarget FindTarget(Binder& binder, const AlterTarget& target, AclMode use) {
  return FindTarget(binder, {
                              .type = target.type,
                              .if_exists = target.if_exists,
                              .any_relation = true,
                              .named_as_written = true,
                              .name = target.object,
                              .use = use,
                            });
}

FoundTarget FindTarget(Binder& binder, const SoughtTarget& sought) {
  switch (sought.type) {
    using enum ObjectType;
    case Table:
    case View:
    case Sequence:
    case Index:
      return FindRelationTarget(binder, sought);
    case Type:
    case Domain:
      return FindTypeTarget(binder, sought);
    case Function:
    case Procedure:
    case Routine:
    case Macro:
    case TableMacro: {
      std::string missing;
      const auto found = FindRoutines(binder, sought, &missing);
      return {.object = found.empty() ? nullptr : found.front(),
              .missing = std::move(missing)};
    }
    case Schema:
      return FindSchemaTarget(binder, sought);
    case Database:
    case Server:
      return FindIn(binder, sought, NameSet::Places);
    case Dictionary:
      return FindIn(binder, sought, NameSet::Dictionaries);
    case Job:
      return FindIn(binder, sought, NameSet::Jobs);
    case Tablespace:
      return FindIn(binder, sought, NameSet::Tablespaces);
    case Role:
      return FindIn(binder, sought, NameSet::Roles);
    case Secret:
      return FindIn(binder, sought, NameSet::Secrets);
    case Subscription:
      return FindIn(binder, sought, NameSet::Subscriptions);
    case Wrapper:
      return FindIn(binder, sought, NameSet::Wrappers);
    case Trigger:
      break;
  }
  SDB_ASSERT(false);
  return {};
}

sdb::catalog::Functions FindRoutines(Binder& binder, const SoughtTarget& sought,
                                     std::string* missing) {
  using Type = sdb::catalog::FunctionDefinition::Type;
  const auto& lookup = binder.GetLookup();
  std::vector<LogicalType> types;
  sdb::catalog::ArgumentNames arguments;
  if (sought.name.arguments) {
    types = *sought.name.arguments;
    for (auto& type : types) {
      const auto* unknown =
        sought.if_exists ? FindMissingType(lookup, type) : nullptr;
      if (unknown) {
        *missing = absl::StrCat(
          "type \"", absl::StrJoin(unknown->GetQualifiedName().Parts(), "."),
          "\" does not exist, skipping");
        return {};
      }
      binder.BindLogicalType(type);
    }
    arguments.types = &types;
  }
  auto found = lookup.FindFunctions(Asked{.name = sought.name.name}, arguments);
  const auto is_of_type = [&](const Object& function) {
    const auto* own = function.If<sdb::catalog::FunctionDefinition>();
    switch (sought.type) {
      case ObjectType::Routine:
        return true;
      case ObjectType::Procedure:
        return own && own->type == Type::Procedure;
      case ObjectType::TableMacro:
        return !own || own->type == Type::TableMacro;
      default:
        return !own || own->type != Type::Procedure;
    }
  };
  const bool is_macro =
    sought.type == ObjectType::Macro || sought.type == ObjectType::TableMacro;
  if (!sought.name.arguments) {
    absl::erase_if(
      found, [&](const Object* function) { return !is_of_type(*function); });
  }
  const auto own = absl::c_find_if(found, [](const Object* function) {
    return !sdb::catalog::IsBuiltin(function->header.oid);
  });
  if (is_macro && own != found.end()) {
    absl::erase_if(found,
                   [schema = (*own)->header.parent](const Object* function) {
                     return function->header.parent != schema;
                   });
  }
  const auto noun =
    sought.type == ObjectType::TableMacro ? "macro" : NounOf(sought.type);
  const auto written = [&] {
    return absl::StrJoin(sought.name.name.Parts(), ".");
  };
  const auto signature = [&] {
    return absl::StrCat(written(), ArgumentsOf(lookup, types, ", "));
  };
  if (found.empty()) {
    if (sought.if_exists) {
      *missing =
        absl::StrCat(noun, " ", signature(), " does not exist, skipping");
      return found;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG(sought.name.arguments
                ? absl::StrCat(noun, " ", signature(), " does not exist")
                : absl::StrCat("could not find a ", noun, " named \"",
                               written(), "\"")));
  }
  const auto is_set = [](const Object& function) {
    return !function.If<sdb::catalog::FunctionDefinition>() &&
           !sdb::catalog::OnlySignature(function);
  };
  if (!is_macro && (found.size() > 1 ||
                    (!sought.name.arguments && is_set(*found.front())))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_FUNCTION),
                    ERR_MSG(noun, " name \"", written(), "\" is not unique"),
                    ERR_HINT("Specify the argument list to select the ", noun,
                             " unambiguously."));
  }
  for (const auto* function : found) {
    if (!is_of_type(*function)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG(signature(), " is not a ", noun));
    }
    RequireRoutine(binder, *function, sought);
    RefuseBuiltin(binder, *function, sought.dropped,
                  sought.name.arguments && is_set(*function)
                    ? ArgumentsOf(lookup, types, ",")
                    : std::string{});
  }
  return found;
}

FoundTarget FindTrigger(Binder& binder, const QualifiedName& table,
                        const Identifier& name, bool if_exists) {
  const ObjectName on{table};
  auto found = FindTarget(binder, {
                                    .type = ObjectType::Table,
                                    .if_exists = if_exists,
                                    .name = on,
                                    .use = AclMode::Own,
                                  });
  if (!found.missing.empty()) {
    return found;
  }
  if (found.server) {
    sdb::catalog::ThrowRemoteCannot(*found.server, "have triggers");
  }
  const auto& header = found.object->header;
  const auto& version = binder.View().VersionOf(header.oid);
  const auto oid = version.Find(NameView{header.oid, NameSet::Triggers, name});
  if (oid != 0) {
    return {.object = version.Find(oid).get()};
  }
  return Missing(ERRCODE_UNDEFINED_OBJECT,
                 absl::StrCat("trigger \"", name, "\" for table \"",
                              header.name, "\" does not exist"),
                 if_exists);
}

const Object* PlaceOfSchema(Binder& binder, const QualifiedName& schema) {
  const auto& lookup = binder.GetLookup();
  return schema.place.empty()
           ? binder.View().Find(lookup.Scope().place).get()
           : lookup.Find(NameSet::Places,
                         Asked{.name = QualifiedName{schema.place}});
}

const Object& CurrentPlace(Binder& binder) {
  const auto& place = binder.View().Find(binder.GetLookup().Scope().place);
  if (!place) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
                    ERR_MSG("this session has no database"),
                    ERR_HINT("Make one with CREATE DATABASE and choose it "
                             "with USE."));
  }
  return *place;
}

const Object& CurrentDatabase(Binder& binder, std::string_view statement) {
  const auto& place = CurrentPlace(binder);
  if (place.header.kind != Kind::Database) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(statement, " needs a database, \"",
                            place.header.name, "\" is a server"),
                    ERR_HINT("Choose a database with USE."));
  }
  return place;
}

void RequireInstance(Binder& binder, std::string_view statement,
                     std::string_view instead) {
  if (sdb::ConnectionContext::Get(binder.context)
        .Session()
        .LoggedIn()
        .database == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(statement, " needs a server"), ERR_HINT(instead));
  }
}

void LogStatement(ClientContext& context, std::string_view statement,
                  std::string_view name) {
  SDB_INFO(GENERAL, "process ",
           sdb::ConnectionContext::Get(context).Session().LoggedIn().process,
           ": ", statement, " \"", name, "\"");
}

const Object* FindRole(Binder& binder, const RoleSpec& role, bool if_exists) {
  const auto& session = sdb::ConnectionContext::Get(binder.context).Session();
  const auto of_session = [&](Oid oid) {
    const auto* found = binder.View().Find(oid).get();
    if (!found && !if_exists) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("role \"", role.ToString(), "\" does not exist"));
    }
    return found;
  };
  switch (role.type) {
    case RoleSpecType::SESSION_USER:
      return of_session(session.SessionRole());
    case RoleSpecType::CURRENT_ROLE:
    case RoleSpecType::CURRENT_USER:
      return of_session(session.CurrentRole());
    case RoleSpecType::NAME:
      break;
  }
  const QualifiedName name{role.name};
  const Asked asked{.name = name};
  const auto& lookup = binder.GetLookup();
  return if_exists ? lookup.Find(NameSet::Roles, asked)
                   : &lookup.Get(NameSet::Roles, asked);
}

std::vector<Oid> OidsOf(Binder& binder, const std::vector<RoleSpec>& roles,
                        absl::FunctionRef<void(const Object&)> check) {
  std::vector<Oid> oids;
  oids.reserve(roles.size());
  for (const auto& spec : roles) {
    const auto& role = *FindRole(binder, spec);
    check(role);
    oids.push_back(role.header.oid);
  }
  return oids;
}

std::vector<Oid> GranteesOf(Binder& binder,
                            const std::vector<RoleSpec>& roles) {
  std::vector<Oid> grantees;
  grantees.reserve(roles.size());
  for (const auto& role : roles) {
    grantees.push_back(role.IsPublic() ? sdb::catalog::kPublic
                                       : FindRole(binder, role)->header.oid);
  }
  return grantees;
}

void Writes(Binder& binder, Oid object) {
  if (!sdb::catalog::IsSession(object)) {
    binder.GetStatementProperties().Writes(0);
  }
}

sdb::catalog::RemoteChange ForServer(Binder& binder, const Object& server,
                                     std::vector<std::string> path,
                                     std::unique_ptr<SQLStatement> statement) {
  Check(binder.View(), binder.CheckAs(), server, AclMode::Usage).Require();
  const auto oid = server.header.oid;
  binder.GetStatementProperties().Writes(oid);
  return {oid, std::move(statement), std::move(path)};
}

BoundStatement SendToServer(Binder& binder, std::string_view name,
                            const Object& server, std::vector<std::string> path,
                            std::unique_ptr<SQLStatement> statement) {
  return BindChange(
    binder, name,
    [sent = ForServer(binder, server, std::move(path), std::move(statement))](
      sdb::catalog::Change& change) { change.Send(sent); });
}

Value EvaluateOption(Binder& binder, const ParsedExpression& expression,
                     std::string_view clause) {
  ConstantBinder constant{binder, binder.context, std::string{clause}};
  auto copy = expression.Copy();
  const auto bound = constant.Bind(copy);
  if (bound->HasParameter()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(clause, " cannot have parameters"));
  }
  return ExpressionExecutor::EvaluateScalar(binder.context, *bound, true);
}

sdb::catalog::Options EvaluateOptions(Binder& binder,
                                      const ParsedOptions& options,
                                      std::string_view clause) {
  sdb::catalog::Options values;
  for (const auto& [name, expression] : options) {
    values.try_emplace(name, [&] {
      if (!expression) {
        return Value::BOOLEAN(true);
      }
      if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
        const auto& word = downCast<ColumnRefExpression>(*expression);
        if (!word.IsQualified()) {
          return Value{word.GetColumnName().GetIdentifierName()};
        }
      }
      return EvaluateOption(binder, *expression, clause);
    }());
  }
  return values;
}

NewPlace WhereToCreate(Binder& binder, const CreateInfo& info) {
  return {.in = TargetFor(binder, info.name, info.temporary),
          .explicit_schema = info.name.IsQualified()};
}

std::optional<BoundStatement> SkipExisting(Binder& binder,
                                           std::string_view command,
                                           const CreateInfo& info, Oid scope,
                                           bool session) {
  if (info.on_conflict != OnCreateConflict::IGNORE_ON_CONFLICT) {
    return std::nullopt;
  }
  const auto& view = binder.View();
  const auto& name = info.name.name;
  const auto& version = scope != 0 ? view.VersionOf(scope)
                        : session  ? view.Session()
                                   : view.Stored();
  const auto& holder =
    version.Holding(version.Find(NameView{scope, SetOf(info.kind), name}));
  if (!holder) {
    return std::nullopt;
  }
  return BindNotice(binder, command,
                    sdb::catalog::AlreadyExists(*holder, name));
}

std::optional<BoundStatement> SendOrSkip(Binder& binder,
                                         std::string_view command,
                                         const CreateInfo& info,
                                         const NewPlace& place) {
  const auto& target = place.in;
  if (target.server) {
    return SendToServer(binder, command, *target.server,
                        {target.remote_schema, std::string{info.name.name}},
                        std::make_unique<CreateStatement>(info.Copy()));
  }
  return SkipExisting(binder, command, info, target.schema);
}

void ThrowUsesTemporary(Binder& binder, const Object& used,
                        std::string_view holder) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
    ERR_MSG("cannot use temporary ", Describe(binder.GetLookup(), used),
            " in permanent ", holder),
    ERR_HINT(IsAttached(binder, used) ? sdb::catalog::kAttachmentHint
                                      : std::string_view{}));
}

void BecomeTemporary(Binder& binder, NewPlace& place, std::string_view noun,
                     const Identifier& name) {
  const auto* used = std::exchange(place.session_object, nullptr);
  if (place.explicit_schema) {
    const bool attached = IsAttached(binder, *used);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
      ERR_MSG("cannot create a permanent ", noun, " over temporary ",
              Describe(binder.GetLookup(), *used)),
      ERR_HINT("Leave out the schema to create a temporary ", noun, ".",
               attached ? " " : "",
               attached ? sdb::catalog::kAttachmentHint : std::string_view{}));
  }
  place.in = TargetFor(binder, QualifiedName{name}, true);
  place.notice =
    absl::StrCat(noun, " \"", name, "\" will be a temporary ", noun);
}

void ThrowRepeatedColumn(const Identifier& name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                  ERR_MSG("column \"", name, "\" specified more than once"));
}

std::shared_ptr<Binder> BinderOfTypesIn(Binder& binder, Oid schema) {
  auto types = Binder::CreateBinder(binder.context, binder);
  const auto& view = binder.View();
  const auto& in = view.Find(schema);
  if (!in || in->header.parent == 0) {
    return types;
  }
  const auto& lookup = binder.GetLookup();
  auto names = lookup.Scope();
  auto path = names.path ? *names.path : sdb::catalog::SearchPath{};
  path.entries.push_back({
    .place = in->header.parent == names.place
               ? std::string{}
               : view.Get(in->header.parent).header.name,
    .schema = in->header.name,
  });
  names.path =
    std::make_shared<const sdb::catalog::SearchPath>(std::move(path));
  types->Enter(types->NewBodyScope(
    {binder.context, view, std::move(names), lookup.ActsAs()}));
  return types;
}

LogicalType BindStoredType(Binder& binder, LogicalType type,
                           const Object*& session_object,
                           std::string_view column) {
  binder.BindLogicalType(type);
  if (TypeVisitor::Contains(type, LogicalTypeId::TYPE)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
      ERR_MSG(
        column.empty()
          ? std::string{"a stored definition cannot have the type TYPE"}
          : absl::StrCat("column \"", column, "\" has pseudo-type type")));
  }
  RequireUsage(binder, type);
  if (!session_object) {
    session_object = SessionObjectOf(binder.View(), sdb::catalog::UsesOf(type));
  }
  return WithoutRemoteName(type);
}

const Object* SessionObjectOf(const sdb::catalog::CatalogView& view,
                              std::span<const Oid> uses) {
  const auto used = absl::c_find_if(uses, sdb::catalog::IsSession);
  if (used == uses.end()) {
    return nullptr;
  }
  const auto& object = view.Holding(*used);
  if (!object) {
    ThrowOfAnotherInstance();
  }
  return object.get();
}

void RequireUsage(Binder& binder, const LogicalType& type) {
  for (const auto used : sdb::catalog::UsesOf(type)) {
    const auto& object = binder.View().Holding(used);
    if (!object) {
      ThrowOfAnotherInstance();
    }
    if (object->header.kind == Kind::Type) {
      Require(binder, *object, AclMode::Usage);
    }
  }
}

Oid TablespaceFor(Binder& binder, const Identifier& written, Oid database,
                  std::string_view refusal) {
  constexpr auto kDefault = static_cast<Oid>(sdb::pg::kPgDefaultTablespace);
  const bool named = !written.empty();
  const QualifiedName qualified{
    named ? written
          : Identifier{Settings::Get<"default_tablespace", std::string>(
              binder.context)}};
  if (qualified.empty()) {
    return 0;
  }
  const Asked asked{.name = qualified};
  const auto& lookup = binder.GetLookup();
  const auto* tablespace = named ? &lookup.Get(NameSet::Tablespaces, asked)
                                 : lookup.Find(NameSet::Tablespaces, asked);
  if (!tablespace || (!named && !refusal.empty())) {
    return 0;
  }
  if (!refusal.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(refusal));
  }
  const auto oid = tablespace->header.oid;
  if (oid == static_cast<Oid>(sdb::pg::kPgGlobalTablespace)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("only shared relations can be placed in pg_global tablespace"));
  }
  const auto& view = binder.View();
  const auto& place = view.Find(database);
  const auto own =
    place ? place->As<sdb::catalog::DatabaseDefinition>().tablespace : Oid{0};
  if (oid == (own != 0 ? own : kDefault)) {
    return 0;
  }
  Check(view, view.Roles().In(binder.CheckAs(), database), *tablespace,
        AclMode::Create)
    .Require();
  return oid;
}

}  // namespace duckdb
