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
#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <utility>

#include "catalog/source.h"
#include "catalog/statement/describe.h"
#include "catalog/statement/table.h"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

using sdb::catalog::Change;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::TableDefinition;
using sdb::catalog::TriggerDefinition;

namespace {

[[noreturn]] void ThrowUnsupported(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(what, " are not yet supported"));
}

[[noreturn]] void ThrowInvalid(std::string_view why) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION), ERR_MSG(why));
}

void CheckTrigger(const CreateTriggerInfo& info, const Object& table) {
  const bool row = info.for_each == TriggerForEach::ROW;
  const bool after = info.timing == TriggerTiming::AFTER;
  const bool transitions = !info.new_table.empty() || !info.old_table.empty();
  if (info.timing == TriggerTiming::INSTEAD_OF) {
    ThrowUnsupported("INSTEAD OF triggers");
  }
  if (row && transitions) {
    ThrowInvalid("REFERENCING is not valid for FOR EACH ROW triggers");
  }
  if (row && !after) {
    ThrowUnsupported("BEFORE FOR EACH ROW triggers");
  }
  if (row && info.event == TriggerEventType::UPDATE_EVENT) {
    ThrowUnsupported("UPDATE FOR EACH ROW triggers");
  }
  if (transitions && !after) {
    ThrowInvalid("Transition tables can only be specified for AFTER triggers");
  }
  if (transitions && !info.columns.empty()) {
    ThrowInvalid("UPDATE OF is not valid with transition tables");
  }
  if (!info.old_table.empty() && info.event == TriggerEventType::INSERT_EVENT) {
    ThrowInvalid(
      "REFERENCING OLD TABLE AS is not valid for AFTER INSERT triggers");
  }
  if (!info.new_table.empty() && info.event == TriggerEventType::DELETE_EVENT) {
    ThrowInvalid(
      "REFERENCING NEW TABLE AS is not valid for AFTER DELETE triggers");
  }
  if (row && absl::c_any_of(table.As<TableDefinition>().columns,
                            [](const sdb::catalog::Column& column) {
                              return column.IsGenerated();
                            })) {
    ThrowUnsupported("FOR EACH ROW triggers on tables with generated columns");
  }
  if (row && info.body->type == QueryNodeType::UPDATE_QUERY_NODE) {
    ThrowUnsupported("UPDATE trigger bodies in FOR EACH ROW triggers");
  }
}

void CheckOthers(Binder& binder, const CreateTriggerInfo& info,
                 const Object& table) {
  const bool replace =
    info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT;
  binder.View().ForEachIn(
    table.header.oid, NameSet::Triggers,
    [&](std::string_view name, const auto& other) {
      const auto& trigger = other->template As<TriggerDefinition>();
      if (trigger.for_each != info.for_each &&
          absl::c_linear_search(trigger.events, info.event) &&
          !(replace && name == info.name.name)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Mixing FOR EACH STATEMENT and FOR EACH ROW "
                                "triggers on the same table is not yet "
                                "supported"));
      }
    });
}

}  // namespace

BoundStatement BindCreateTrigger(Binder& binder, CreateTriggerInfo& info) {
  constexpr std::string_view kCommand = "CREATE_TRIGGER";
  const ObjectName on{info.table};
  const auto found = FindTarget(binder, {
                                          .type = ObjectType::Table,
                                          .name = on,
                                          .use = sdb::catalog::AclMode::Trigger,
                                          .any_relation = true,
                                        });
  if (found.server) {
    sdb::catalog::ThrowRemoteCannot(*found.server, "have triggers");
  }
  const auto& table = *found.object;
  const auto on_table = table.header.oid;
  if (table.header.kind != Kind::Table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("CREATE TRIGGER requires a base table"),
                    ERR_DETAIL(Describe(binder.GetLookup(), table),
                               " is not a table."));
  }
  if (auto skipped = SkipExisting(binder, kCommand, info, on_table)) {
    return *std::move(skipped);
  }
  CheckTrigger(info, table);
  CheckOthers(binder, info, table);
  auto definition = std::make_shared<TriggerDefinition>();
  definition->events = {info.event};
  definition->columns.reserve(info.columns.size());
  for (const auto& column : info.columns) {
    definition->columns.push_back(
      sdb::catalog::RequireColumn(table, column).oid);
  }
  definition->old_table = std::string{info.old_table};
  definition->new_table = std::string{info.new_table};
  definition->timing = info.timing;
  definition->for_each = info.for_each;
  const bool session = sdb::catalog::IsSession(on_table);
  const Change change{binder.context, binder.GetRunScope().get()};
  Object trigger{
    .header = NewHeader(change, Kind::Trigger, change.NewOid(session), on_table,
                        std::string{info.name.name}),
    .definition = definition,
  };
  const Object* session_object = nullptr;
  auto stored =
    StoreTree(binder, {.place = StoredPlace::TriggerBody, .holder = trigger},
              *info.body, session_object);
  if (session_object && !session) {
    ThrowUsesTemporary(binder, *session_object,
                       absl::StrCat("trigger \"", info.name.name, "\""));
  }
  definition->body = std::move(stored.tree);
  definition->seen = std::move(stored.seen);
  return BindCreate(binder, kCommand,
                    {
                      .object = std::move(trigger),
                      .on_conflict = info.on_conflict,
                    });
}

}  // namespace duckdb
