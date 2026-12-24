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

#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/lookup.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/privileges.h"
#include "catalog/statement/change.h"
#include "catalog/statement/create.h"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_data/object_name.hpp"
#include "iresearch/parser/role_spec.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_statement.hpp"
#include "iresearch/planner/operator/logical_command.hpp"
#include "iresearch/planner/stored_definition.hpp"

namespace duckdb {

BoundStatement BindCommand(Binder& binder,
                           std::unique_ptr<const Command> command,
                           std::unique_ptr<LogicalOperator> rows = nullptr);

template<typename F>
class RunCommand final : public Command {
 public:
  RunCommand(std::string_view name, F run) : _name{name}, _run{std::move(run)} {}

  std::string_view Name() const noexcept final { return _name; }
  void Run(ClientContext& context, GlobalSinkState*) const final {
    _run(context);
  }

 private:
  std::string_view _name;
  F _run;
};

template<typename F>
BoundStatement BindRun(Binder& binder, std::string_view name, F run) {
  return BindCommand(
    binder, std::make_unique<RunCommand<F>>(name, std::move(run)));
}

template<typename F>
BoundStatement BindChange(Binder& binder, std::string_view name, F make) {
  return BindRun(binder, name, [make = std::move(make)](ClientContext& context) {
    sdb::catalog::Change change{context};
    make(change);
    std::move(change).Apply();
  });
}

BoundStatement BindNotice(Binder& binder, std::string_view name,
                          std::string message);
BoundStatement BindCreate(Binder& binder, std::string_view name,
                          sdb::catalog::NewObject created,
                          std::string notice = {});

struct FoundTarget {
  sdb::catalog::ObjectPtr object;
  sdb::catalog::Oid part = 0;
  sdb::catalog::ObjectPtr server;
  std::vector<std::string> path;
  std::string missing;
};

struct SoughtTarget {
  ObjectType type = ObjectType::Table;
  const ObjectName& name;
  sdb::catalog::AclMode use = sdb::catalog::AclMode::NoRights;
  bool if_exists = false;
  bool any_relation = false;
  bool dropped = false;
};

FoundTarget FindTarget(Binder& binder, const SoughtTarget& sought);
std::vector<sdb::catalog::ObjectPtr> FindRoutines(Binder& binder,
                                                  const SoughtTarget& sought,
                                                  std::string* missing);
FoundTarget FindTrigger(Binder& binder, const QualifiedName& table,
                        const Identifier& name, bool if_exists);

const sdb::catalog::Object& CurrentDatabase(Binder& binder,
                                            std::string_view statement);
sdb::catalog::ObjectPtr FindRole(Binder& binder, const RoleSpec& role,
                                 bool if_exists = false);
std::vector<sdb::catalog::Oid> GranteesOf(Binder& binder,
                                          const std::vector<RoleSpec>& roles);

void Writes(Binder& binder, sdb::catalog::Oid object);
BoundStatement SendToServer(Binder& binder, std::string_view name,
                            const sdb::catalog::Object& server,
                            std::vector<std::string> path,
                            std::unique_ptr<SQLStatement> statement);

Value EvaluateOption(Binder& binder, const ParsedExpression& expression,
                     std::string_view clause);
sdb::catalog::Options EvaluateOptions(Binder& binder,
                                      const ParsedOptions& options,
                                      std::string_view clause);

struct NewPlace {
  sdb::catalog::CreateTarget in;
  sdb::catalog::ObjectPtr schema;
  bool explicit_schema = false;
  std::string notice;
};

NewPlace WhereToCreate(Binder& binder, const CreateInfo& info);
void BecomeTemporary(Binder& binder, NewPlace& place,
                     const sdb::catalog::Object& used, std::string_view noun,
                     const Identifier& name);
[[noreturn]] void ThrowUsesTemporary(Binder& binder,
                                     const sdb::catalog::Object& used,
                                     std::string_view holder);

LogicalType BindStoredType(Binder& binder, LogicalType type, bool temporary,
                           std::string_view holder);

}  // namespace duckdb
