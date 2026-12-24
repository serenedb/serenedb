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

#include <absl/container/btree_set.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/source.h"
#include "catalog/tree.h"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/execute_job_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "jobs/scheduler.h"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::JobDefinition;
using sdb::catalog::JobSchedule;
using sdb::catalog::Kind;
using sdb::catalog::Object;

namespace {

interval_t IntervalOf(Binder& binder,
                      const std::shared_ptr<const ParsedExpression>& written) {
  if (!written) {
    return {0, 0, 0};
  }
  const auto value = EvaluateOption(binder, *written, "job schedule");
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("job schedule interval must not be NULL"));
  }
  return value.DefaultCastAs(LogicalType::INTERVAL).GetValue<interval_t>();
}

JobSchedule BindSchedule(Binder& binder, const ParsedSchedule& written) {
  const JobSchedule schedule{
    .interval = IntervalOf(binder, written.interval),
    .offset = IntervalOf(binder, written.offset),
    .randomize = IntervalOf(binder, written.randomize),
    .kind = written.kind,
    .concurrent = written.concurrent,
  };
  sdb::VerifySchedule(schedule);
  return schedule;
}

const QueryNode* QueryOf(const SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT:
      return statement.Cast<SelectStatement>().node.get();
    case StatementType::INSERT_STATEMENT:
      return statement.Cast<InsertStatement>().node.get();
    case StatementType::UPDATE_STATEMENT:
      return statement.Cast<UpdateStatement>().node.get();
    case StatementType::DELETE_STATEMENT:
      return statement.Cast<DeleteStatement>().node.get();
    case StatementType::MERGE_INTO_STATEMENT:
      return statement.Cast<MergeIntoStatement>().node.get();
    case StatementType::CREATE_STATEMENT: {
      const auto& info = *statement.Cast<CreateStatement>().info;
      return info.kind == Kind::Table ? info.Cast<CreateTableInfo>().query.get()
                                      : nullptr;
    }
    default:
      return nullptr;
  }
}

std::string UnseenTables(Binder& binder, std::string_view script) {
  if (binder.View().TemporarySchema() == 0) {
    return {};
  }
  std::vector<QualifiedName> names;
  irs::containers::FlatHashSet<std::string> queries;
  const auto expression = [](const ParsedExpression&) {};
  const auto relation = [&](const TableRef& table) {
    if (table.type == TableReferenceType::BASE_TABLE) {
      names.push_back(table.Cast<BaseTableRef>().GetQualifiedName());
    }
  };
  const auto query = [&](const QueryNode& node) {
    for (const auto& [name, definition] : node.cte_map.map) {
      queries.emplace(name.GetIdentifierName());
    }
    if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
      names.push_back(node.Cast<InsertQueryNode>().qualified_name);
    }
  };
  Parser parser{binder.context.GetParserOptions()};
  parser.ParseQuery(std::string{script});
  for (const auto& statement : parser.statements) {
    if (const auto* node = QueryOf(*statement)) {
      VisitTree(*node, sdb::catalog::TreeReader{
                         .expression = expression,
                         .relation = relation,
                         .query = query,
                       });
    }
  }
  absl::btree_set<std::string_view> unseen;
  for (const auto& name : names) {
    if (!name.IsQualified() &&
        queries.contains(name.name.GetIdentifierName())) {
      continue;
    }
    const auto found =
      binder.GetLookup().FindRelation(sdb::catalog::Asked{.name = name});
    const auto* local =
      found ? std::get_if<sdb::catalog::LocalRelation>(&*found) : nullptr;
    if (local && sdb::catalog::IsSession(local->object->header.oid)) {
      unseen.insert(local->object->header.name);
    }
  }
  return absl::StrJoin(unseen, ", ", [](std::string* out, auto name) {
    absl::StrAppend(out, "\"", name, "\"");
  });
}

}  // namespace

BoundStatement BindCreateJob(Binder& binder, CreateJobInfo& info) {
  constexpr std::string_view kCommand = "CREATE_JOB";
  const auto place = WhereToCreate(binder, info);
  if (place.in.server) {
    sdb::catalog::ThrowRemoteCannot(*place.in.server, "have jobs");
  }
  if (auto skipped = SkipExisting(binder, kCommand, info, place.in.schema)) {
    return *std::move(skipped);
  }
  const auto& scope = binder.GetLookup().Scope();
  std::string notice;
  if (!place.in.temporary) {
    if (sdb::catalog::IsSession(scope.place)) {
      ThrowUsesTemporary(binder, binder.View().Get(scope.place),
                         absl::StrCat("job \"", info.name.name, "\""));
    }
    if (const auto unseen = UnseenTables(binder, info.script);
        !unseen.empty()) {
      notice = absl::StrCat("job \"", info.name.name,
                            "\" will not see temporary tables of this session: ",
                            unseen);
    }
  }
  auto definition = std::make_shared<JobDefinition>();
  definition->schedule = BindSchedule(binder, info.schedule);
  definition->work = info.script;
  definition->place = scope.place;
  definition->search_path = ToString(*scope.path);
  definition->suspended = info.suspended;
  definition->quoted = info.quoted;
  const Change change{binder.context, binder.GetRunScope().get()};
  return BindCreate(binder, kCommand,
                    {
                      .object =
                        {
                          .header = NewHeader(change, Kind::Job,
                                              change.NewOid(place.in.temporary),
                                              place.in.schema,
                                              std::string{info.name.name}),
                          .definition = std::move(definition),
                        },
                      .notice = std::move(notice),
                      .on_conflict = info.on_conflict,
                    });
}

BoundStatement BindAlterJob(Binder& binder, AlterJobInfo& info) {
  constexpr std::string_view kCommand = "ALTER_JOB";
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (!found.object) {
    return BindNotice(binder, kCommand, std::move(found.missing));
  }
  auto definition =
    std::make_shared<JobDefinition>(found.object->As<JobDefinition>());
  if (info.schedule) {
    definition->schedule = BindSchedule(binder, *info.schedule);
  } else {
    definition->suspended = info.suspended;
  }
  return BindRedefine(binder, kCommand, *found.object, std::move(definition));
}

BoundStatement Binder::Bind(ExecuteJobStatement& statement) {
  const ObjectName name{statement.job};
  const auto job = FindTarget(*this, {
                                       .type = ObjectType::Job,
                                       .name = name,
                                       .use = AclMode::Own,
                                     })
                     .object->header.oid;
  return BindRun(*this, "EXECUTE_JOB", [job](ClientContext& context) {
    const auto& object = context.View().Find(job);
    if (!object) {
      sdb::catalog::ThrowConcurrentUpdate();
    }
    object->RunningAs<sdb::JobState>().Execute(context, *object);
  });
}

}  // namespace duckdb
