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

#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/plan_uses.hpp"
#include "server/execution/command/execute.hpp"
#include "server/execution/plan/column_binding_resolver.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/statement/prepare.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/prepare.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/planner/planner.hpp"
#include "server/session/active_query_context.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/parse_iterator.hpp"
#include "server/session/planned_ahead.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace sdb {
namespace {

constexpr std::string_view kHandlePrefix = "sdb_prepared_";

}  // namespace

std::unique_ptr<duckdb::SQLStatement> ConnectionContext::ParseStatement(
  std::string_view query) {
  profiler->StartQuery(query);
  duckdb::ParseIterator parser{*this, query};
  if (!parser.Peek()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("No statement to prepare!"));
  }
  auto statement = parser.GetStatement();
  if (parser.HasMore()) {
    ThrowSeveralStatements();
  }
  return statement;
}

std::unique_ptr<duckdb::LogicalOperator> ConnectionContext::ExtractPlan(
  std::string_view query) {
  auto statement = ParseStatement(query);
  std::unique_ptr<duckdb::LogicalOperator> plan;
  RunFunctionInTransaction([&] {
    duckdb::Planner planner{*this};
    planner.CreatePlan(std::move(statement));
    duckdb::Optimizer optimizer{*planner.binder, *this};
    plan = optimizer.Optimize(std::move(planner.plan));
    duckdb::LogicalPlanVerifier::Verify(*plan);
    duckdb::ColumnBindingResolver{}.VisitOperator(*plan);
    plan->ResolveOperatorTypes();
  });
  return plan;
}

void ConnectionContext::PlanAhead(duckdb::Planner& planner) {
  if (planner.plan->type != duckdb::LogicalOperatorType::LOGICAL_PREPARE) {
    return;
  }
  auto& prepare = irs::utils::downCast<duckdb::LogicalPrepare>(*planner.plan);
  const auto& statement = *prepare.prepared;
  const bool plans_again = statement.properties.always_require_rebind;
  const auto& reads = planner.binder->Reads();
  if (!plans_again && reads.found.empty() && reads.scans.empty()) {
    return;
  }
  _planned_ahead = std::make_unique<duckdb::PlannedAhead>(
    prepare.prepared, statement.uses->PlannedAt(), planner.binder);
  if (plans_again && !prepare.children.empty()) {
    _planned_ahead->plan = std::move(prepare.children.front());
    prepare.children.clear();
  }
}

std::unique_ptr<duckdb::PlannedAhead> ConnectionContext::TakePlannedAhead(
  std::string_view query) {
  if (!_planned_ahead || _planned_ahead->Query() != query) {
    return nullptr;
  }
  auto& reads = _planned_ahead->binder->Reads();
  if (_planned_ahead->planned_at != catalog::PlanUses::Numbers{*this}) {
    _planned_ahead->plan.reset();
    reads.scans.clear();
    ForgetRemoteFiles();
  }
  if (!_planned_ahead->statement->IsCurrent(*this)) {
    _planned_ahead->statement.reset();
    reads.found.clear();
  }
  return std::move(_planned_ahead);
}

void ConnectionContext::ForgetPlannedAhead() noexcept {
  if (_planned_ahead) {
    _planned_ahead.reset();
    ForgetRemoteFiles();
  }
}

bool ConnectionContext::IsPreparedStatementHandle(std::string_view name) {
  return name.starts_with(kHandlePrefix);
}

std::string ConnectionContext::NewHandle() {
  std::string handle;
  do {
    handle = absl::StrCat(kHandlePrefix, ++_handles);
  } while (prepared_statements.contains(handle));
  return handle;
}

std::unique_ptr<duckdb::PreparedStatement> ConnectionContext::HandleOf(
  std::shared_ptr<duckdb::PreparedStatementEntry> entry) {
  auto lock = LockContext();
  auto handle = NewHandle();
  auto plan = entry->plan;
  prepared_statements.try_emplace(handle, std::move(entry));
  return std::make_unique<duckdb::PreparedStatement>(
    shared_from_this(), std::move(handle), std::move(plan));
}

std::shared_ptr<duckdb::PreparedStatementEntry> ConnectionContext::AddUnplanned(
  const duckdb::Identifier& name,
  std::unique_ptr<duckdb::SQLStatement> statement) {
  auto prepared =
    std::make_shared<duckdb::PreparedStatementData>(statement->type);
  prepared->unbound_statement = std::move(statement);
  prepared->properties.return_type = duckdb::StatementReturnType::NOTHING;
  prepared->properties.always_require_rebind = true;
  auto entry =
    std::make_shared<duckdb::PreparedStatementEntry>(std::move(prepared));
  if (!prepared_statements.try_emplace(name, entry).second) {
    ThrowPreparedExists(name);
  }
  return entry;
}

std::unique_ptr<duckdb::PreparedStatement> ConnectionContext::PrepareInternal(
  ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement> statement,
  ParameterTypes types, duckdb::optional_ptr<const duckdb::Identifier> name,
  bool failure_keeps_block) {
  auto handle = NewHandle();
  if (statement->type == duckdb::StatementType::TRANSACTION_STATEMENT) {
    AddUnplanned(duckdb::Identifier{handle}, std::move(statement));
  } else {
    InitialCleanup(lock);
    auto prepare = std::make_unique<duckdb::PrepareStatement>();
    prepare->name = duckdb::Identifier{handle};
    prepare->query = statement->query;
    prepare->stmt_location = statement->stmt_location;
    prepare->statement = std::move(statement);
    if (types) {
      prepare->parameter_type_hints = *types;
    }
    duckdb::QueryParameters parameters;
    parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
    parameters.failure_keeps_block = failure_keeps_block;
    RunStatement(lock, std::move(prepare), parameters, false)->ThrowIfError();
  }
  const auto entry = prepared_statements.find(handle);
  SDB_ASSERT(entry != prepared_statements.end());
  auto prepared = entry->second;
  if (name && !prepared_statements.try_emplace(*name, prepared).second) {
    prepared_statements.erase(handle);
    ThrowPreparedExists(*name);
  }
  return std::make_unique<duckdb::PreparedStatement>(
    shared_from_this(), std::move(handle), prepared->plan);
}

std::unique_ptr<duckdb::PreparedStatement> ConnectionContext::Replan(
  const std::shared_ptr<duckdb::PreparedStatementEntry>& entry,
  std::unique_ptr<duckdb::SQLStatement> statement, ParameterTypes types) {
  auto lock = LockContext();
  const auto query = statement->query;
  try {
    auto prepared = PrepareInternal(lock, std::move(statement), types, nullptr);
    auto& handle = prepared_statements.find(prepared->GetName())->second;
    entry->Replan(std::move(handle->plan));
    handle = entry;
    return prepared;
  } catch (const std::exception& ex) {
    return std::make_unique<duckdb::PreparedStatement>(Failed(ex, query));
  }
}

std::unique_ptr<duckdb::PreparedStatement> ConnectionContext::PrepareCustomPlan(
  const std::shared_ptr<duckdb::PreparedStatementEntry>& entry,
  std::unique_ptr<duckdb::SQLStatement> statement, ParameterTypes types) {
  auto lock = LockContext();
  try {
    constexpr bool kFailureKeepsBlock = true;
    auto prepared = PrepareInternal(lock, std::move(statement), types, nullptr,
                                    kFailureKeepsBlock);
    if (entry) {
      prepared_statements.find(prepared->GetName())
        ->second->MakeCustomPlanOf(entry);
    }
    return prepared;
  } catch (const std::exception& ex) {
    return std::make_unique<duckdb::PreparedStatement>(duckdb::ErrorData{ex});
  }
}

std::unique_ptr<duckdb::PreparedStatement> ConnectionContext::Prepare(
  std::unique_ptr<duckdb::SQLStatement> statement, ParameterTypes types,
  duckdb::optional_ptr<const duckdb::Identifier> name) {
  auto lock = LockContext();
  const auto query = statement->query;
  try {
    return PrepareInternal(lock, std::move(statement), types, name);
  } catch (const std::exception& ex) {
    return std::make_unique<duckdb::PreparedStatement>(Failed(ex, query));
  }
}

std::unique_ptr<duckdb::PreparedStatement> ConnectionContext::Prepare(
  std::string_view query, ParameterTypes types) {
  auto lock = LockContext();
  try {
    InitialCleanup(lock);
    return PrepareInternal(lock, ParseStatement(query), types, nullptr);
  } catch (const std::exception& ex) {
    return std::make_unique<duckdb::PreparedStatement>(Failed(ex, query));
  }
}

std::shared_ptr<duckdb::PreparedStatementEntry>
ConnectionContext::RegisterPreparedStatement(
  const duckdb::Identifier& name,
  std::unique_ptr<duckdb::SQLStatement> statement) {
  auto lock = LockContext();
  return AddUnplanned(name, std::move(statement));
}

void ConnectionContext::RemovePreparedStatement(std::string_view name) {
  auto lock = LockContext();
  prepared_statements.erase(name);
}

bool ConnectionContext::IsCurrent(
  std::string_view handle,
  const std::shared_ptr<duckdb::PreparedStatementData>& plan) {
  const auto entry = prepared_statements.find(handle);
  if (entry == prepared_statements.end() || entry->second->plan != plan ||
      plan->properties.executes_prepared_statement) {
    return false;
  }
  if (!plan->uses || _session->Aborted()) {
    return true;
  }
  bool current = false;
  RunFunctionInTransaction([&] { current = plan->IsCurrent(*this); });
  return current;
}

void ConnectionContext::OutdatePlan() noexcept {
  const auto* plan = _active_query ? _active_query->prepared.get() : nullptr;
  while (plan) {
    if (plan->uses) {
      plan->uses->Outdate();
    }
    const auto* root =
      plan->physical_plan ? &plan->physical_plan->Root() : nullptr;
    plan =
      root && root->type == duckdb::PhysicalOperatorType::EXECUTE
        ? irs::utils::downCast<duckdb::PhysicalExecute>(*root).prepared.get()
        : nullptr;
  }
}

std::shared_ptr<catalog::PlanUses> ConnectionContext::SwapUses(
  std::shared_ptr<catalog::PlanUses> uses) noexcept {
  _uses.swap(uses);
  RecordReads(_uses.get());
  return uses;
}

}  // namespace sdb
