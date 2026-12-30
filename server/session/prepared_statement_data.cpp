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

#include "server/session/prepared_statement_data.hpp"

#include <absl/algorithm/container.h>

#include <optional>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement.hpp"

namespace duckdb {
namespace {

void VerifyImplicitParameters(
  const PreparedStatementData& data,
  const identifier_map_t<BoundParameterData>& values) {
  SDB_ASSERT(data.unbound_statement);
  if (!data.value_map.empty() &&
      data.unbound_statement->named_param_map.empty()) {
    PreparedStatement::VerifyParameters(values, data.value_map);
  }
}

const Value* UserVariable(const ClientContext& context,
                          const Identifier& name) {
  if (!PreparedStatement::AllowsUserVariableFallback(name)) {
    return nullptr;
  }
  const auto& variables = context.config.user_variables;
  const auto entry = variables.find(name);
  return entry == variables.end() ? nullptr : &entry->second;
}

LogicalType WithoutFields(const LogicalType& type) {
  return TypeVisitor::Replace(
    type, [](const LogicalType& part) -> std::optional<LogicalType> {
      if (!StructType::IsStruct(part)) {
        return std::nullopt;
      }
      return LogicalType::STRUCT({}).WithOid(part.Oid(), part.Name(),
                                             part.ArrayOid());
    });
}

}  // namespace

bool IsSameForClient(const LogicalType& before, const LogicalType& after) {
  return before == after || WithoutFields(before) == WithoutFields(after);
}

PreparedStatementData::PreparedStatementData(StatementType type)
  : statement_type{type} {}

PreparedStatementData::~PreparedStatementData() = default;

PreparedStatementEntry::PreparedStatementEntry(
  std::shared_ptr<PreparedStatementData> plan_p)
  : plan{std::move(plan_p)}, prepare_time{Timestamp::GetCurrentTimestamp()} {
  D_ASSERT(plan);
}

void PreparedStatementEntry::Replan(
  std::shared_ptr<PreparedStatementData> replanned) {
  plan = std::move(replanned);
  unexecuted_replan = true;
}

void PreparedStatementEntry::MakeCustomPlanOf(
  std::shared_ptr<PreparedStatementEntry> statement) {
  statement->unexecuted_replan = true;
  custom_plan_of = std::move(statement);
}

void PreparedStatementEntry::CountExecution(bool planned) {
  auto& statement = custom_plan_of ? *custom_plan_of : *this;
  if (planned || statement.unexecuted_replan) {
    ++statement.custom_plans;
  } else {
    ++statement.generic_plans;
  }
  statement.unexecuted_replan = false;
}

bool PreparedStatementData::NeedsValues() const {
  return properties.always_require_rebind ||
         properties.executes_prepared_statement ||
         !properties.bound_all_parameters;
}

bool PreparedStatementData::RequireRebind(
  const ClientContext& context,
  const identifier_map_t<BoundParameterData>& values) const {
  VerifyImplicitParameters(*this, values);
  if (NeedsValues()) {
    return true;
  }
  return absl::c_any_of(value_map, [&](const auto& entry) {
    const auto& [name, parameter] = entry;
    const auto given = values.find(name);
    const auto* value = given == values.end() ? UserVariable(context, name)
                                              : &given->second.GetValue();
    return !value || value->type() != parameter->return_type;
  });
}

bool PreparedStatementData::IsCurrent(ClientContext& context) const {
  D_ASSERT(uses);
  return uses->Holds(context);
}

std::shared_ptr<PlanningReads> PreparedStatementData::TakeReads(
  ClientContext& context) {
  auto taken = std::move(reads);
  if (!taken) {
    return nullptr;
  }
  const auto& transaction = sdb::ConnectionContext::Get(context).Transaction();
  const bool follows = taken->transaction == transaction.Id() &&
                       taken->statement + 1 == transaction.Statements();
  if (!follows || !IsCurrent(context)) {
    return nullptr;
  }
  return taken;
}

void PreparedStatementData::Bind(
  const ClientContext& context, identifier_map_t<BoundParameterData>&& values) {
  VerifyImplicitParameters(*this, values);
  SDB_ASSERT(unbound_statement->named_param_map.size() ==
             properties.parameter_count);
  for (const auto& [name, parameter] : value_map) {
    const auto given = values.find(name);
    const auto* value = given == values.end() ? UserVariable(context, name)
                                              : &given->second.GetValue();
    if (!value) {
      PreparedStatement::ThrowMissing({{.name = name}});
    }
    if (value->type() == parameter->return_type) {
      parameter->SetValue(given == values.end() ? *value
                                                : given->second.TakeValue());
      continue;
    }
    auto cast = value->DefaultTryCastAs(parameter->return_type);
    if (!cast) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("Type mismatch for binding parameter with identifier ", name,
                ", expected type ", parameter->return_type.ToString(),
                " but got type ", value->type().ToString()));
    }
    parameter->SetValue(std::move(*cast));
  }
}

bool PreparedStatementData::TryGetType(const Identifier& identifier,
                                       LogicalType& result) const {
  const auto entry = value_map.find(identifier);
  if (entry == value_map.end()) {
    return false;
  }
  result = entry->second->return_type.id() != LogicalTypeId::INVALID
             ? entry->second->return_type
             : entry->second->GetValue().type();
  return true;
}

}  // namespace duckdb
