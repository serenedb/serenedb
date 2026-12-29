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

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/parser/sql_statement.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement.hpp"

namespace duckdb {
namespace {

bool HasNamedParameters(const PreparedStatementData& data) {
  return data.unbound_statement &&
         !data.unbound_statement->named_param_map.empty();
}

void VerifyParameters(const PreparedStatementData& data, ClientContext& context,
                      const identifier_map_t<BoundParameterData>& values) {
  if (HasNamedParameters(data)) {
    PreparedStatement::VerifyParameters(
      values, data.unbound_statement->named_param_map, &context);
    return;
  }
  identifier_map_t<idx_t> expected;
  for (const auto& entry : data.value_map) {
    expected.emplace(entry.first, expected.size());
  }
  PreparedStatement::VerifyParameters(values, expected);
}

bool FindUserVariable(const PreparedStatementData& data, ClientContext& context,
                      const Identifier& name, Value& value) {
  return HasNamedParameters(data) &&
         PreparedStatement::AllowsUserVariableFallback(name) &&
         context.config.GetUserVariable(name, value);
}

const Value* ArgumentOf(const PreparedStatementData& data,
                        ClientContext& context,
                        const identifier_map_t<BoundParameterData>& values,
                        const Identifier& name, Value& variable) {
  const auto given = values.find(name);
  if (given != values.end()) {
    return &given->second.GetValue();
  }
  return FindUserVariable(data, context, name, variable) ? &variable : nullptr;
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

void PreparedStatementData::PopulateMissingParameterValues(
  ClientContext& context, identifier_map_t<BoundParameterData>& values) const {
  VerifyParameters(*this, context, values);
  if (!HasNamedParameters(*this)) {
    return;
  }
  for (const auto& [name, position] : unbound_statement->named_param_map) {
    Value value;
    if (!values.contains(name) &&
        FindUserVariable(*this, context, name, value)) {
      values.emplace(name, std::move(value));
    }
  }
}

bool PreparedStatementData::NeedsValues() const {
  return properties.always_require_rebind ||
         properties.executes_prepared_statement ||
         !properties.bound_all_parameters;
}

bool PreparedStatementData::RequireRebind(
  ClientContext& context,
  const identifier_map_t<BoundParameterData>& values) const {
  D_ASSERT(unbound_statement);
  VerifyParameters(*this, context, values);
  if (NeedsValues()) {
    return true;
  }
  return absl::c_any_of(value_map, [&](const auto& entry) {
    const auto& [name, parameter] = entry;
    Value variable;
    const auto* value = ArgumentOf(*this, context, values, name, variable);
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
  ClientContext& context, const identifier_map_t<BoundParameterData>& values) {
  D_ASSERT(!unbound_statement || unbound_statement->named_param_map.size() ==
                                   properties.parameter_count);
  if (unbound_statement || !value_map.empty()) {
    VerifyParameters(*this, context, values);
  }
  for (const auto& [name, parameter] : value_map) {
    Value variable;
    const auto* value = ArgumentOf(*this, context, values, name, variable);
    if (!value) {
      PreparedStatement::ThrowMissing({{.name = name}});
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
