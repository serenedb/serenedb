////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/helper/physical_set.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/operator/logical_reset.hpp"
#include "iresearch/planner/operator/logical_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static void CheckSetAccess(ClientContext& context,
                           const sdb::catalog::RoleAccess& role,
                           std::string_view name, SetScope scope,
                           std::string_view statement) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    return;
  }
  const auto changed = Settings::ScopeOf(*option, name, scope);
  if (!Settings::MayChange(role, option->access, changed)) {
    PhysicalSet::WarnOutsideTransaction(context, scope, statement);
    Settings::CheckChange(role, name, option->access, changed);
  }
}

BoundStatement Binder::Bind(SetVariableStatement& stmt) {
  BoundStatement result;
  result.types = {LogicalType::BOOLEAN};
  result.names = {"Success"};

  // evaluate the scalar value
  Value value;
  std::unique_ptr<LogicalOperator> op;
  if (stmt.scope != SetScope::VARIABLE) {
    CheckSetAccess(context, CheckAs(), stmt.name, stmt.scope, "SET LOCAL");
    ConstantBinder default_binder(*this, context, "SET value");
    auto bound_value = default_binder.Bind(stmt.value);
    if (bound_value->HasParameter()) {
      throw NotImplementedException("SET statements cannot have parameters");
    }
    value = ExpressionExecutor::EvaluateScalar(context, *bound_value, true);
  } else {
    auto select_node = std::make_unique<SelectNode>();
    select_node->select_list.push_back(std::move(stmt.value));
    select_node->from_table = std::make_unique<EmptyTableRef>();
    auto bound_select = Bind(*select_node);
    if (bound_select.types.size() > 1) {
      throw BinderException("SET variable expected a single input");
    }
    op = std::move(bound_select.plan);
  }
  absl::InlinedVector<SettingValue, 1> values;
  values.emplace_back(stmt.name, std::move(value));
  result.plan =
    std::make_unique<LogicalSet>(std::move(values), stmt.scope, "SET LOCAL");
  if (op) {
    result.plan->children.push_back(std::move(op));
  }
  auto& properties = GetStatementProperties();
  properties.return_type = StatementReturnType::NOTHING;
  return result;
}

BoundStatement Binder::Bind(SetTransactionStatement& statement) {
  const bool is_default = statement.scope != SetScope::LOCAL;
  const auto& modes = statement.modes;
  absl::InlinedVector<SettingValue, 1> values;
  if (modes.isolation_level !=
      TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION) {
    values.emplace_back(is_default ? DefaultTransactionIsolationSetting::Name
                                   : TransactionIsolationSetting::Name,
                        Value{magic_enum::enum_name(modes.isolation_level)});
  }
  if (modes.modifier != TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER) {
    values.emplace_back(
      is_default ? DefaultTransactionReadOnlySetting::Name
                 : TransactionReadOnlySetting::Name,
      Value::BOOLEAN(modes.modifier ==
                     TransactionModifierType::TRANSACTION_READ_ONLY));
  }
  if (modes.deferrable) {
    values.emplace_back(is_default ? DefaultTransactionDeferrableSetting::Name
                                   : TransactionDeferrableSetting::Name,
                        Value::BOOLEAN(*modes.deferrable));
  }
  GetStatementProperties().return_type = StatementReturnType::NOTHING;
  return {
    .plan = std::make_unique<LogicalSet>(std::move(values), statement.scope,
                                         "SET TRANSACTION"),
    .types = {LogicalType::BOOLEAN},
    .names = {"Success"},
  };
}

BoundStatement Binder::Bind(ResetVariableStatement& stmt) {
  BoundStatement result;
  result.types = {LogicalType::BOOLEAN};
  result.names = {"Success"};

  const std::string_view statement =
    stmt.set_type == SetType::RESET ? "RESET LOCAL" : "SET LOCAL";
  if (stmt.scope != SetScope::VARIABLE && !stmt.name.empty()) {
    CheckSetAccess(context, CheckAs(), stmt.name, stmt.scope, statement);
  }
  result.plan =
    std::make_unique<LogicalReset>(stmt.name, stmt.scope, statement);

  auto& properties = GetStatementProperties();
  properties.return_type = StatementReturnType::NOTHING;
  return result;
}

BoundStatement Binder::Bind(SetStatement& stmt) {
  switch (stmt.set_type) {
    case SetType::SET: {
      auto& set_stmt = downCast<SetVariableStatement>(stmt);
      return Bind(set_stmt);
    }
    case SetType::TRANSACTION:
      return Bind(downCast<SetTransactionStatement>(stmt));
    case SetType::RESET:
    case SetType::TO_DEFAULT: {
      auto& set_stmt = downCast<ResetVariableStatement>(stmt);
      return Bind(set_stmt);
    }
    default:
      throw NotImplementedException("Type not implemented for SetType");
  }
}

}  // namespace duckdb
