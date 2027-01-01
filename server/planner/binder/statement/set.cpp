////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/command/set.hpp"

#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/set.hpp"
#include "server/parser/statement/set_constraints.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/operator/reset.hpp"
#include "server/planner/operator/set.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/writes.hpp"

namespace duckdb {

static void CheckSetAccess(ClientContext& context,
                           const sdb::catalog::RoleAccess& role,
                           std::string_view name, SetScope scope,
                           std::string_view statement) {
  const auto* option = RuntimeConfig::GetOptionByName(name);
  if (!option) {
    return;
  }
  const auto changed = sdb::SessionSettings::ScopeOf(*option, name, scope);
  if (!sdb::SessionSettings::MayChange(role, option->access, changed)) {
    PhysicalSet::WarnOutsideTransaction(context, scope, statement);
    sdb::SessionSettings::CheckChange(role, name, option->access, changed);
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
    ConstantBinder default_binder(*this, context, "SET value",
                                  ERRCODE_SYNTAX_ERROR, ERRCODE_SYNTAX_ERROR);
    auto bound_value = default_binder.Bind(stmt.value);
    if (bound_value->HasParameter()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("SET statements cannot have parameters"));
    }
    value = ExpressionExecutor::EvaluateScalar(context, *bound_value, true);
  } else {
    auto select_node = std::make_unique<SelectNode>();
    select_node->select_list.push_back(std::move(stmt.value));
    select_node->from_table = std::make_unique<EmptyTableRef>();
    auto bound_select = Bind(*select_node);
    if (bound_select.types.size() > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("SET variable expected a single input"));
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Type not implemented for SetType"));
  }
}

BoundStatement Binder::Bind(SetConstraintsStatement& stmt) {
  static constexpr std::string_view kStatement = "SET CONSTRAINTS";
  return BindRun(
    *this, kStatement,
    [names = stmt.names, deferred = stmt.deferred,
     scope = GetRunScope()](ClientContext& context) {
      PhysicalSet::WarnOutsideTransaction(context, SetScope::LOCAL, kStatement);
      auto& writes =
        sdb::ConnectionContext::Get(context).Transaction().Writes();
      if (names.empty()) {
        writes.SetAllConstraints(context, deferred);
        return;
      }
      const auto lookup = sdb::catalog::RunLookup(context, scope.get());
      std::vector<sdb::catalog::Oid> constraints;
      for (const auto& name : names) {
        for (const auto* found : lookup.GetConstraints({.name = name})) {
          if (found->IsDeferrable()) {
            constraints.push_back(found->oid);
          } else if (deferred) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
              ERR_MSG("constraint \"", found->name, "\" is not deferrable"));
          }
        }
      }
      writes.SetConstraints(context, constraints, deferred);
    });
}

}  // namespace duckdb
