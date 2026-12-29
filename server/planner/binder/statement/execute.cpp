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

#include "server/parser/statement/execute.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <functional>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/operator/execute.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/planner.hpp"
#include "server/planner/planning_reads.hpp"
#include "server/planner/routine.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/planned_ahead.hpp"
#include "server/session/prepared_statement.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {
namespace {

using Arguments = identifier_map_t<BoundParameterData>;

struct RefusedArgument {
  Identifier name;
  LogicalType wanted;
  ErrorData error;
  bool has_cast;
};

bool AreNumbered(const identifier_map_t<idx_t>& parameters) {
  return absl::c_all_of(parameters, [](const auto& parameter) {
    return absl::c_all_of(parameter.first.GetIdentifierName(),
                          absl::ascii_isdigit);
  });
}

bool FixesResultTypes(const PreparedStatementData& prepared,
                      const Arguments& arguments) {
  return prepared.properties.bound_all_parameters &&
         absl::c_all_of(prepared.value_map, [&](const auto& parameter) {
           const auto given = arguments.find(parameter.first);
           return given == arguments.end() ||
                  IsSameForClient(given->second.GetValue().type(),
                                  parameter.second->return_type);
         });
}

bool HasNewFields(const PreparedStatementData& prepared,
                  const Arguments& arguments) {
  return !prepared.NeedsValues() &&
         absl::c_any_of(prepared.value_map, [&](const auto& parameter) {
           const auto given = arguments.find(parameter.first);
           if (given == arguments.end()) {
             return false;
           }
           const auto& type = given->second.GetValue().type();
           const auto& known = parameter.second->return_type;
           return type != known && IsSameForClient(type, known);
         });
}

bool HaveSameColumns(const PreparedStatementData& before,
                     const PreparedStatementData& after, auto is_same) {
  const auto returns_rows = [](const PreparedStatementData& statement) {
    return statement.properties.return_type ==
           StatementReturnType::QUERY_RESULT;
  };
  return (!returns_rows(before) && !returns_rows(after)) ||
         absl::c_equal(before.types, after.types, is_same);
}

BoundParameterData Evaluate(Binder& binder,
                            std::unique_ptr<ParsedExpression>& argument) {
  const bool is_literal =
    argument->GetExpressionType() == ExpressionType::VALUE_CONSTANT;
  ConstantBinder constant{binder, binder.context, "EXECUTE statement"};
  const auto bound = constant.Bind(argument);
  if (!is_literal) {
    auto value =
      ExpressionExecutor::EvaluateScalar(binder.context, *bound, true);
    auto type = value.type();
    return {std::move(value), std::move(type)};
  }
  auto& literal = downCast<BoundConstantExpression>(*bound);
  const auto& type = literal.GetReturnType();
  auto known = [&] -> LogicalType {
    if (type.id() == LogicalTypeId::VARCHAR &&
        StringType::GetCollation(type).empty()) {
      return LogicalTypeId::STRING_LITERAL;
    }
    return type.IsIntegral() ? LogicalType::INTEGER_LITERAL(literal.GetValue())
                             : literal.GetValue().type();
  }();
  return {literal.TakeValue(), std::move(known)};
}

bool KeepsItsType(const LogicalType& parameter) {
  return parameter.id() == LogicalTypeId::VARCHAR ||
         parameter.id() == LogicalTypeId::DECIMAL;
}

bool IsAssigned(const LogicalType& from, const LogicalType& to) {
  if (from.id() == LogicalTypeId::LIST && to.id() == LogicalTypeId::LIST) {
    return IsAssigned(ListType::GetChildType(from), ListType::GetChildType(to));
  }
  return (from.IsNumeric() && to.IsNumeric()) ||
         (from.IsTemporal() && to.IsTemporal()) ||
         CastFunctionSet::Get().ImplicitCastCost(from, to) >= 0;
}

size_t CountFailingCasts(LogicalOperator& plan) {
  size_t count = 0;
  for (const auto& child : plan.children) {
    count += CountFailingCasts(*child);
  }
  LogicalOperatorVisitor::EnumerateExpressions(
    plan, [&](std::unique_ptr<Expression>* root) {
      ExpressionIterator::EnumerateExpression(
        *root, [&](std::unique_ptr<Expression>& expression) {
          count += BoundCastExpression::IsCast(*expression) &&
                   BoundCastExpression::GetBoundCast(
                     downCast<BoundFunctionExpression>(*expression))
                     .IsNullCast();
        });
    });
  return count;
}

void Convert(Binder& binder, const Identifier& name, LogicalType type,
             bool is_declared, QueryLocation location,
             BoundParameterData& argument) {
  const auto& value = argument.GetValue();
  if (value.type() == type) {
    argument.return_type = std::move(type);
    return;
  }
  if (value.type().id() == LogicalTypeId::SQLNULL) {
    argument = {Value{type}, type};
    return;
  }
  const bool is_text =
    argument.return_type.id() == LogicalTypeId::STRING_LITERAL;
  if (!CastFunctionSet::Get().HasCast(binder.context, value.type(), type) ||
      !(is_declared || is_text || IsAssigned(value.type(), type))) {
    const auto& names = binder.GetLookup();
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("parameter $", name.GetIdentifierName(), " of type ",
              sdb::catalog::TypeName(names, value.type()),
              " cannot be coerced to the expected type ",
              sdb::catalog::TypeName(names, type)),
      ERR_HINT("You will need to rewrite or cast the expression."),
      CURSOR_POS(location.CursorPosition()));
  }
  const auto cast = BoundCastExpression::AddCastToType(
    binder, std::make_unique<BoundConstantExpression>(value), type);
  argument = {ExpressionExecutor::EvaluateScalar(binder.context, *cast),
              std::move(type)};
}

bool RunsAsPlanned(StatementType type) {
  switch (type) {
    case StatementType::SELECT_STATEMENT:
    case StatementType::INSERT_STATEMENT:
    case StatementType::UPDATE_STATEMENT:
    case StatementType::DELETE_STATEMENT:
    case StatementType::MERGE_INTO_STATEMENT:
    case StatementType::COPY_STATEMENT:
      return true;
    default:
      return false;
  }
}

}  // namespace

BoundStatement Binder::Bind(ExecuteStatement& statement) {
  const auto& known = sdb::ConnectionContext::Get(context).prepared_statements;
  const auto found = known.find(statement.name);
  if (found == known.end()) {
    sdb::ConnectionContext::ThrowPreparedMissing(statement.name);
  }
  const auto entry = found->second;
  const auto stored = entry->plan;
  if (stored->unbound_statement->type == StatementType::INVALID_STATEMENT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot execute prepared statement \"",
                            statement.name, "\" with EXECUTE"),
                    ERR_DETAIL("Only the protocol that prepared it can run "
                               "it."));
  }
  const auto& parameters = stored->unbound_statement->named_param_map;
  auto arguments = std::move(statement.bound_values);
  const auto given = arguments.size() + statement.named_values.size();
  if (given != parameters.size() && AreNumbered(parameters)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("wrong number of parameters for prepared statement \"",
              statement.name, "\""),
      ERR_DETAIL("Expected ", parameters.size(), " parameters but got ", given,
                 "."));
  }
  if (arguments.empty()) {
    PreparedStatement::VerifyParameters(statement.named_values, parameters,
                                        &context);
  } else {
    PreparedStatement::VerifyParameters(arguments, parameters, &context);
  }
  std::vector<RefusedArgument> refused;
  const auto convert = [&](const Identifier& name, QueryLocation location,
                           BoundParameterData& argument) {
    const auto& declared = stored->parameter_type_hints;
    if (const auto known = declared.find(name); known != declared.end()) {
      auto type = CurrentType(*this, known->second);
      if (argument.return_type != type) {
        Convert(*this, name, std::move(type), true, location, argument);
      }
      return;
    }
    const auto inferred = stored->value_map.find(name);
    if (inferred == stored->value_map.end()) {
      return;
    }
    const auto type = CurrentType(*this, inferred->second->return_type);
    if (argument.return_type == type || KeepsItsType(type)) {
      return;
    }
    try {
      Convert(*this, name, WithoutModifiers(type), false, location, argument);
    } catch (const std::exception& ex) {
      refused.emplace_back(name, type, ErrorData{ex},
                           CastFunctionSet::Get().HasCast(
                             context, argument.GetValue().type(), type));
    }
  };
  for (auto& [name, argument] : arguments) {
    convert(name, {}, argument);
  }
  const auto values = CreateBinder(context);
  for (auto& [name, expression] : statement.named_values) {
    const auto location = expression->GetQueryLocation();
    auto argument = Evaluate(*values, expression);
    convert(name, location, argument);
    arguments.insert_or_assign(name, std::move(argument));
  }
  stored->PopulateMissingParameterValues(context, arguments);

  auto prepared = stored;
  const auto ahead =
    sdb::ConnectionContext::Get(context).TakePlannedAhead(*stored);
  auto plan = ahead ? std::move(ahead->plan) : nullptr;
  auto reads = ahead ? std::move(ahead->reads) : nullptr;
  const auto plan_again = [&](const Arguments* given, bool keep) {
    Planner planner{context};
    if (reads) {
      if (auto replaced = std::move(plan)) {
        reads->TakeScans(replaced);
      }
      reads->next = 0;
      planner.binder->UseReads(std::move(reads));
    }
    if (given) {
      planner.parameter_data = *given;
    }
    planner.parameter_type_hints = stored->parameter_type_hints;
    auto planned =
      planner.PrepareSQLStatement(stored->unbound_statement->Copy(), keep);
    reads = planner.binder->TakeReads();
    if (!given && !planned->properties.bound_all_parameters) {
      return false;
    }
    prepared = std::move(planned);
    plan = std::move(planner.plan);
    TakeTables(*planner.binder);
    return true;
  };
  const auto has_other_columns = [&] {
    return !HaveSameColumns(*stored, *prepared, std::equal_to{}) &&
           (stored->IsCurrent(context) ||
            !HaveSameColumns(*stored, *prepared, IsSameForClient));
  };
  const auto changes_result = [&] {
    return has_other_columns() && FixesResultTypes(*stored, arguments);
  };
  const bool runs_as_planned =
    plan && arguments.empty() && RunsAsPlanned(stored->statement_type);
  if (runs_as_planned) {
    TakeTables(*ahead->binder);
  }
  bool is_custom =
    !runs_as_planned && stored->RequireRebind(context, arguments);
  bool replaces_plan = false;
  if ((!is_custom || HasNewFields(*stored, arguments)) &&
      !stored->IsCurrent(context)) {
    replaces_plan =
      plan_again(nullptr, true) && !prepared->RequireRebind(context, arguments);
    is_custom = !replaces_plan;
  }
  if (is_custom) {
    const auto lacks_cast = absl::c_find_if(
      refused,
      [](const RefusedArgument& argument) { return !argument.has_cast; });
    auto failing_casts = std::numeric_limits<size_t>::max();
    try {
      if (lacks_cast != refused.end() && plan_again(nullptr, false)) {
        failing_casts = CountFailingCasts(*plan);
      }
      plan_again(&arguments, false);
    } catch (const std::exception&) {
      if (!refused.empty()) {
        refused.front().error.Throw();
      }
      throw;
    }
    if (lacks_cast != refused.end() &&
        CountFailingCasts(*plan) > failing_casts) {
      lacks_cast->error.Throw();
    }
    for (const auto& argument : refused) {
      const auto parameter = prepared->value_map.find(argument.name);
      const bool is_wanted_still =
        parameter != prepared->value_map.end() &&
        parameter->second->return_type == argument.wanted;
      if (is_wanted_still ||
          (stored->properties.bound_all_parameters && has_other_columns())) {
        argument.error.Throw();
      }
    }
    if (changes_result()) {
      plan_again(nullptr, false);
    }
    SDB_ASSERT(prepared->properties.bound_all_parameters);
  }
  if (changes_result()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cached plan must not change result type"));
  }

  auto& properties = GetStatementProperties();
  properties = prepared->properties;
  properties.parameter_count = statement.named_param_map.size();
  properties.executes_prepared_statement = true;
  prepared->Bind(context, arguments);
  UseReads(std::move(reads));

  BoundStatement result{
    .types = prepared->types,
    .names = prepared->names,
  };
  auto execute = std::make_unique<LogicalExecute>(std::move(prepared));
  execute->statement = entry;
  execute->custom_plan = static_cast<bool>(plan);
  execute->replaces_plan = replaces_plan;
  if (plan) {
    execute->children.push_back(std::move(plan));
  }
  result.plan = std::move(execute);
  return result;
}

}  // namespace duckdb
