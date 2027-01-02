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

#include "server/optimizer/statistics/expression/derived.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/function/scalar_function.hpp"
#include "server/optimizer/statistics_propagator.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

DerivedStatistics::Kind DerivedStatistics::KindOf(const Expression& expr,
                                                  idx_t column_count) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
      if (downCast<BoundReferenceExpression>(expr).Index() >= column_count) {
        return Kind::Unknown;
      }
      return TypeVisitor::Contains(expr.GetReturnType(), LogicalTypeId::ENUM)
               ? Kind::EnumColumn
               : Kind::Column;
    case ExpressionClass::BOUND_CONSTANT:
      return Kind::Constant;
    case ExpressionClass::BOUND_FUNCTION: {
      auto& func = downCast<BoundFunctionExpression>(expr);
      if (func.Function().GetName() == InvokeFun::Name) {
        return Kind::Invoke;
      }
      if (ExpressionBarrier::IsBarrier(func)) {
        return Kind::Barrier;
      }
      if (BoundCastExpression::IsCast(func)) {
        return Kind::Cast;
      }
      idx_t field;
      if (!func.GetChildren().empty() &&
          TryGetStructExtractChildIndex(func, field)) {
        return Kind::Field;
      }
      return func.Function().HasStatisticsCallback() ||
                 func.Function().GetStability() == FunctionStability::CONSISTENT
               ? Kind::Function
               : Kind::Unknown;
    }
    case ExpressionClass::BOUND_CASE:
      return Kind::Case;
    case ExpressionClass::BOUND_OPERATOR:
      return expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE
               ? Kind::Coalesce
               : Kind::Unknown;
    default:
      return Kind::Unknown;
  }
}

DerivedStatistics::DerivedStatistics(const Expression& expr, idx_t column_count)
  : _expr{expr}, _kind{KindOf(expr, column_count)} {
  switch (_kind) {
    case Kind::Unknown:
    case Kind::Constant:
      break;
    case Kind::Column:
    case Kind::EnumColumn:
      _index = downCast<BoundReferenceExpression>(expr).Index();
      break;
    case Kind::Field:
      TryGetStructExtractChildIndex(downCast<BoundFunctionExpression>(expr),
                                    _index);
      [[fallthrough]];
    case Kind::Barrier:
    case Kind::Cast:
      _children.emplace_back(
        *downCast<BoundFunctionExpression>(expr).GetChildren()[0],
        column_count);
      break;
    case Kind::Invoke: {
      auto& arguments = downCast<BoundFunctionExpression>(expr).GetChildren();
      auto& lambda = downCast<BoundLambdaExpression>(*arguments[0]);
      const auto parameter_count = lambda.ParameterCount();
      _children.reserve(arguments.size());
      for (idx_t column = 0; column + 1 < arguments.size(); column++) {
        _children.emplace_back(
          *arguments[column < parameter_count ? parameter_count - column
                                              : column + 1],
          column_count);
      }
      _children.emplace_back(*lambda.LambdaExpr(), arguments.size() - 1);
      break;
    }
    case Kind::Function: {
      auto& arguments = downCast<BoundFunctionExpression>(expr).GetChildren();
      _children.reserve(arguments.size());
      for (auto& argument : arguments) {
        _children.emplace_back(*argument, column_count);
      }
      break;
    }
    case Kind::Case: {
      auto& case_expr = downCast<BoundCaseExpression>(expr);
      _children.reserve(case_expr.CaseChecks().size() + 1);
      _children.emplace_back(case_expr.Else(), column_count);
      for (auto& check : case_expr.CaseChecks()) {
        _children.emplace_back(*check.then_expr, column_count);
      }
      break;
    }
    case Kind::Coalesce: {
      auto& alternatives =
        downCast<BoundOperatorExpression>(expr).GetChildren();
      _children.reserve(alternatives.size());
      for (auto& alternative : alternatives) {
        _children.emplace_back(*alternative, column_count);
      }
      break;
    }
  }
}

bool DerivedStatistics::CanDerive() const {
  switch (_kind) {
    case Kind::Unknown:
      return false;
    case Kind::Column:
    case Kind::EnumColumn:
    case Kind::Constant:
      return true;
    case Kind::Invoke:
      return _children.back().CanDerive();
    case Kind::Coalesce:
      return !_children.empty() && _children.front().CanDerive();
    case Kind::Barrier:
    case Kind::Cast:
    case Kind::Field:
    case Kind::Function:
    case Kind::Case:
      return absl::c_all_of(_children, [](const DerivedStatistics& child) {
        return child.CanDerive();
      });
  }
  SDB_UNREACHABLE();
}

optional_ptr<const BaseStatistics> DerivedStatistics::Derive(
  optional_ptr<ClientContext> context,
  std::span<const BaseStatistics> columns) {
  switch (_kind) {
    case Kind::Unknown:
      return nullptr;
    case Kind::Column:
      SDB_ASSERT(_index < columns.size());
      return &columns[_index];
    case Kind::EnumColumn:
      SDB_ASSERT(_index < columns.size());
      return DeriveEnumColumn(columns[_index]);
    case Kind::Constant:
      if (!_result) {
        auto& constant = downCast<BoundConstantExpression>(_expr).GetValue();
        _result = BaseStatistics::FromConstant(constant).ToUnique();
      }
      return _result.get();
    case Kind::Barrier:
      // the barrier returns its argument unchanged
      return _children[0].Derive(context, columns);
    case Kind::Cast:
      return DeriveCast(context, columns);
    case Kind::Field:
      return DeriveField(context, columns);
    case Kind::Invoke:
      return DeriveInvoke(context, columns);
    case Kind::Function:
      if (!context) {
        return nullptr;
      }
      return DeriveFunction(*context, columns);
    case Kind::Case:
    case Kind::Coalesce:
      return MergeChildren(context, columns);
  }
  SDB_UNREACHABLE();
}

// The names of the labels can have changed since the column was written.
optional_ptr<const BaseStatistics> DerivedStatistics::DeriveEnumColumn(
  const BaseStatistics& column) {
  const auto& type = _expr.GetReturnType();
  if (column.GetType() != type) {
    return column;
  }
  _result = column.ToUnique();
  _result->TakeType(type);
  return _result.get();
}

optional_ptr<const BaseStatistics> DerivedStatistics::DeriveCast(
  optional_ptr<ClientContext> context,
  std::span<const BaseStatistics> columns) {
  const auto child = _children[0].Derive(context, columns);
  if (!child) {
    return nullptr;
  }
  _result =
    BoundCastExpression::PropagateStatistics(RewritableCopy(), *child, context);
  if (!_result && context) {
    _result = StatisticsPropagator::PropagateConstantInputs(
      *context, downCast<BoundFunctionExpression>(_expr), {child.get(), 1});
  }
  return _result.get();
}

optional_ptr<const BaseStatistics> DerivedStatistics::DeriveField(
  optional_ptr<ClientContext> context,
  std::span<const BaseStatistics> columns) {
  const auto child = _children[0].Derive(context, columns);
  if (!child || child->GetStatsType() != StatisticsType::STRUCT_STATS) {
    return nullptr;
  }
  if (child->CanHaveNoNull()) {
    return StructStats::GetChildStats(*child, _index);
  }
  if (!_result) {
    _result =
      BaseStatistics::FromConstant(Value(_expr.GetReturnType())).ToUnique();
  }
  return _result.get();
}

optional_ptr<const BaseStatistics> DerivedStatistics::DeriveInvoke(
  optional_ptr<ClientContext> context,
  std::span<const BaseStatistics> columns) {
  for (idx_t i = 0; i + 1 < _children.size(); i++) {
    auto& child = _children[i];
    const auto stats = child.Derive(context, columns);
    if (stats) {
      SetArgument(i, *stats);
    } else {
      SetArgument(i,
                  BaseStatistics::CreateUnknown(child._expr.GetReturnType()));
    }
  }
  return _children.back().Derive(context, _arguments);
}

optional_ptr<const BaseStatistics> DerivedStatistics::DeriveFunction(
  ClientContext& context, std::span<const BaseStatistics> columns) {
  for (idx_t i = 0; i < _children.size(); i++) {
    auto& child = _children[i];
    if (child._kind == Kind::Constant && i < _arguments.size()) {
      continue;
    }
    const auto stats = child.Derive(context, columns);
    if (!stats) {
      return nullptr;
    }
    SetArgument(i, *stats);
  }
  auto& func = downCast<BoundFunctionExpression>(_expr);
  _result =
    StatisticsPropagator::PropagateConstantInputs(context, func, _arguments);
  if (_result) {
    return _result.get();
  }
  if (func.Function().HasStatisticsCallback()) {
    _result = CallStatisticsCallback(context);
  } else {
    // No custom callback: fall back to the declared monotonicity
    // (ArgProperties) and derive output bounds by evaluating the function at
    // the corners of each argument's range. This lets a f(col) OP const
    // filter prune row groups via the zonemap of the base column.
    _result =
      StatisticsPropagator::PropagateMonotoneBounds(context, func, _arguments);
  }
  return _result.get();
}

optional_ptr<const BaseStatistics> DerivedStatistics::MergeChildren(
  optional_ptr<ClientContext> context,
  std::span<const BaseStatistics> columns) {
  for (idx_t i = 0; i < _children.size(); i++) {
    const auto stats = _children[i].Derive(context, columns);
    if (!stats) {
      return nullptr;
    }
    if (i != 0) {
      _result->Merge(*stats);
    } else if (_result && _result->GetType() == stats->GetType()) {
      _result->Copy(*stats);
    } else {
      _result = stats->ToUnique();
    }
    // COALESCE returns the first non-NULL child: merge the stats of every
    // reachable child, stopping at the first child that can never be NULL
    // since later children are unreachable
    if (_kind == Kind::Coalesce && !stats->CanHaveNull()) {
      // the result is NULL only if every considered child is NULL
      _result->Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
      break;
    }
  }
  return _result.get();
}

std::unique_ptr<BaseStatistics> DerivedStatistics::CallStatisticsCallback(
  ClientContext& context) {
  // Use copy to avoid expression rewritten
  auto& copy = RewritableCopy();
  std::unique_ptr<Expression> replacement;
  FunctionStatisticsInput input(copy, copy.BindInfo(), _arguments,
                                &replacement);
  auto stats =
    downCast<BoundFunctionExpression>(_expr).Function().GetStatisticsCallback()(
      context, input);
  if (replacement) {
    _rewritable.reset();
  }
  return stats;
}

void DerivedStatistics::SetArgument(idx_t position,
                                    const BaseStatistics& stats) {
  if (position == _arguments.size()) {
    _arguments.reserve(_children.size());
    _arguments.push_back(stats.Copy());
  } else if (_arguments[position].GetType() == stats.GetType()) {
    _arguments[position].Copy(stats);
  } else {
    _arguments[position] = stats.Copy();
  }
}

BoundFunctionExpression& DerivedStatistics::RewritableCopy() {
  if (!_rewritable) {
    _rewritable = _expr.Copy();
  }
  return downCast<BoundFunctionExpression>(*_rewritable);
}

}  // namespace duckdb
