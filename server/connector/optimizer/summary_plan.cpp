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

#include <algorithm>
#include <iresearch/main/builtins.hpp>
#include <iresearch/planner/column_binding_map.hpp>
#include <iresearch/planner/expression/bound_aggregate_expression.hpp>
#include <iresearch/planner/expression/bound_case_expression.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_aggregate.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <optional>
#include <span>
#include <vector>

#include "connector/optimizer/iresearch_plan_common.hpp"
#include "connector/optimizer/plan_index.hpp"

namespace sdb::optimizer {
namespace {

using Cast = duckdb::BoundCastExpression;
using ColumnRef = duckdb::BoundColumnRefExpression;

bool HidesErrors(const duckdb::Expression& expr) {
  using Case = duckdb::BoundCaseExpression;
  return (expr.GetExpressionClass() == Case::TYPE &&
          absl::c_any_of(
            irs::utils::downCast<Case>(expr).CaseChecks(),
            [](const auto& check) { return check.when_expr->CanThrow(); })) ||
         duckdb::ExpressionIterator::AnyChild(expr, HidesErrors);
}

struct Input {
  duckdb::ColumnBinding binding;
  const duckdb::Expression* computed = nullptr;
};

class Inputs {
 public:
  explicit Inputs(const PlanIndex& plan) : _plan{plan} {}

  void Add(const duckdb::Expression& expr) {
    _volatile |= expr.IsVolatile();
    _hides_errors |= sdb::optimizer::HidesErrors(expr);
    duckdb::ExpressionIterator::VisitExpression<ColumnRef>(
      expr, [&](const ColumnRef& ref) {
        const auto [binding, computed] = _plan.Walk(ref.Binding());
        if (!_seen.insert(binding).second) {
          return;
        }
        if (computed) {
          Add(*computed);
        }
        _all.push_back({binding, computed});
      });
  }
  std::span<const Input> All() const noexcept { return _all; }
  bool Volatile() const noexcept { return _volatile; }
  bool HidesErrors() const noexcept { return _hides_errors; }

 private:
  const PlanIndex& _plan;
  duckdb::column_binding_set_t _seen;
  std::vector<Input> _all;
  bool _volatile = false;
  bool _hides_errors = false;
};

using SkipsCast = bool (*)(const duckdb::LogicalType& from,
                           const duckdb::LogicalType& to);

bool KeepsValue(const duckdb::LogicalType& from,
                const duckdb::LogicalType& to) {
  return Cast::GetCastFidelity(from, to) == duckdb::CastFidelity::Value;
}

bool KeepsGroups(const duckdb::LogicalType& from,
                 const duckdb::LogicalType& to) {
  return Cast::GetCastFidelity(from, to) >= duckdb::CastFidelity::Distinctness;
}

const duckdb::Expression& WithoutCasts(const duckdb::Expression& expr,
                                       SkipsCast skips) {
  const auto* input = &expr;
  while (Cast::IsCast(*input)) {
    const auto& cast =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*input);
    if (Cast::IsTryCast(cast) ||
        !skips(Cast::SourceType(cast), Cast::TargetType(cast))) {
      break;
    }
    input = &Cast::Child(cast);
  }
  return *input;
}

const duckdb::Expression& InputOf(const PlanIndex& plan,
                                  const duckdb::Expression& expr,
                                  SkipsCast skips) {
  const auto* input = &WithoutCasts(expr, skips);
  while (input->GetExpressionClass() == ColumnRef::TYPE) {
    const auto [binding, computed] =
      plan.Walk(irs::utils::downCast<ColumnRef>(*input).Binding());
    const auto* below = computed ? &WithoutCasts(*computed, skips) : nullptr;
    if (below == computed) {
      break;
    }
    input = below;
  }
  return *input;
}

bool AsksOneColumn(const duckdb::Expression& expr) {
  const auto& aggregate =
    irs::utils::downCast<duckdb::BoundAggregateExpression>(expr);
  return aggregate.GetChildren().size() == 1 && !aggregate.IsDistinct() &&
         !aggregate.GetFilter() && !aggregate.GetOrderBys();
}

bool AsksBounds(const duckdb::BoundAggregateExpression& aggregate) {
  const auto name = aggregate.Function().GetPrimaryName();
  return name == "min" || name == "max";
}

std::optional<irs::Answer> AnswerOf(
  const duckdb::BoundAggregateExpression& aggregate,
  const irs::ScanColumn& output, const duckdb::LogicalType& type) {
  using enum irs::ColumnOutput;
  const auto name = aggregate.Function().GetPrimaryName();
  if (name == "count") {
    return irs::Answer{};
  }
  const bool length =
    output.Output() == ByteLength || output.Output() == CharLength;
  if (!length && output.Output() != Values) {
    return std::nullopt;
  }
  if (AsksBounds(aggregate) &&
      (length || type.IsNumeric() || type.IsTemporal() ||
       type == duckdb::LogicalType::VARCHAR)) {
    return irs::Answer{.bounds = true};
  }
  if ((name == "sum" || name == "sum_no_overflow" || name == "avg") &&
      duckdb::BaseStatistics::CanHaveSum(type) &&
      (length || type.InternalType() != duckdb::PhysicalType::VARCHAR) &&
      !aggregate.GetChildren()[0]->GetReturnType().IsFloating()) {
    return irs::Answer{.sum = true};
  }
  return std::nullopt;
}

void PushSummary(const duckdb::LogicalAggregate& aggregate) {
  if (absl::c_none_of(aggregate.expressions,
                      [](const auto& expr) { return AsksOneColumn(*expr); })) {
    return;
  }
  auto* source = aggregate.children[0].get();
  while (source->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION) {
    source = source->children[0].get();
  }
  auto* bind = SearchBindOf(*source);
  if (!bind || !bind->ReadsEveryRow() || bind->IsViewBacked() ||
      irs::utils::downCast<duckdb::LogicalGet>(*source)
        .extra_info.sample_options) {
    return;
  }
  const auto& get = irs::utils::downCast<duckdb::LogicalGet>(*source);
  const auto& columns = bind->columns;
  const auto none = columns.ids.size();
  const auto stored = [&](const duckdb::ColumnBinding& binding) {
    return StoredColumn(get, *bind, binding) ? PrimaryColumn(binding, get)
                                             : none;
  };

  const PlanIndex plan{*aggregate.children[0]};
  const auto asked = [&](const duckdb::BoundAggregateExpression& function) {
    const auto& input =
      InputOf(plan, *function.GetChildren()[0],
              AsksBounds(function) ? Cast::CastKeepsOrder : KeepsValue);
    if (input.GetExpressionClass() != ColumnRef::TYPE) {
      return none;
    }
    const auto [binding, computed] =
      plan.Walk(irs::utils::downCast<ColumnRef>(input).Binding());
    return computed ? none : stored(binding);
  };
  irs::SummaryScope summary;
  summary.columns.resize(columns.ids.size());
  const auto each_stored = [&](const Inputs& inputs, auto&& visit) {
    for (const auto& [binding, computed] : inputs.All()) {
      if (const auto column = computed ? none : stored(binding);
          column != none) {
        visit(summary.columns[column]);
      }
    }
  };
  Inputs aggregated{plan};
  Inputs read{plan};
  for (const auto& expr : aggregate.expressions) {
    aggregated.Add(*expr);
    const auto& function =
      irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr);
    const auto column = AsksOneColumn(function) ? asked(function) : none;
    const auto answer =
      column == none
        ? std::nullopt
        : AnswerOf(function, columns.Output(column), columns.types[column]);
    if (!answer) {
      read.Add(function);
      continue;
    }
    summary.columns[column].answer.sum |= answer->sum;
    summary.columns[column].answer.bounds |= answer->bounds;
  }
  for (const auto* op = aggregate.children[0].get(); op != source;
       op = op->children[0].get()) {
    for (const auto& expr : op->expressions) {
      if (WithoutCasts(*expr, Cast::CastKeepsOrder).GetExpressionClass() !=
          ColumnRef::TYPE) {
        read.Add(*expr);
      }
    }
  }
  each_stored(read, [](auto& column) { column.answer = {}; });

  std::vector<const duckdb::Expression*> groups;
  Inputs keys{plan};
  for (const auto& group : aggregate.groups) {
    keys.Add(*groups.emplace_back(&InputOf(plan, *group, KeepsGroups)));
  }
  if (keys.Volatile()) {
    return;
  }
  duckdb::column_binding_map_t<size_t> slots;
  for (const auto& [binding, computed] : keys.All()) {
    if (computed) {
      continue;
    }
    const auto column = stored(binding);
    if (column == none || columns.Output(column).Derived()) {
      return;
    }
    summary.columns[column] = {.only_groups = !keys.HidesErrors()};
    slots.emplace(binding, summary.keys.size());
    summary.keys.push_back(
      {.field = columns.ids[column], .type = columns.types[column]});
  }
  each_stored(aggregated, [](auto& column) { column.only_groups = false; });
  const auto slot_of = [&](const duckdb::Expression& ref) {
    return slots.at(
      plan.Walk(irs::utils::downCast<ColumnRef>(ref).Binding()).binding);
  };
  const auto add = [&](const duckdb::Expression& expr) {
    auto over_slots = expr.Copy();
    duckdb::ExpressionIterator::VisitExpressionMutable<ColumnRef>(
      over_slots, [&](ColumnRef& ref, std::unique_ptr<duckdb::Expression>& e) {
        e = std::make_unique<duckdb::BoundReferenceExpression>(
          ref.GetReturnType(), slot_of(ref));
      });
    summary.expressions.push_back(std::move(over_slots));
    return summary.keys.size() + summary.expressions.size() - 1;
  };
  for (const auto& [binding, computed] : keys.All()) {
    if (computed) {
      slots.emplace(binding, add(*computed));
    }
  }
  for (const auto* group : groups) {
    summary.groups.push_back(group->GetExpressionClass() == ColumnRef::TYPE
                               ? slot_of(*group)
                               : add(*group));
  }
  if (absl::c_any_of(summary.columns, [](const irs::ColumnSummary& column) {
        return static_cast<bool>(column.answer);
      })) {
    bind->summary = std::move(summary);
  }
}

void PushSummaries(const duckdb::LogicalOperator& op) {
  for (const auto& child : op.children) {
    PushSummaries(*child);
  }
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    PushSummary(irs::utils::downCast<duckdb::LogicalAggregate>(op));
  }
}

}  // namespace
}  // namespace sdb::optimizer

void duckdb::PushSummaries(duckdb::OptimizerPassInput&,
                           std::unique_ptr<duckdb::LogicalOperator>& plan) {
  sdb::optimizer::PushSummaries(*plan);
}
