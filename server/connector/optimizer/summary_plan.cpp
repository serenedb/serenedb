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
#include "connector/search_filter_builder.hpp"

namespace sdb::optimizer {
namespace {

using ColumnRef = duckdb::BoundColumnRefExpression;

struct Input {
  duckdb::ColumnBinding binding;
  const duckdb::Expression* computed = nullptr;
};

class Inputs {
 public:
  explicit Inputs(const PlanIndex& plan) : _plan{plan} {}

  void Add(const duckdb::Expression& expr) {
    duckdb::ExpressionIterator::VisitExpression<ColumnRef>(
      expr, [&](const ColumnRef& ref) {
        const auto [binding, computed] = _plan.Walk(ref.Binding());
        if (!_seen.try_emplace(binding).second) {
          return;
        }
        if (computed) {
          Add(*computed);
        }
        _all.push_back({binding, computed});
      });
  }
  std::span<const Input> All() const noexcept { return _all; }

 private:
  const PlanIndex& _plan;
  duckdb::column_binding_map_t<bool> _seen;
  std::vector<Input> _all;
};

using SkipsCast = bool (*)(const duckdb::LogicalType& from,
                           const duckdb::LogicalType& to);

bool BetweenIntegers(const duckdb::LogicalType& from,
                     const duckdb::LogicalType& to) {
  return from.IsIntegral() && to.IsIntegral();
}

const duckdb::Expression& WithoutCasts(const duckdb::Expression& expr,
                                       SkipsCast skips) {
  using Cast = duckdb::BoundCastExpression;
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

std::optional<irs::Answer> AnswerOf(
  const duckdb::BoundAggregateExpression& aggregate,
  const irs::ScanColumn& output, const duckdb::LogicalType& type) {
  using enum irs::ColumnOutput;
  const auto& name = aggregate.Function().GetName();
  if (name == "count") {
    return irs::Answer{};
  }
  const bool length =
    output.Output() == ByteLength || output.Output() == CharLength;
  if (!length && output.Output() != Values) {
    return std::nullopt;
  }
  if ((name == "min" || name == "max") &&
      (length || type.IsNumeric() || type.IsTemporal() ||
       type == duckdb::LogicalType::VARCHAR)) {
    return irs::Answer{.bounds = true};
  }
  if ((name == "sum" || name == "sum_no_overflow" || name == "avg") &&
      duckdb::BaseStatistics::CanHaveSum(type)) {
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

  constexpr SkipsCast widens = connector::IsLosslessWidening;
  const PlanIndex plan{*aggregate.children[0]};
  const auto asked = [&](const duckdb::Expression& argument) {
    const auto& input = InputOf(plan, argument, widens);
    if (input.GetExpressionClass() != ColumnRef::TYPE) {
      return none;
    }
    const auto [binding, computed] =
      plan.Walk(irs::utils::downCast<ColumnRef>(input).Binding());
    return computed ? none : stored(binding);
  };
  irs::SummaryScope summary;
  summary.answers.resize(columns.ids.size());
  std::vector<bool> used(columns.ids.size());
  Inputs read{plan};
  for (const auto& expr : aggregate.expressions) {
    const auto& function =
      irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr);
    const auto column =
      AsksOneColumn(function) ? asked(*function.GetChildren()[0]) : none;
    const auto answer =
      column == none
        ? std::nullopt
        : AnswerOf(function, columns.Output(column), columns.types[column]);
    if (answer) {
      summary.answers[column].sum |= answer->sum;
      summary.answers[column].bounds |= answer->bounds;
      used[column] = true;
    } else {
      read.Add(function);
    }
  }
  Inputs computed_from{plan};
  for (const auto* op = aggregate.children[0].get(); op != source;
       op = op->children[0].get()) {
    for (const auto& expr : op->expressions) {
      if (WithoutCasts(*expr, widens).GetExpressionClass() != ColumnRef::TYPE) {
        computed_from.Add(*expr);
      }
    }
  }
  for (const auto* inputs : {&read, &computed_from}) {
    for (const auto& [binding, computed] : inputs->All()) {
      const auto column = computed ? none : stored(binding);
      if (column != none) {
        summary.answers[column] = {};
        used[column] = used[column] || inputs == &read;
      }
    }
  }
  const auto answered = [&] {
    return absl::c_any_of(summary.answers, [](const irs::Answer& answer) {
      return static_cast<bool>(answer);
    });
  };
  if (!answered()) {
    return;
  }

  std::vector<const duckdb::Expression*> groups;
  Inputs keys{plan};
  for (const auto& group : aggregate.groups) {
    keys.Add(*groups.emplace_back(&InputOf(plan, *group, BetweenIntegers)));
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
    summary.answers[column] = {};
    const auto known = absl::c_find_if(summary.keys, [&](const auto& key) {
      return key.field == columns.ids[column];
    });
    slots.emplace(binding, known - summary.keys.begin());
    if (known == summary.keys.end()) {
      summary.keys.push_back({.field = columns.ids[column],
                              .type = columns.types[column],
                              .only_groups = !used[column]});
    }
  }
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
    if (!computed) {
      continue;
    }
    if (computed->IsVolatile() || computed->HasSubquery()) {
      return;
    }
    slots.emplace(binding, add(*computed));
  }
  for (const auto* group : groups) {
    if (group->IsVolatile() || group->HasSubquery()) {
      return;
    }
    summary.groups.push_back(group->GetExpressionClass() == ColumnRef::TYPE
                               ? slot_of(*group)
                               : add(*group));
  }
  if (answered()) {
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
