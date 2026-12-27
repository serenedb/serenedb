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
#include <iresearch/utils/down_cast.hpp>
#include <span>
#include <vector>

#include "connector/optimizer/iresearch_plan_common.hpp"
#include "connector/optimizer/plan_index.hpp"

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

const duckdb::Expression& WithoutIntegerCasts(const duckdb::Expression& expr) {
  using Cast = duckdb::BoundCastExpression;
  const auto* input = &expr;
  while (Cast::IsCast(*input)) {
    const auto& cast =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*input);
    if (Cast::IsTryCast(cast) || !Cast::SourceType(cast).IsIntegral() ||
        !Cast::TargetType(cast).IsIntegral()) {
      break;
    }
    input = &Cast::Child(cast);
  }
  return *input;
}

const duckdb::Expression& KeyOf(const PlanIndex& plan,
                                const duckdb::Expression& group) {
  const auto* key = &WithoutIntegerCasts(group);
  while (key->GetExpressionClass() == ColumnRef::TYPE) {
    const auto [binding, computed] =
      plan.Walk(irs::utils::downCast<ColumnRef>(*key).Binding());
    const auto* input = computed ? &WithoutIntegerCasts(*computed) : nullptr;
    if (input == computed) {
      break;
    }
    key = input;
  }
  return *key;
}

bool AsksOneColumn(const duckdb::Expression& expr) {
  const auto& aggregate =
    irs::utils::downCast<duckdb::BoundAggregateExpression>(expr);
  return aggregate.GetChildren().size() == 1 &&
         aggregate.GetChildren()[0]->GetExpressionClass() == ColumnRef::TYPE &&
         !aggregate.IsDistinct() && !aggregate.GetFilter() &&
         !aggregate.GetOrderBys();
}

irs::Answer AnswerOf(const duckdb::BoundAggregateExpression& aggregate,
                     const irs::ScanColumn& output,
                     const duckdb::LogicalType& type) {
  using enum irs::ColumnOutput;
  const bool length =
    output.Output() == ByteLength || output.Output() == CharLength;
  if (!length &&
      (output.Output() != Values || !(type.IsNumeric() || type.IsTemporal() ||
                                      type == duckdb::LogicalType::VARCHAR))) {
    return irs::Answer::None;
  }
  const auto& name = aggregate.Function().GetName();
  if (name == "min" || name == "max") {
    return irs::Answer::Bounds;
  }
  const bool sum = name == "sum" || name == "sum_no_overflow" || name == "avg";
  return name == "count" || (sum && length) ? irs::Answer::Values
                                            : irs::Answer::None;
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
  const auto stores = [&](const duckdb::ColumnBinding& binding) {
    return StoredColumn(get, *bind, binding);
  };

  const PlanIndex plan{*aggregate.children[0]};
  Inputs read{plan};
  for (const auto* op = aggregate.children[0].get(); op != source;
       op = op->children[0].get()) {
    for (const auto& expr : op->expressions) {
      if (expr->GetExpressionClass() != ColumnRef::TYPE) {
        read.Add(*expr);
      }
    }
  }
  irs::SummaryScope summary;
  summary.answers.resize(columns.ids.size());
  for (const auto& expr : aggregate.expressions) {
    const auto& function =
      irs::utils::downCast<duckdb::BoundAggregateExpression>(*expr);
    if (AsksOneColumn(function)) {
      const auto [binding, computed] = plan.Walk(
        irs::utils::downCast<ColumnRef>(*function.GetChildren()[0]).Binding());
      if (!computed && stores(binding)) {
        const auto column = PrimaryColumn(binding, get);
        const auto answer =
          AnswerOf(function, columns.Output(column), columns.types[column]);
        if (answer != irs::Answer::None) {
          summary.answers[column] = std::max(summary.answers[column], answer);
          continue;
        }
      }
    }
    read.Add(function);
  }
  const auto answered = [&] {
    return absl::c_any_of(
      summary.answers, [](auto answer) { return answer != irs::Answer::None; });
  };
  if (!answered()) {
    return;
  }

  std::vector<const duckdb::Expression*> groups;
  Inputs keys{plan};
  for (const auto& group : aggregate.groups) {
    keys.Add(*groups.emplace_back(&KeyOf(plan, *group)));
  }
  duckdb::column_binding_map_t<size_t> slots;
  for (const auto& [binding, computed] : keys.All()) {
    if (computed) {
      continue;
    }
    const auto column =
      stores(binding) ? PrimaryColumn(binding, get) : columns.ids.size();
    if (column == columns.ids.size() || columns.Output(column).Derived()) {
      return;
    }
    summary.answers[column] = irs::Answer::None;
    const auto known = absl::c_find_if(summary.keys, [&](const auto& key) {
      return key.field == columns.ids[column];
    });
    slots.emplace(binding, known - summary.keys.begin());
    if (known == summary.keys.end()) {
      summary.keys.push_back(
        {.field = columns.ids[column], .type = columns.types[column]});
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
  for (const auto& [binding, computed] : read.All()) {
    if (!computed && stores(binding)) {
      summary.answers[PrimaryColumn(binding, get)] = irs::Answer::None;
    }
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
