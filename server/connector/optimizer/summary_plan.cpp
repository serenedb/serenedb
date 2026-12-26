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
#include <iresearch/planner/expression/bound_aggregate_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_aggregate.hpp>
#include <span>
#include <vector>

#include "connector/optimizer/iresearch_plan_common.hpp"

namespace sdb::optimizer {
namespace {

using ColumnRef = duckdb::BoundColumnRefExpression;
using Projections = std::span<const duckdb::LogicalProjection* const>;

constexpr auto kNoColumn = duckdb::DConstants::INVALID_INDEX;

const duckdb::Expression& Below(const duckdb::Expression& expr,
                                Projections projections) {
  const auto* result = &expr;
  for (const auto* projection : projections) {
    if (result->GetExpressionClass() != ColumnRef::TYPE) {
      break;
    }
    result = &projection->GetExpression(result->Cast<ColumnRef>().Binding());
  }
  return *result;
}

template<typename F>
void VisitColumns(const duckdb::Expression& expr, Projections projections,
                  F& visit) {
  duckdb::ExpressionIterator::VisitExpression<ColumnRef>(
    expr, [&](const ColumnRef& ref) {
      if (projections.empty()) {
        visit(ref);
      } else {
        VisitColumns(projections.front()->GetExpression(ref.Binding()),
                     projections.subspan(1), visit);
      }
    });
}

irs::Answer AnswerOf(const duckdb::BoundAggregateExpression& aggregate,
                     const irs::ScanColumn& output,
                     const duckdb::LogicalType& type) {
  using enum irs::ColumnOutput;
  if (aggregate.IsDistinct() || aggregate.GetFilter() ||
      aggregate.GetOrderBys()) {
    return irs::Answer::None;
  }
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
  std::vector<const duckdb::LogicalProjection*> projections;
  auto* child = aggregate.children[0].get();
  for (; child->type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION;
       child = child->children[0].get()) {
    projections.push_back(&child->Cast<duckdb::LogicalProjection>());
  }
  auto* bind = SearchBindOf(*child);
  if (!bind || !bind->ReadsEveryRow() || bind->IsViewBacked() ||
      child->Cast<duckdb::LogicalGet>().extra_info.sample_options) {
    return;
  }
  const auto& get = child->Cast<duckdb::LogicalGet>();
  const auto& columns = bind->columns;
  const auto column_of = [&](const ColumnRef& ref) {
    return StoredColumn(get, *bind, ref.Binding())
             ? PrimaryColumn(ref.Binding(), get)
             : kNoColumn;
  };

  irs::SummaryScope summary;
  summary.answers.resize(columns.ids.size());
  std::vector<bool> read(columns.ids.size());
  const auto mark_read = [&](const ColumnRef& ref) {
    if (const auto column = column_of(ref); column != kNoColumn) {
      read[column] = true;
    }
  };
  for (const auto& expr : aggregate.expressions) {
    const auto& function = expr->Cast<duckdb::BoundAggregateExpression>();
    auto column = kNoColumn;
    if (function.GetChildren().size() == 1) {
      const auto& input = Below(*function.GetChildren()[0], projections);
      if (input.GetExpressionClass() == ColumnRef::TYPE) {
        column = column_of(input.Cast<ColumnRef>());
      }
    }
    const auto answer =
      column == kNoColumn
        ? irs::Answer::None
        : AnswerOf(function, columns.Output(column), columns.types[column]);
    if (answer == irs::Answer::None) {
      VisitColumns(function, projections, mark_read);
    } else {
      summary.answers[column] = std::max(summary.answers[column], answer);
    }
  }
  for (const auto& group : aggregate.groups) {
    auto over_keys = group->Copy();
    for (const auto* projection : projections) {
      over_keys = projection->ReplaceBindings(std::move(over_keys));
    }
    bool stored = !over_keys->IsVolatile() && !over_keys->HasSubquery();
    duckdb::ExpressionIterator::VisitExpressionMutable<ColumnRef>(
      over_keys, [&](ColumnRef& ref, std::unique_ptr<duckdb::Expression>& key) {
        const auto column = column_of(ref);
        if (column == kNoColumn || columns.Output(column).Derived()) {
          stored = false;
          return;
        }
        read[column] = true;
        const auto known = absl::c_find_if(summary.keys, [&](const auto& k) {
          return k.field == columns.ids[column];
        });
        key = std::make_unique<duckdb::BoundReferenceExpression>(
          ref.GetReturnType(), known - summary.keys.begin());
        if (known == summary.keys.end()) {
          summary.keys.push_back(
            {.field = columns.ids[column], .type = columns.types[column]});
        }
      });
    if (!stored) {
      return;
    }
    summary.groups.push_back(std::move(over_keys));
  }
  for (size_t column = 0; column != read.size(); ++column) {
    if (read[column]) {
      summary.answers[column] = irs::Answer::None;
    }
  }
  if (absl::c_any_of(summary.answers,
                     [](auto answer) { return answer != irs::Answer::None; })) {
    bind->summary = std::move(summary);
  }
}

void PushSummaries(const duckdb::LogicalOperator& op) {
  for (const auto& child : op.children) {
    PushSummaries(*child);
  }
  if (op.type == duckdb::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    PushSummary(op.Cast<duckdb::LogicalAggregate>());
  }
}

}  // namespace
}  // namespace sdb::optimizer

void duckdb::PushSummaries(duckdb::OptimizerPassInput&,
                           std::unique_ptr<duckdb::LogicalOperator>& plan) {
  sdb::optimizer::PushSummaries(*plan);
}
