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

#include "server/execution/aggregate/top_groups.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/perfect_hash_budget.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/pipeline/finish_event.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/pipeline/pipeline_event.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"

namespace irs {
namespace {

using duckdb::BoundReferenceExpression;
using duckdb::Expression;
using duckdb::ExpressionIterator;
using utils::downCast;

using Expressions = std::vector<std::unique_ptr<Expression>>;

bool RanksByRows(const duckdb::GroupedAggregateData& data) {
  const auto& limit = data.group_limit;
  if (limit.columns.size() != 1 || limit.columns[0] < data.groups.size() ||
      limit.order[0].order_type != duckdb::OrderType::DESCENDING) {
    return false;
  }
  const auto& ranked = downCast<duckdb::BoundAggregateExpression>(
    *data.aggregates[limit.columns[0] - data.groups.size()]);
  return ranked.Function().GetName() == duckdb::CountStarFun::Name &&
         ranked.GetChildren().empty() && !ranked.GetFilter();
}

std::vector<duckdb::idx_t> ColumnsOf(const Expressions& expressions) {
  std::vector<duckdb::idx_t> columns;
  for (const auto& expression : expressions) {
    ExpressionIterator::VisitExpression<BoundReferenceExpression>(
      *expression, [&](const BoundReferenceExpression& column) {
        if (!absl::c_linear_search(columns, column.Index())) {
          columns.push_back(column.Index());
        }
      });
  }
  return columns;
}

template<typename Replacement>
void ReplaceColumns(Expressions& expressions, const Replacement& replacement) {
  for (auto& expression : expressions) {
    ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
      expression,
      [&](BoundReferenceExpression& column, std::unique_ptr<Expression>& at) {
        at = replacement(column);
      });
  }
}

bool IsColumn(const std::unique_ptr<Expression>& expression) {
  return expression->GetExpressionType() == duckdb::ExpressionType::BOUND_REF;
}

void ReadAgain(duckdb::Pipeline& pipeline, duckdb::Event& after) {
  pipeline.ClearSource();
  auto read =
    std::make_shared<duckdb::PipelineEvent>(pipeline.shared_from_this());
  after.InsertEvent(read);
  read->InsertEvent(
    std::make_shared<duckdb::PipelineFinishEvent>(pipeline.shared_from_this()));
}

}  // namespace

std::shared_ptr<TopGroups> TopGroups::TryCreate(
  const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input,
  size_t bytes_per_group) {
  if (!RanksByRows(data)) {
    return nullptr;
  }
  GroupKeys keys;
  for (const auto& group : data.groups) {
    keys.expressions.push_back(group->Copy());
  }
  std::reference_wrapper<duckdb::PhysicalOperator> source = input;
  while (source.get().type == duckdb::PhysicalOperatorType::PROJECTION) {
    const auto& columns =
      downCast<duckdb::PhysicalProjection>(source.get()).select_list;
    if (absl::c_any_of(
          columns, [](const auto& column) { return column->IsVolatile(); })) {
      return nullptr;
    }
    ReplaceColumns(keys.expressions,
                   [&](const BoundReferenceExpression& column) {
                     return columns[column.Index()]->Copy();
                   });
    source = source.get().children[0];
  }
  if (source.get().type != duckdb::PhysicalOperatorType::TABLE_SCAN) {
    return nullptr;
  }
  auto& scan = downCast<duckdb::PhysicalTableScan>(source.get());
  if (scan.function.function != &sdb::connector::IResearchScanFunction) {
    return nullptr;
  }
  if (!scan.projection_ids.empty()) {
    ReplaceColumns(
      keys.expressions, [&](const BoundReferenceExpression& column) {
        return std::make_unique<BoundReferenceExpression>(
          column.GetReturnType(), scan.projection_ids[column.Index()]);
      });
  }
  for (auto& key : keys.expressions) {
    while (const auto stored = duckdb::CMUtils::GetWrappedInput(*key)) {
      key = stored->Copy();
    }
    keys.types.push_back(key->GetReturnType());
  }
  keys.columns = ColumnsOf(keys.expressions);
  if (keys.columns.empty()) {
    return nullptr;
  }
  keys.are_columns = keys.columns.size() == keys.expressions.size() &&
                     absl::c_all_of(keys.expressions, IsColumn);
  const bool depends_on_order =
    absl::c_any_of(data.aggregates, [](const auto& aggregate) {
      return downCast<duckdb::BoundAggregateExpression>(*aggregate)
               .Function()
               .GetOrderDependent() ==
             duckdb::AggregateOrderDependent::ORDER_DEPENDENT;
    });
  scan.top_groups = std::make_shared<TopGroups>(
    std::move(keys), bytes_per_group, data.group_limit.limit.GetIndex(),
    data.aggregates.size() - 1, depends_on_order);
  return scan.top_groups;
}

std::string_view TopGroups::Way() const {
  if (_read == Read::None) {
    return "chosen while reading";
  }
  return _counts_first ? "counted first" : "pruned while combining";
}

void TopGroups::StartTrial(duckdb::ClientContext& context, size_t places,
                           size_t windows, const void* version) {
  _windows = windows;
  _version = version;
  _sampler = std::make_unique<KeySampler>(context, _keys, places, windows);
}

void TopGroups::Leave(duckdb::ClientContext& context, size_t place,
                      size_t windows) {
  if (IsDecided()) {
    return;
  }
  const auto sample = _sampler->Leave(place, windows, _limit);
  if (!sample) {
    return;
  }
  if (const auto pays = PaysToCount(context, *sample)) {
    _sampler->Stop();
    _counts_first.store(*pays, std::memory_order_relaxed);
  }
}

std::optional<bool> TopGroups::PaysToCount(duckdb::ClientContext& context,
                                           const KeySample& sample) const {
  static const char* const kLog = std::getenv("RULE_LOG");
  static const bool kForce = std::getenv("FORCE_COUNT");
  static const auto knob = [](const char* name, double usual) {
    const char* const value = std::getenv(name);
    return value ? std::atof(value) : usual;
  };
  static const double kGroup = knob("ROWS_PER_GROUP", 4);
  static const double kAggregate = knob("ROWS_PER_AGGREGATE", 0.25);
  static const double kWinner = knob("ROWS_PER_WINNER", 2);
  static const double kFixed = knob("ROWS_PER_THREAD", 200000);
  static const double kMargin = knob("MARGIN", 0.1);
  const double threads = duckdb::TaskScheduler::QueryThreads(context);
  const double groups = sample.places > 1 ? sample.Groups() : 0;
  if (kLog) {
    fprintf(stderr,
            "seen places %.0f rows %.0f runs %.0f keys %.0f once %.0f twice "
            "%.0f topruns %.0f toprows %.0f "
            "table %.0f groups %.0f estimate %.0f width %zu threads %.0f "
            "thrice %.0f\n",
            sample.places, sample.rows, sample.runs, sample.keys, sample.once,
            sample.twice, sample.runs_of_top, sample.rows_of_top,
            sample.rows_of_table, groups, sample.error_of_once,
            _bytes_per_group, threads, sample.thrice);
    fflush(stderr);
    if (kLog[0] == '1') {
      return std::nullopt;
    }
  }
  if (kForce) {
    return sample.places > 0;
  }
  if (sample.rows == 0) {
    return std::nullopt;
  }
  const auto gain = [&](double once) {
    const double other_rows = sample.rows - sample.rows_of_top;
    const double saved = kGroup * once + kAggregate * _aggregates * other_rows;
    const double read =
      (sample.rows + sample.runs) / 2 + kWinner * sample.rows_of_top;
    return (saved - read) / sample.rows;
  };
  const auto pays = [&](double gained) {
    return gained >= kMargin &&
           gained * sample.rows_of_table >= kFixed * threads;
  };
  if (pays(gain(sample.once - 2 * sample.error_of_once))) {
    return true;
  }
  if (!pays(gain(sample.once + 2 * sample.error_of_once))) {
    return false;
  }
  return std::nullopt;
}

bool TopGroups::ReadsAgain(duckdb::Pipeline& pipeline, duckdb::Event& event,
                           duckdb::ClientContext& context,
                           absl::FunctionRef<void(size_t threads)> restart) {
  const auto threads = duckdb::TaskScheduler::QueryThreads(context);
  switch (_read) {
    case Read::Trial:
      _sampler.reset();
      if (!_counts_first) {
        return false;
      }
      restart(threads);
      _counts = std::make_unique<GroupCounts>(context, _keys, _limit, _windows,
                                              threads);
      _read = Read::Counts;
      break;
    case Read::Counts:
      SDB_PARK_ONCE_ON_FAILURE("pause_between_group_reads");
      _counts->CollectRuns();
      ParallelFor(context, _counts->Threads(),
                  [&](size_t thread) { _counts->Search(thread); });
      _read = Read::Winners;
      break;
    case Read::Winners: {
      const bool is_proven = _counts->IsProven();
      ParallelFor(context, _counts->Threads(),
                  [&](size_t thread) { _counts->Free(thread); });
      _counts.reset();
      if (is_proven) {
        return false;
      }
      restart(threads);
      _read = Read::Everything;
      break;
    }
    case Read::None:
    case Read::Everything:
      return false;
  }
  ReadAgain(pipeline, event);
  return true;
}

}  // namespace irs
