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
#include <array>
#include <utility>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/pipeline/finish_event.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/pipeline/pipeline_event.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/nested/functions.hpp"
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

bool NeverFails(const duckdb::BoundAggregateExpression& aggregate) {
  static constexpr std::array kNames{
    duckdb::CountStarFun::Name,
    duckdb::CountFun::Name,
    duckdb::SumNoOverflowFun::Name,
    duckdb::AnyValueFun::Name,
    duckdb::FirstFun::Name,
    duckdb::LastFun::Name,
    duckdb::BoolAndFun::Name,
    duckdb::BoolOrFun::Name,
    duckdb::ApproxCountDistinctFun::Name,
    duckdb::StringAggFun::Name,
    duckdb::ListFun::Name,
  };
  const auto& name = aggregate.Function().GetName();
  const auto& arguments = aggregate.GetChildren();
  if (name == duckdb::MinFun::Name || name == duckdb::MaxFun::Name) {
    return arguments.size() == 1;
  }
  if (name == duckdb::SumFun::Name || name == duckdb::AvgFun::Name) {
    const auto type = arguments[0]->GetReturnType().InternalType();
    return duckdb::TypeIsNumeric(type) &&
           duckdb::GetTypeIdSize(type) <= sizeof(int64_t);
  }
  return absl::c_any_of(kNames, [&](const auto* sure) { return name == sure; });
}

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
  const auto recoded = duckdb::CMUtils::GetWrappedInput(*expression);
  return (recoded ? *recoded : *expression).GetExpressionType() ==
         duckdb::ExpressionType::BOUND_REF;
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
  const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input) {
  if (!RanksByRows(data) ||
      !absl::c_all_of(data.aggregates, [](const auto& aggregate) {
        return NeverFails(
          downCast<duckdb::BoundAggregateExpression>(*aggregate));
      })) {
    return nullptr;
  }
  GroupKeys keys;
  for (const auto& group : data.groups) {
    keys.expressions.push_back(group->Copy());
    keys.types.push_back(group->GetReturnType());
  }
  std::reference_wrapper<duckdb::PhysicalOperator> source = input;
  while (source.get().type == duckdb::PhysicalOperatorType::PROJECTION) {
    const auto& columns =
      downCast<duckdb::PhysicalProjection>(source.get()).select_list;
    const auto read_by_keys = ColumnsOf(keys.expressions);
    for (duckdb::idx_t i = 0; i < columns.size(); ++i) {
      if (columns[i]->IsVolatile() ||
          (columns[i]->CanThrow() && !absl::c_linear_search(read_by_keys, i))) {
        return nullptr;
      }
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
  keys.columns = ColumnsOf(keys.expressions);
  if (keys.columns.empty()) {
    return nullptr;
  }
  scan.top_groups = std::make_shared<TopGroups>(
    std::move(keys), data.group_limit.limit.GetIndex());
  return scan.top_groups;
}

void TopGroups::Start() {
  _read = Read::Trial;
  _counts_first = false;
  _judged_rows = 0;
  _judged_groups = 0;
  _judged_in_top = 0;
  _live_windows = 0;
}

std::string_view TopGroups::Way() const {
  if (_read == Read::None) {
    return "chosen while reading";
  }
  return _counts_first ? "counted first" : "pruned while combining";
}

void TopGroups::SetScan(size_t windows, size_t live_windows,
                        const void* version) {
  _windows = windows;
  _live_windows = live_windows;
  _version = version;
}

bool TopGroups::Trial::Add(size_t more_rows) {
  ++chunks;
  rows += more_rows;
  if (rows < next_judgement) {
    return false;
  }
  next_judgement = 2 * rows;
  return true;
}

bool TopGroups::Judge(Trial& trial, size_t threads, const GroupsSoFar& groups) {
  static constexpr double kMostRead = 0.25;
  static constexpr double kRowsReadForOneGrouped = 4;
  const auto rows = static_cast<double>(trial.rows);
  const auto rows_read =
    static_cast<double>(trial.chunks * STANDARD_VECTOR_SIZE);
  const auto part_of_thread =
    static_cast<double>(trial.chunks) / static_cast<double>(_live_windows);
  const auto part_read = static_cast<double>(threads) * part_of_thread;
  if (part_read >= kMostRead ||
      part_read * rows_read > kRowsReadForOneGrouped * rows ||
      !groups.are_many_and_rare(rows / part_of_thread)) {
    return false;
  }
  const auto top = groups.count_rows_of_top();
  auto before = std::exchange(trial.judged, top);
  if (before.rows_before != top.rows_before) {
    before = {};
  }
  const size_t judged = _judged_rows += top.rows - before.rows;
  const size_t judged_groups = _judged_groups += top.groups - before.groups;
  const size_t in_top = _judged_in_top += top.in_top - before.in_top;
  const size_t most_in_top =
    absl::c_all_of(_keys.expressions, IsColumn) ? judged / 2 : judged_groups;
  if (2 * judged < threads * kFirstJudgedRows || in_top > most_in_top) {
    return false;
  }
  _counts_first.store(true, std::memory_order_relaxed);
  return true;
}

bool TopGroups::ReadsAgain(duckdb::Pipeline& pipeline, duckdb::Event& event,
                           duckdb::ClientContext& context,
                           absl::FunctionRef<void(size_t threads)> restart) {
  const auto threads = duckdb::TaskScheduler::QueryThreads(context);
  switch (_read) {
    case Read::Trial:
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
      ParallelFor(context, _counts->Threads(),
                  [&](size_t thread) { _counts->Search(thread); });
      _read = Read::Winners;
      break;
    case Read::Winners: {
      const bool is_proven = _counts->IsProven();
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
