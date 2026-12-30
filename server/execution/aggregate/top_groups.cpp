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

constexpr size_t kFirstLooks = 4;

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
  if (!RanksByRows(data) ||
      !absl::c_all_of(data.aggregates, [](const auto& aggregate) {
        return downCast<duckdb::BoundAggregateExpression>(*aggregate)
          .Function()
          .NeverFails();
      })) {
    return nullptr;
  }
  GroupKeys keys;
  GroupKeys input_keys{.are_columns = true};
  for (const auto& group : data.groups) {
    keys.expressions.push_back(group->Copy());
    input_keys.columns.push_back(
      downCast<BoundReferenceExpression>(*group).Index());
    input_keys.types.push_back(group->GetReturnType());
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
  scan.top_groups = std::make_shared<TopGroups>(
    std::move(keys), std::move(input_keys), bytes_per_group,
    data.group_limit.limit.GetIndex());
  return scan.top_groups;
}

void TopGroups::Start() {
  _read = Read::Trial;
  _counts_first = false;
  _live_windows = 0;
}

std::string_view TopGroups::Way() const {
  if (_read == Read::None) {
    return "chosen while reading";
  }
  return _counts_first ? "counted first" : "pruned while combining";
}

void TopGroups::SetScan(duckdb::ClientContext& context, size_t windows,
                        size_t live_windows, const void* version) {
  _windows = windows;
  _live_windows = live_windows;
  _version = version;
  _least_rows =
    static_cast<double>(duckdb::TaskScheduler::QueryThreads(context) *
                        duckdb::PerfectHashBudget::BYTES_PER_THREAD) /
    static_cast<double>(_bytes_per_group);
  if (IsTrial() &&
      static_cast<double>(live_windows * STANDARD_VECTOR_SIZE) >= _least_rows) {
    _shared = std::make_unique<Shared>();
  }
}

TopGroups::ReadSoFar TopGroups::Note(Trial& trial) {
  const auto raise = [](std::atomic<size_t>& sum, size_t& noted, size_t now) {
    const size_t more = now - std::exchange(noted, now);
    return sum.fetch_add(more, std::memory_order_relaxed) + more;
  };
  const size_t chunks =
    raise(_shared->chunks, trial.noted_chunks, trial.chunks);
  const size_t rows = raise(_shared->rows, trial.noted_rows, trial.rows);
  const auto passed = static_cast<double>(
    std::max(chunks, _shared->passed_windows.load(std::memory_order_relaxed)));
  const double rows_of_table =
    static_cast<double>(rows) * static_cast<double>(_live_windows) / passed;
  return {
    .rows = rows,
    .rows_passed = passed * STANDARD_VECTOR_SIZE,
    .rows_of_table = rows_of_table,
    .rows_to_come = rows_of_table - static_cast<double>(rows),
  };
}

size_t TopGroups::RowsToLookAt(Trial& trial) {
  static constexpr size_t kRowsOfLaterLook = 8 * KeyLook::kRows;
  if (trial.chunks < trial.next_look) {
    return 0;
  }
  trial.next_look = 2 * trial.chunks;
  const auto read = Note(trial);
  if (read.rows_to_come < _least_rows) {
    return 0;
  }
  if (_shared->looks.Count() < kFirstLooks) {
    return KeyLook::kRows;
  }
  auto& next = _shared->next_look;
  size_t due = next.load(std::memory_order_relaxed);
  const bool is_due =
    read.rows >= std::max(due, 4 * kRowsOfLaterLook) &&
    next.compare_exchange_strong(due, 2 * read.rows, std::memory_order_relaxed);
  return is_due ? kRowsOfLaterLook : 0;
}

bool TopGroups::CountsFirstAfter(duckdb::ClientContext& context, Trial& trial,
                                 duckdb::DataChunk& chunk) {
  if (!_shared) {
    return false;
  }
  ++trial.chunks;
  trial.rows += chunk.size();
  if (trial.rows_to_look_at == 0) {
    trial.rows_to_look_at = RowsToLookAt(trial);
    if (trial.rows_to_look_at == 0) {
      return false;
    }
    if (trial.look) {
      trial.look->Restart();
    } else {
      trial.look = std::make_unique<KeyLook>(context, _input_keys, _limit);
    }
  }
  if (trial.look->Add(chunk) < trial.rows_to_look_at) {
    return false;
  }
  const bool is_first =
    std::exchange(trial.rows_to_look_at, 0) == KeyLook::kRows;
  trial.next_look = trial.chunks + 1;
  if (is_first && _shared->looks.Count() >= kFirstLooks) {
    return false;
  }
  const auto met = _shared->looks.Add(*trial.look);
  const auto memory = static_cast<double>(
    duckdb::BufferManager::GetBufferManager(context).GetOperatorMemoryLimit());
  if (met.looks < static_cast<double>(kFirstLooks) ||
      !PaysToCount(met, Note(trial), memory)) {
    return false;
  }
  _counts_first.store(true, std::memory_order_relaxed);
  return true;
}

bool TopGroups::PaysToCount(const KeysMet& met, const ReadSoFar& read,
                            double memory) const {
  static constexpr size_t kFirstSlots = size_t{1} << 15;
  static constexpr double kReadsPerStore = 8;
  const auto least_groups = static_cast<double>(
    duckdb::GroupedAggregateHashTable::ResizeThreshold(kFirstSlots));
  const double looks_in_table = read.rows_of_table / met.rows;
  const double looks_to_come = read.rows_to_come / met.rows;
  const double most_groups = met.keys + met.once * looks_in_table;
  const double not_stored = (met.once - met.runs_of_top) * looks_to_come;
  const double bytes_of_runs = met.runs * looks_in_table * sizeof(uint64_t);
  return std::min(met.Groups(), most_groups) >= least_groups &&
         not_stored >=
           std::max(_least_rows, read.rows_passed / kReadsPerStore) &&
         bytes_of_runs <= std::max(memory, most_groups * static_cast<double>(
                                                           _bytes_per_group));
}

bool TopGroups::ReadsAgain(duckdb::Pipeline& pipeline, duckdb::Event& event,
                           duckdb::ClientContext& context,
                           absl::FunctionRef<void(size_t threads)> restart) {
  const auto threads = duckdb::TaskScheduler::QueryThreads(context);
  _shared.reset();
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
