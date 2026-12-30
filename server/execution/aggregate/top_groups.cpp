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
#include <bit>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/hashtable.hpp"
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

template<typename Number>
Number Raise(std::atomic<Number>& sum, Number& noted, Number now) {
  const Number more = now - std::exchange(noted, now);
  return sum.fetch_add(more, std::memory_order_acq_rel) + more;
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
        return downCast<duckdb::BoundAggregateExpression>(*aggregate)
          .Function()
          .NeverFails();
      })) {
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
    std::move(keys), data.group_limit.limit.GetIndex());
  return scan.top_groups;
}

void TopGroups::Start() {
  _read = Read::Trial;
  _counts_first = false;
  _read_chunks = 0;
  _read_rows = 0;
  _next_decision = 0;
  for (auto& fact : _seen) {
    fact = 0;
  }
  for (auto& word : _keys_seen) {
    word.store(0, std::memory_order_relaxed);
  }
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
  rows += more_rows;
  const bool has_looked = seen.looks != 0;
  if (++chunks < next_judgement && (has_looked || rows < kRowsPerLook)) {
    return false;
  }
  next_judgement = 2 * chunks;
  return true;
}

bool TopGroups::Judge(duckdb::ClientContext& context, Trial& trial,
                      size_t threads, LookAtGroups look_at_groups) {
  static constexpr double kMostRead = 0.25;
  static constexpr double kMostTrial = 0.1;
  static constexpr size_t kLooks = 4;
  const auto chunks =
    static_cast<double>(Raise(_read_chunks, trial.noted_chunks, trial.chunks));
  const size_t read_rows = Raise(_read_rows, trial.noted_rows, trial.rows);
  const double part_read = chunks / static_cast<double>(_live_windows);
  const double rows = static_cast<double>(read_rows) / part_read;
  const auto query_threads = duckdb::TaskScheduler::QueryThreads(context);
  const auto trial_rows =
    static_cast<double>(std::max(query_threads, kLooks) * kRowsPerLook);
  const size_t looks = std::min(threads, kLooks);
  if (part_read > kMostRead || trial_rows > kMostTrial * rows ||
      trial.rows < kLooks * kRowsPerLook / looks) {
    return false;
  }
  if (trial.seen.looks != 0 || _seen.front().load(std::memory_order_relaxed) >=
                                 static_cast<double>(looks)) {
    size_t due = _next_decision.load(std::memory_order_relaxed);
    if (read_rows < due ||
        (due != 0 && !_next_decision.compare_exchange_strong(
                       due, 2 * read_rows, std::memory_order_relaxed))) {
      return false;
    }
  }
  std::array<uint64_t, kKeyBits / 64> key_bits{};
  const auto look = look_at_groups(key_bits);
  if (!look) {
    return false;
  }
  const auto seen = Add(trial, *look, key_bits);
  if (seen.rows < static_cast<double>(kLooks * kRowsPerLook)) {
    return false;
  }
  if (!PaysToCount(context, seen, rows)) {
    _next_decision.store(2 * read_rows, std::memory_order_relaxed);
    return false;
  }
  _counts_first.store(true, std::memory_order_relaxed);
  return true;
}

duckdb::GroupsSeen TopGroups::Add(Trial& trial, const duckdb::GroupsSeen& seen,
                                  std::span<const uint64_t> key_bits) {
  for (size_t i = 0; i < key_bits.size(); ++i) {
    if (key_bits[i] & ~_keys_seen[i].load(std::memory_order_relaxed)) {
      _keys_seen[i].fetch_or(key_bits[i], std::memory_order_relaxed);
    }
  }
  auto facts = std::bit_cast<Facts>(seen);
  auto noted = std::bit_cast<Facts>(std::exchange(trial.seen, seen));
  for (size_t i = 0; i < facts.size(); ++i) {
    facts[i] = Raise(_seen[i], noted[i], facts[i]);
  }
  return std::bit_cast<duckdb::GroupsSeen>(facts);
}

double TopGroups::KeysSeen(const duckdb::GroupsSeen& seen) const {
  size_t bits = 0;
  for (const auto& word : _keys_seen) {
    bits += std::popcount(word.load(std::memory_order_relaxed));
  }
  return std::min(DrawsForDistinct(static_cast<double>(bits), kKeyBits),
                  seen.groups);
}

bool TopGroups::PaysToCount(duckdb::ClientContext& context,
                            const duckdb::GroupsSeen& seen, double rows) const {
  static constexpr double kLeastNewPart = 0.1;
  static constexpr double kMostGroupsPerRow = 100;
  static const auto kLeastGroups =
    static_cast<double>(duckdb::GroupedAggregateHashTable::ResizeThreshold(
      2 * duckdb::RadixPartitionedHashTable::PARTITIONED_CAPACITY));
  if (seen.groups < kLeastNewPart * seen.lookups ||
      (!_keys.are_columns && seen.rows_of_top > seen.groups)) {
    return false;
  }
  const double keys = KeysSeen(seen);
  const double values =
    RareValues({.distinct = seen.earlier_groups / seen.looks,
                .draws = seen.earlier_rows / seen.looks},
               {.distinct = keys, .draws = seen.rows},
               std::max(kMostGroupsPerRow * rows, keys));
  const double rare_part =
    std::min(1., DrawsForDistinct(keys, values) / seen.rows);
  const double groups = ExpectedDistinct(values, rare_part * rows);
  const auto memory = static_cast<double>(
    duckdb::BufferManager::GetBufferManager(context).GetOperatorMemoryLimit());
  return groups >= kLeastGroups &&
         HashRun::kMovedBytes * rows * seen.lookups / seen.rows <=
           std::max(memory, groups * seen.bytes / seen.groups);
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
