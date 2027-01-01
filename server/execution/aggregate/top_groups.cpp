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
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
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

constexpr double kRowsPerGrouped = 6;

double RowsPerRead(size_t threads) {
  static constexpr size_t kMergedParts = 64;
  static constexpr double kRowsPerThread = 2 * duckdb::DEFAULT_ROW_GROUP_SIZE;
  return kRowsPerThread * static_cast<double>(std::min(threads, kMergedParts));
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
  const duckdb::GroupedAggregateData& data, duckdb::PhysicalOperator& input) {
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
    ReplaceColumns(keys.expressions,
                   [&](const BoundReferenceExpression& column) {
                     return std::make_unique<BoundReferenceExpression>(
                       column.GetAlias(), column.GetReturnType(),
                       scan.projection_ids[column.Index()]);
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
  const double expected = static_cast<double>(scan.estimated_cardinality) /
                          duckdb::RelationStatisticsHelper::DEFAULT_SELECTIVITY;
  scan.top_groups = std::make_shared<TopGroups>(
    std::move(keys), data.group_limit.limit.GetIndex(),
    data.aggregates.size() - 1, static_cast<size_t>(expected));
  return scan.top_groups;
}

std::string_view TopGroups::Way() const {
  if (_read == Read::None) {
    return "chosen while reading";
  }
  if (!_counts_first) {
    return "pruned while combining";
  }
  return _read == Read::Everything ? "counted first, then read again"
                                   : "counted first";
}

size_t TopGroups::LeastRows(size_t threads) const {
  SDB_IF_FAILURE("group_keys_counted_first") { return 0; }
  return static_cast<size_t>(
    RowsPerRead(threads) /
    (kRowsPerGrouped + static_cast<double>(_aggregates) - 1));
}

void TopGroups::StartLooks(duckdb::ClientContext& context, size_t looks,
                           size_t rows, size_t threads) {
  static constexpr size_t kRowsPerLookedAt = 200;
  static constexpr size_t kMostRowsPerLookedAt = 1000;
  static constexpr size_t kRowsPerRead = 500;
  static constexpr size_t kEnoughRows = 8192;
  _rows = rows;
  _threads = threads;
  _most_read_per_look =
    std::max<size_t>(rows / (kRowsPerRead * looks), STANDARD_VECTOR_SIZE);
  const size_t share =
    std::min(kRowsPerLookedAt * threads, kMostRowsPerLookedAt);
  _sampler = std::make_unique<KeySampler>(
    context, _keys, looks,
    std::clamp<size_t>(rows / share, looks, kEnoughRows) / looks);
}

bool TopGroups::PassesEnough(size_t look) const {
  const auto& seen = _sampler->Seen(look);
  return seen.passed_rows * _rows >= LeastRows(_threads) * seen.read_rows;
}

bool TopGroups::LooksOn(size_t look) const {
  const auto& seen = _sampler->Seen(look);
  return seen.read_rows == 0 || (seen.read_rows < _most_read_per_look &&
                                 seen.rows < _sampler->RowsPerLook() &&
                                 PassesEnough(look));
}

bool TopGroups::CountsFirst(duckdb::ClientContext& context) {
  SDB_PARK_ONCE_ON_FAILURE("pause_in_choice_for_top_groups");
  _counts_first = PaysToCount(_sampler->Summarize(_rows, _limit));
  _read = _counts_first ? Read::Keys : Read::Everything;
  if (_counts_first) {
    _counts = std::make_unique<GroupCounts>(context, _keys, _limit, _threads);
  }
  return _counts_first;
}

bool TopGroups::PaysToCount(const KeySample& sample) const {
  SDB_IF_FAILURE("group_keys_counted_first") { return sample.rows > 0; }
  const double saved =
    (kRowsPerGrouped + static_cast<double>(_aggregates)) * sample.rare_keys;
  const double spent = sample.runs + kRowsPerGrouped * sample.rows_of_winners;
  return (saved - spent) * sample.rows_of_table >
         RowsPerRead(_threads) * sample.rows;
}

bool TopGroups::StartNextRead(duckdb::Pipeline& pipeline, duckdb::Event& event,
                              duckdb::ClientContext& context,
                              absl::FunctionRef<void(size_t threads)> restart) {
  _sampler.reset();
  switch (_read) {
    case Read::Keys:
      SDB_PARK_ONCE_ON_FAILURE("pause_between_group_reads");
      _counts->FindWinners();
      _read = Read::Winners;
      break;
    case Read::Winners: {
      const bool is_proven = _counts->IsProven();
      _counts->Free();
      _counts.reset();
      if (is_proven) {
        return false;
      }
      restart(duckdb::TaskScheduler::QueryThreads(context));
      _read = Read::Everything;
      break;
    }
    case Read::None:
    case Read::Open:
    case Read::Everything:
      return false;
  }
  ReadAgain(pipeline, event);
  return true;
}

}  // namespace irs
