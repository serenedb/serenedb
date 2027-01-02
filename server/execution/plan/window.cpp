////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/window/window.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/window/streaming_window.hpp"
#include "server/function/binder.hpp"
#include "server/function/window_function.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression/window_bounds.hpp"
#include "server/planner/operator/window.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

bool HasDegenerateFrameCase1(ClientContext& client,
                             BoundWindowExpression& wexpr) {
  const auto start_boundary = wexpr.WindowStart();
  const auto end_boundary = wexpr.WindowEnd();
  if (start_boundary == WindowBoundary::CURRENT_ROW_ROWS &&
      end_boundary == WindowBoundary::CURRENT_ROW_ROWS) {
    return true;
  }

  if (start_boundary != WindowBoundary::EXPR_PRECEDING_ROWS &&
      end_boundary != WindowBoundary::EXPR_FOLLOWING_ROWS) {
    return false;
  }

  auto& start_expr = wexpr.StartExpr();
  if (!start_expr || !start_expr->IsFoldable()) {
    return false;
  }
  Value start_val;
  if (!ExpressionExecutor::TryEvaluateFoldable(client, *start_expr,
                                               start_val) ||
      start_val.IsNull() || start_val.GetValue<int64_t>()) {
    return false;
  }

  auto& end_expr = wexpr.EndExpr();
  if (!end_expr || !end_expr->IsFoldable()) {
    return false;
  }
  Value end_val;
  if (!ExpressionExecutor::TryEvaluateFoldable(client, *end_expr, end_val) ||
      end_val.IsNull() || end_val.GetValue<int64_t>()) {
    return false;
  }

  return true;
}

bool HasDegenerateFrameCase2(const BoundWindowExpression& wexpr) {
  const auto exclude = wexpr.WindowExclude();
  return (exclude == WindowExcludeMode::TIES ||
          (exclude == WindowExcludeMode::GROUP && wexpr.AggregateFunction())) &&
         HasPeerBounds(wexpr);
}

bool HasDegenerateFrame(ClientContext& client, BoundWindowExpression& wexpr) {
  // From https://www.vldb.org/pvldb/vol19/p3525-lindner.pdf §4 Frame Analysis
  if (!HasDegenerateFrameCase1(client, wexpr) &&
      !HasDegenerateFrameCase2(wexpr)) {
    return false;
  }

  // Aggregates are simple
  if (wexpr.AggregateFunction()) {
    return true;
  }

  // For window functions, we need to check their bounds needs
  const BoundWindowFunction wfunc(*wexpr.WindowFunction());
  if (!wfunc.HasBoundsCallback()) {
    return false;
  }

  WindowBoundsSet bounds;
  wfunc.GetBoundsCallback()(bounds, wexpr);

  const bool uses_frame = bounds.count(WindowBounds::FRAME_BEGIN) ||
                          bounds.count(WindowBounds::FRAME_END);
  return uses_frame && wfunc.window_enum != ExpressionType::WINDOW_FILL;
}

bool HasRangeOffset(const BoundWindowExpression& window) {
  const auto is_offset = [](WindowBoundary boundary) {
    return boundary == WindowBoundary::EXPR_PRECEDING_RANGE ||
           boundary == WindowBoundary::EXPR_FOLLOWING_RANGE;
  };
  return is_offset(window.WindowStart()) || is_offset(window.WindowEnd());
}

std::vector<std::unique_ptr<Expression>> TakeVolatileKeys(LogicalWindow& op,
                                                          idx_t first_column) {
  std::vector<std::unique_ptr<Expression>> keys;
  expression_map_t<idx_t> columns;
  const auto take = [&](std::unique_ptr<Expression>& key) {
    if (!key->IsVolatile()) {
      return;
    }
    const auto [known, is_new] =
      columns.try_emplace(ExpressionKey{*key}, first_column + keys.size());
    auto taken = std::exchange(key, std::make_unique<BoundReferenceExpression>(
                                      key->GetReturnType(), known->second));
    if (is_new) {
      keys.push_back(std::move(taken));
    }
  };
  const auto read_taken = [&](this const auto& self,
                              std::unique_ptr<Expression>& expr) -> void {
    if (const auto known = columns.find(ExpressionKey{*expr});
        known != columns.end()) {
      expr = std::make_unique<BoundReferenceExpression>(expr->GetReturnType(),
                                                        known->second);
    } else {
      ExpressionIterator::EnumerateChildren(*expr, self);
    }
  };
  for (const auto& expression : op.expressions) {
    auto& window = downCast<BoundWindowExpression>(*expression);
    absl::c_for_each(window.PartitionsMutable(), take);
    const bool has_range = HasRangeOffset(window);
    for (auto& order : window.OrderByMutable()) {
      auto* key = &order.expression;
      while (has_range && BoundCastExpression::IsCast(**key)) {
        key = &BoundCastExpression::ChildMutable(
          downCast<BoundFunctionExpression>(**key));
      }
      take(*key);
    }
    if (has_range && !columns.empty()) {
      for (auto* limit :
           {&window.StartExprMutable(), &window.EndExprMutable()}) {
        if (*limit) {
          read_taken(*limit);
        }
      }
    }
  }
  return keys;
}

};  // namespace

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalWindow& op) {
  D_ASSERT(op.children.size() == 1);

  op.estimated_cardinality = op.EstimateCardinality(context);
  std::reference_wrapper<PhysicalOperator> plan = CreatePlan(*op.children[0]);
#ifdef DEBUG
  for (auto& expr : op.expressions) {
    D_ASSERT(expr->IsWindow());
  }
#endif

  op.estimated_cardinality = op.EstimateCardinality(context);

  // Slice types
  auto types = op.types;
  const auto input_width = types.size() - op.expressions.size();
  types.resize(input_width);

  const bool has_volatile = absl::c_any_of(
    op.expressions, [](const auto& window) { return window->IsVolatile(); });
  auto keys = has_volatile ? TakeVolatileKeys(op, input_width)
                           : std::vector<std::unique_ptr<Expression>>{};
  if (!keys.empty()) {
    std::vector<std::unique_ptr<Expression>> select_list;
    select_list.reserve(input_width + keys.size());
    for (idx_t i = 0; i < input_width; ++i) {
      select_list.push_back(
        std::make_unique<BoundReferenceExpression>(types[i], i));
    }
    for (auto& key : keys) {
      types.push_back(key->GetReturnType());
      select_list.push_back(std::move(key));
    }
    auto& projection = Make<PhysicalProjection>(types, std::move(select_list),
                                                op.estimated_cardinality);
    projection.children.push_back(plan);
    plan = projection;
  }

  // Identify streaming windows, partitioned windows and degenerate frames (0,1)
  using Columns = std::vector<column_t>;
  const bool enable_optimizer = Settings::Get<EnableOptimizerSetting>(context);
  const bool can_stream =
    enable_optimizer && (plan.get().GetSources().size() == 1);
  std::vector<idx_t> blocking_windows;
  std::vector<idx_t> streaming_windows;
  std::vector<idx_t> partitioned_windows;
  std::vector<idx_t> degenerate_frames;
  std::vector<std::pair<idx_t, idx_t>> repeated_windows;
  expression_map_t<idx_t> known_windows;
  std::vector<Columns> partitioned_columns;
  for (idx_t expr_idx = 0; expr_idx < op.expressions.size(); expr_idx++) {
    auto& wexpr = downCast<BoundWindowExpression>(*op.expressions[expr_idx]);
    const auto first_of = [&] {
      return has_volatile && wexpr.IsVolatile()
               ? expr_idx
               : known_windows.try_emplace(ExpressionKey(wexpr), expr_idx)
                   .first->second;
    };
    Columns partition_columns;
    if (HasDegenerateFrame(context, wexpr)) {
      degenerate_frames.emplace_back(expr_idx);
    } else if (const auto first = first_of(); first != expr_idx) {
      repeated_windows.emplace_back(expr_idx, first);
    } else if (can_stream &&
               PhysicalStreamingWindow::IsStreamingFunction(context, wexpr)) {
      streaming_windows.push_back(expr_idx);
    } else if (!wexpr.Partitions().empty() &&
               HasSingleValuePartitions(context, wexpr.Partitions(), plan,
                                        partition_columns)) {
      partitioned_windows.push_back(expr_idx);
    } else {
      blocking_windows.push_back(expr_idx);
    }
    // Index these by expr_idx so we don't have to move them...
    partitioned_columns.emplace_back(std::move(partition_columns));
  }

  // Streaming takes priority over partitioning
  const bool has_streaming = !streaming_windows.empty();
  if (has_streaming) {
    blocking_windows.append_range(partitioned_windows);
    partitioned_windows.clear();
  }

  // Find the widest partitioning supported by the input
  if (!partitioned_windows.empty()) {
    std::vector<idx_t> remaining;
    auto widest = *absl::c_max_element(
      partitioned_windows, [&](const idx_t lhs, const idx_t rhs) {
        return partitioned_columns[lhs].size() <
               partitioned_columns[rhs].size();
      });
    for (auto& expr_idx : partitioned_windows) {
      if (partitioned_columns[expr_idx] == partitioned_columns[widest]) {
        remaining.emplace_back(expr_idx);
      } else {
        blocking_windows.emplace_back(expr_idx);
      }
    }
    remaining.swap(partitioned_windows);
  }

  // Restore blocking function order
  absl::c_sort(blocking_windows);

  // Process the window functions by sharing the partition/order definitions
  irs::containers::FlatHashMap<idx_t, idx_t> projection_map;
  std::vector<std::vector<idx_t>> window_expressions;
  idx_t special_count = 0;
  auto output_pos = types.size();
  auto& special_windows =
    streaming_windows.empty() ? partitioned_windows : streaming_windows;
  while (!blocking_windows.empty() || !special_windows.empty()) {
    const bool process_blocking = special_windows.empty();
    auto& remaining = process_blocking ? blocking_windows : special_windows;
    special_count += process_blocking ? 0 : 1;

    // Find all functions that share the partitioning of the first remaining
    // expression
    auto over_idx = remaining[0];

    std::vector<idx_t> matching;
    std::vector<idx_t> unprocessed;
    for (const auto& expr_idx : remaining) {
      auto& wexpr = downCast<BoundWindowExpression>(*op.expressions[expr_idx]);

      // Just record the first one (it defines the partition)
      if (over_idx == expr_idx) {
        matching.emplace_back(expr_idx);
        continue;
      }

      // If it is in a different partition, skip it
      const auto& over_expr =
        downCast<BoundWindowExpression>(*op.expressions[over_idx]);
      if (!over_expr.PartitionsAreEquivalent(wexpr)) {
        unprocessed.emplace_back(expr_idx);
        continue;
      }

      // Is there a common sort prefix?
      const auto prefix = over_expr.GetSharedOrders(wexpr);
      if (prefix !=
          std::min<idx_t>(over_expr.OrderBy().size(), wexpr.OrderBy().size())) {
        unprocessed.emplace_back(expr_idx);
        continue;
      }
      matching.emplace_back(expr_idx);

      // Switch to the longer prefix
      if (prefix < wexpr.OrderBy().size()) {
        over_idx = expr_idx;
      }
    }
    remaining.swap(unprocessed);

    // Remember the projection order
    for (const auto& expr_idx : matching) {
      projection_map[input_width + expr_idx] = output_pos++;
    }

    window_expressions.emplace_back(std::move(matching));
  }
  for (const auto& [expr_idx, first] : repeated_windows) {
    const auto position = projection_map.at(input_width + first);
    projection_map.emplace(input_width + expr_idx, position);
  }

  // Build the window operators
  for (idx_t i = 0; i < window_expressions.size(); ++i) {
    // Extract the matching expressions
    const auto& matching = window_expressions[i];
    std::vector<std::unique_ptr<Expression>> select_list;
    for (const auto& expr_idx : matching) {
      select_list.emplace_back(std::move(op.expressions[expr_idx]));
      types.emplace_back(op.types[input_width + expr_idx]);
    }

    // Chain the new window operator on top of the plan
    if (i >= special_count) {
      auto& window = downCast<PhysicalWindow>(Make<PhysicalWindow>(
        types, std::move(select_list), op.estimated_cardinality));
      auto& wexpr =
        downCast<BoundWindowExpression>(*window.select_list[window.order_idx]);
      const auto batches = OperatorPartitionInfo::BatchesInAnyOrder();
      if ((!wexpr.Partitions().empty() || !wexpr.OrderBy().empty()) &&
          TaskScheduler::QueryThreads(context) > 1 &&
          plan.get().AllSourcesSupport(batches)) {
        window.partition_info = batches;
      }
      window.children.push_back(plan);
      plan = window;
    } else if (has_streaming) {
      auto& window = Make<PhysicalStreamingWindow>(
        types, std::move(select_list), op.estimated_cardinality);
      window.children.push_back(plan);
      plan = window;
    } else {
      const auto expr_idx = matching[0];
      auto& partitions = partitioned_columns[expr_idx];
      auto& window =
        Make<PhysicalWindow>(types, std::move(select_list),
                             op.estimated_cardinality, std::move(partitions));
      window.children.push_back(plan);
      plan = window;
    }
  }

  // Put everything back into place if it moved
  if (degenerate_frames.empty() && plan.get().types.size() == op.types.size() &&
      absl::c_all_of(projection_map,
                     [](const std::pair<const idx_t, idx_t>& entry) {
                       return entry.first == entry.second;
                     })) {
    return plan;
  }
  std::vector<std::unique_ptr<Expression>> select_list(op.types.size());
  // The inputs don't move
  for (idx_t i = 0; i < input_width; ++i) {
    select_list[i] = std::make_unique<BoundReferenceExpression>(op.types[i], i);
  }
  // The outputs have been rearranged
  for (const auto& p : projection_map) {
    select_list[p.first] =
      std::make_unique<BoundReferenceExpression>(op.types[p.first], p.second);
  }
  // Evaluate the degenerate functions as scalar window functions
  FunctionBinder binder(context);
  const std::vector<LogicalType> input_types(
    op.types.begin(), op.types.begin() + NumericCast<int64_t>(input_width));
  for (const auto& expr_idx : degenerate_frames) {
    auto& wexpr = downCast<BoundWindowExpression>(*op.expressions[expr_idx]);
    select_list[input_width + expr_idx] =
      binder.BindScalarWindowFunction(wexpr, input_types);
  }

  auto& proj = Make<PhysicalProjection>(op.types, std::move(select_list),
                                        op.estimated_cardinality);
  proj.children.push_back(plan);
  plan = proj;

  return plan;
}

}  // namespace duckdb
