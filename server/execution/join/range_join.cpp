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

#include "server/execution/join/range_join.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/execution/thread_context.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

PhysicalRangeJoin::JoinKeys::JoinKeys(ClientContext& client,
                                      const PhysicalComparisonJoin& op,
                                      const idx_t child)
  : op(op), executor(client) {
  // Initialize order clause expression executor and key DataChunk
  std::vector<LogicalType> types;
  types.reserve(op.conditions.size());
  for (const auto& cond : op.conditions) {
    const auto& expr = child ? cond.GetRHS() : cond.GetLHS();
    executor.AddExpression(expr);

    types.push_back(expr.GetReturnType());
  }
  keys.Initialize(Allocator::Get(client), types);
}

idx_t PhysicalRangeJoin::JoinKeys::Compute(DataChunk& input, Vector& primary) {
  // Obtain sorting columns
  keys.Reset();
  executor.Execute(input, keys);

  if (keys.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR &&
      ConstantVector::IsNull(keys.data[0])) {
    // Primary is already NULL - no need to merge NULLs
    primary.Reference(keys.data[0]);
    return keys.size();
  }
  VectorOperations::Copy(keys.data[0], primary, keys.size(), 0, 0);
  FlatVector::SetSize(primary, count_t(keys.size()));
  return MergeNulls(primary);
}

PhysicalRangeJoin::LocalSortedTable::LocalSortedTable(
  ExecutionContext& context, GlobalSortedTable& global_table, const idx_t child)
  : global_table(global_table),
    local_sink(global_table.sort->GetLocalSinkState(context)),
    join_keys(context.client, global_table.op, child),
    has_null(0),
    count(0) {
  // Only sort the primary key
  const auto& payload_types = global_table.payload_types;
  std::vector<LogicalType> types;
  types.reserve(payload_types.size() + 1);
  types.push_back(join_keys.keys.data[0].GetType());
  types.append_range(payload_types);
  std::vector<bool> is_key(types.size());
  is_key[0] = true;
  sort_chunk.Initialize(Allocator::Get(context.client), types, is_key);
}

void PhysicalRangeJoin::LocalSortedTable::ResetForReuse(
  ExecutionContext& context) {
  local_sink = global_table.sort->GetLocalSinkState(context);
  has_null = 0;
  count = 0;
  join_keys.keys.Reset();
  sort_chunk.Reset();
}

void PhysicalRangeJoin::LocalSortedTable::Sink(ExecutionContext& context,
                                               DataChunk& input) {
  // Only sort the primary key
  sort_chunk.Reset();
  // Count the NULLs so we can exclude them later
  has_null += join_keys.Compute(input, sort_chunk.data[0]);
  count += input.size();

  for (column_t col_idx = 0; col_idx < input.ColumnCount(); ++col_idx) {
    sort_chunk.data[col_idx + 1].Reference(input.data[col_idx]);
  }
  sort_chunk.SetChildCardinality(input.size());
  // Sink the data into the local sort state
  InterruptState interrupt;
  OperatorSinkInput sink{*global_table.global_sink, *local_sink, interrupt};
  global_table.sort->Sink(context, sort_chunk, sink);
}

PhysicalRangeJoin::GlobalSortedTable::GlobalSortedTable(
  ClientContext& client, std::span<const BoundOrderByNode> order_bys,
  const std::vector<LogicalType>& payload_types,
  const PhysicalComparisonJoin& op, const idx_t expected_rows)
  : op(op),
    payload_types(payload_types),
    expected_rows(expected_rows),
    has_null(0),
    count(0) {
  // Set up the sort. We will materialize keys ourselves, so just set up
  // references.
  std::vector<BoundOrderByNode> orders;
  std::vector<LogicalType> input_types;
  for (const auto& order_by : order_bys) {
    auto order = order_by.Copy();
    const auto type = order.expression->GetReturnType();
    input_types.emplace_back(type);
    order.expression =
      std::make_unique<BoundReferenceExpression>(type, orders.size());
    orders.emplace_back(std::move(order));
  }

  std::vector<idx_t> projection_map;
  for (const auto& type : payload_types) {
    projection_map.emplace_back(input_types.size());
    input_types.emplace_back(type);
  }

  sort = std::make_unique<Sort>(client, orders, input_types, projection_map);
  ResetForReuse(client);
}

void PhysicalRangeJoin::GlobalSortedTable::Combine(ExecutionContext& context,
                                                   LocalSortedTable& ltable) {
  InterruptState interrupt;
  OperatorSinkCombineInput combine{*global_sink, *ltable.local_sink, interrupt};
  sort->Combine(context, combine);
  has_null += ltable.has_null;
  count += ltable.count;
}

void PhysicalRangeJoin::GlobalSortedTable::ResetForReuse(
  ClientContext& client) {
  global_sink = sort->GetGlobalSinkState(client, expected_rows);
  has_null = 0;
  count = 0;
  sorted.reset();
  found_match.reset();
}

void PhysicalRangeJoin::GlobalSortedTable::Finalize(ClientContext& client) {
  Finalize(client, sort->GetKeyRanges(*global_sink));
}

void PhysicalRangeJoin::GlobalSortedTable::Finalize(
  ClientContext& client, std::span<const irs::KeyRange> ranges) {
  sorted = sort->GetSortedRows(client, *global_sink, ranges);
}

void PhysicalRangeJoin::GlobalSortedTable::InitializeMatches() {
  found_match = std::make_unique_for_overwrite<bool[]>(Count());
  memset(found_match.get(), 0, sizeof(bool) * Count());
}

PhysicalRangeJoin::SortedTableReader::SortedTableReader(
  const GlobalSortedTable& table)
  : rows(*table.sorted),
    gatherer(table.sorted->Format()),
    repeated(STANDARD_VECTOR_SIZE) {}

void PhysicalRangeJoin::SortedTableReader::Gather(
  const idx_t begin, std::span<const idx_t> positions, DataChunk& result) {
  const auto count = positions.size();
  D_ASSERT(count <= STANDARD_VECTOR_SIZE);
  const auto locations = gatherer.Rows();
  idx_t distinct = 0;
  for (idx_t i = 0; i < count; ++i) {
    if (!i || positions[i] != positions[i - 1]) {
      locations[distinct++] = rows.Row(begin + positions[i]);
    }
    repeated.set_index(i, distinct - 1);
  }
  result.Reset();
  gatherer.Gather(distinct, result);
  if (distinct != count) {
    result.Slice(repeated, count);
  }
}

void PhysicalRangeJoin::SortedTableReader::Scan(const idx_t begin,
                                                const idx_t count,
                                                DataChunk& result) {
  result.Reset();
  rows.Locate(begin, count, gatherer.Rows());
  gatherer.Gather(count, result);
}

//===--------------------------------------------------------------------===//
// RangeJoinMaterializeTask
//===--------------------------------------------------------------------===//
class RangeJoinMaterializeTask : public ExecutorTask {
 public:
  using GlobalSortedTable = PhysicalRangeJoin::GlobalSortedTable;

 public:
  RangeJoinMaterializeTask(std::shared_ptr<Event> event, ClientContext& client,
                           GlobalSortedTable& table)
    : ExecutorTask(client, std::move(event), table.op), table(table) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    table.sorted->Merge();
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "RangeJoinMaterializeTask"; }

 private:
  GlobalSortedTable& table;
};

//===--------------------------------------------------------------------===//
// RangeJoinMaterializeEvent
//===--------------------------------------------------------------------===//
class RangeJoinMaterializeEvent : public BasePipelineEvent {
 public:
  using GlobalSortedTable = PhysicalRangeJoin::GlobalSortedTable;

 public:
  RangeJoinMaterializeEvent(GlobalSortedTable& table, Pipeline& pipeline)
    : BasePipelineEvent(pipeline), table(table) {}

  GlobalSortedTable& table;

 public:
  void Schedule() override {
    auto& client = pipeline->GetClientContext();

    // Schedule as many tasks as the sort will allow
    auto num_threads = TaskScheduler::QueryThreads(client);
    std::vector<std::shared_ptr<Task>> tasks;

    const auto tasks_scheduled =
      std::min<idx_t>(num_threads, table.sorted->Tasks());
    for (idx_t tnum = 0; tnum < tasks_scheduled; ++tnum) {
      tasks.push_back(std::make_unique<RangeJoinMaterializeTask>(
        shared_from_this(), client, table));
    }

    SetTasks(std::move(tasks));
  }
};

void PhysicalRangeJoin::GlobalSortedTable::Materialize(Pipeline& pipeline,
                                                       Event& event) {
  // Schedule all the sorts for maximum thread utilisation
  auto sort_event =
    std::make_shared<RangeJoinMaterializeEvent>(*this, pipeline);
  event.InsertEvent(std::move(sort_event));
}

bool PhysicalRangeJoin::LessThan(const JoinCondition& a,
                                 const JoinCondition& b) {
  // Comparisons come before non-comparisons
  if (!b.IsComparison()) {
    return a.IsComparison();
  } else if (!a.IsComparison()) {
    return false;
  }

  // Both are comparisons, so use distinct counts to compare selectivities
  // (higher is more selective, zero is unknown/completely unselective)
  const auto a_left =
    a.GetLeftStats() ? a.GetLeftStats()->GetDistinctCount() : 0;
  const auto a_right =
    a.GetRightStats() ? a.GetRightStats()->GetDistinctCount() : 0;
  const auto a_min = std::min(a_left, a_right);
  const auto a_type = a.GetRHS().GetReturnType().InternalType();

  const auto b_left =
    b.GetLeftStats() ? b.GetLeftStats()->GetDistinctCount() : 0;
  const auto b_right =
    b.GetRightStats() ? b.GetRightStats()->GetDistinctCount() : 0;
  const auto b_min = std::min(b_left, b_right);
  const auto b_type = b.GetRHS().GetReturnType().InternalType();

  switch (a.GetComparisonType()) {
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      switch (b.GetComparisonType()) {
        case ExpressionType::COMPARE_LESSTHAN:
        case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        case ExpressionType::COMPARE_GREATERTHAN:
        case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
          // Both inequalities
          // Prefer higher selectivities, but use the minimum of both sides
          if (a_min != b_min) {
            return a_min > b_min;
          }
          // Prefer narrower types for faster comparisons
          if (!TypeIsConstantSize(b_type)) {
            return TypeIsConstantSize(a_type);
          } else if (!TypeIsConstantSize(a_type)) {
            return false;
          }
          return GetTypeIdSize(a_type) < GetTypeIdSize(b_type);
        default:
          // Inequalities first, so a < b
          return true;
      }
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      switch (b.GetComparisonType()) {
        case ExpressionType::COMPARE_LESSTHAN:
        case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        case ExpressionType::COMPARE_GREATERTHAN:
        case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
          // Inequalities first, so a > b
          return false;
        case ExpressionType::COMPARE_EQUAL:
        case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
          // Both equalities
          // Prefer higher rhs selectivities for equalities
          if (a_right != b_right) {
            return a_right > b_right;
          }
          // Prefer narrower types for faster comparisons
          if (!TypeIsConstantSize(b_type)) {
            return TypeIsConstantSize(a_type);
          } else if (!TypeIsConstantSize(a_type)) {
            return false;
          }
          return GetTypeIdSize(a_type) < GetTypeIdSize(b_type);
        default:
          // Inequalities first, so a > b
          return false;
      }
    default:
      // Some other comparison
      return false;
  }
}

PhysicalRangeJoin::PhysicalRangeJoin(
  PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
  PhysicalOperatorType type, PhysicalOperator& left, PhysicalOperator& right,
  std::vector<JoinCondition> cond, JoinType join_type,
  idx_t estimated_cardinality,
  std::unique_ptr<JoinFilterPushdownInfo> pushdown_info)
  : PhysicalComparisonJoin(physical_plan, op, type, std::move(cond), join_type,
                           estimated_cardinality) {
  filter_pushdown = std::move(pushdown_info);
  // Reorder the conditions so that selective ranges are at the front.
  if (conditions.size() > 1) {
    // Do an indirect sort so we can remap any positional references to the
    // conditions.
    std::vector<idx_t> cond_idx;
    for (idx_t i = 0; i < conditions.size(); ++i) {
      cond_idx.emplace_back(i);
    }
    absl::c_sort(cond_idx, [&](const idx_t& a, const idx_t& b) {
      return LessThan(conditions[a], conditions[b]);
    });

    // Move the conditions into the new order
    std::vector<JoinCondition> reordered(conditions.size());
    for (idx_t i = 0; i < cond_idx.size(); ++i) {
      reordered[i] = std::move(conditions[cond_idx[i]]);
    }
    std::swap(reordered, conditions);

    // Remap any filter pushdown references.
    if (filter_pushdown) {
      std::map<idx_t, idx_t> inverse;
      for (idx_t i = 0; i < cond_idx.size(); ++i) {
        inverse[cond_idx[i]] = i;
      }
      for (auto& idx : filter_pushdown->join_condition) {
        if (inverse.find(idx) != inverse.end()) {
          idx = inverse[idx];
        }
      }
    }
  }

  children.push_back(left);
  children.push_back(right);

  // Fill out the left projection map.
  left_projection_map =
    FillProjectionMap(children[0].get(), op.left_projection_map);
  right_projection_map =
    FillProjectionMap(children[1].get(), op.right_projection_map);

  // Construct the unprojected type layout from the children's types
  const auto& left_types = children[0].get().GetTypes();
  const auto& right_types = children[1].get().GetTypes();
  unprojected_types.reserve(left_types.size() + right_types.size());
  unprojected_types.append_range(left_types);
  unprojected_types.append_range(right_types);
}

idx_t PhysicalRangeJoin::JoinKeys::MergeNulls(Vector& primary) {
  // Merge the validity masks of the comparison keys into the primary
  // Return the number of NULLs in the resulting chunk
  D_ASSERT(keys.ColumnCount() > 0);
  const auto& conditions = op.conditions;
  const auto count = keys.size();

  size_t all_constant = 0;
  for (const auto& v : keys.data) {
    if (v.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      ++all_constant;
    }
  }

  if (all_constant == keys.data.size()) {
    for (size_t c = 1; c < keys.data.size(); ++c) {
      if (ComparisonAcceptsNulls(conditions[c].GetComparisonType())) {
        continue;
      }
      const auto& v = keys.data[c];
      if (ConstantVector::IsNull(v)) {
        ConstantVector::SetNull(primary, count_t(count));
        return count;
      }
    }
    return 0;
  } else if (keys.ColumnCount() > 1) {
    // Flatten the primary, as it will need to merge arbitrary validity masks
    primary.Flatten();
    auto& pvalidity = FlatVector::ValidityMutable(primary);

    D_ASSERT(keys.ColumnCount() == conditions.size());
    for (size_t c = 1; c < keys.data.size(); ++c) {
      if (ComparisonAcceptsNulls(conditions[c].GetComparisonType())) {
        continue;
      }
      // ToUnifiedFormat the rest, as the sort code will do this anyway.
      const auto& v = keys.data[c];
      UnifiedVectorFormat vdata;
      v.ToUnifiedFormat(vdata);
      auto& vvalidity = vdata.validity;
      if (vvalidity.CannotHaveNull()) {
        continue;
      }
      pvalidity.EnsureWritable();
      switch (v.GetVectorType()) {
        case VectorType::FLAT_VECTOR: {
          // Merge entire entries
          auto pmask = pvalidity.GetData();
          const auto entry_count = pvalidity.EntryCount(count);
          for (idx_t entry_idx = 0; entry_idx < entry_count; ++entry_idx) {
            pmask[entry_idx] &= vvalidity.GetValidityEntry(entry_idx);
          }
          break;
        }
        case VectorType::CONSTANT_VECTOR:
          // All or nothing
          if (ConstantVector::IsNull(v)) {
            pvalidity.SetAllInvalid(count);
            return count;
          }
          break;
        default:
          // One by one
          for (idx_t i = 0; i < count; ++i) {
            const auto idx = vdata.sel->get_index(i);
            if (!vvalidity.RowIsValidUnsafe(idx)) {
              pvalidity.SetInvalidUnsafe(i);
            }
          }
          break;
      }
    }
    return count - pvalidity.CountValid(count);
  } else {
    return count - VectorOperations::CountNotNull(primary);
  }
}

void PhysicalRangeJoin::ProjectResult(DataChunk& chunk,
                                      DataChunk& result) const {
  const auto left_projected = left_projection_map.size();
  for (idx_t i = 0; i < left_projected; ++i) {
    result.data[i].Reference(chunk.data[left_projection_map[i]]);
  }
  const auto left_width = children[0].get().GetTypes().size();
  for (idx_t i = 0; i < right_projection_map.size(); ++i) {
    result.data[left_projected + i].Reference(
      chunk.data[left_width + right_projection_map[i]]);
  }
}

idx_t PhysicalRangeJoin::SelectJoinTail(const ExpressionType& condition,
                                        const Vector& left, const Vector& right,
                                        const SelectionVector* sel, idx_t count,
                                        SelectionVector* true_sel) {
  switch (condition) {
    case ExpressionType::COMPARE_NOTEQUAL:
      return VectorOperations::NotEquals(left, right, sel, count, true_sel,
                                         nullptr);
    case ExpressionType::COMPARE_LESSTHAN:
      return VectorOperations::LessThan(left, right, sel, count, true_sel,
                                        nullptr);
    case ExpressionType::COMPARE_GREATERTHAN:
      return VectorOperations::GreaterThan(left, right, sel, count, true_sel,
                                           nullptr);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return VectorOperations::LessThanEquals(left, right, sel, count, true_sel,
                                              nullptr);
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return VectorOperations::GreaterThanEquals(left, right, sel, count,
                                                 true_sel, nullptr);
    case ExpressionType::COMPARE_DISTINCT_FROM:
      return VectorOperations::DistinctFrom(left, right, sel, count, true_sel,
                                            nullptr);
    case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
      return VectorOperations::NotDistinctFrom(left, right, sel, count,
                                               true_sel, nullptr);
    case ExpressionType::COMPARE_EQUAL:
      return VectorOperations::Equals(left, right, sel, count, true_sel,
                                      nullptr);
    default:
      throw InternalException(
        "Unsupported comparison type for PhysicalRangeJoin");
  }

  return count;
}

}  // namespace duckdb
