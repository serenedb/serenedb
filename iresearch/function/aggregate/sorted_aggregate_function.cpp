////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/parallel_sort.hpp"
#include "iresearch/common/types/list_segment.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/function/aggregate/aggregate_runs.hpp"
#include "iresearch/function/aggregate/list_aggregate.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/aggregate_state_layout.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace duckdb {
namespace {

//! Maps each ORDER BY key to a buffered column, reusing an argument column when
//! the key matches one. Returns the buffered column types and fills `orders`
//! with the (column, modifiers) per key.
std::vector<LogicalType> MapSortedColumns(
  const std::vector<std::unique_ptr<Expression>>& children,
  const std::vector<BoundOrderByNode>& order_bys,
  std::vector<SortedAggregateStateOrder>& orders) {
  std::vector<LogicalType> column_types;
  for (const auto& child : children) {
    column_types.emplace_back(child->GetReturnType());
  }
  for (const auto& order : order_bys) {
    idx_t column = DConstants::INVALID_INDEX;
    for (idx_t arg = 0; arg < children.size(); ++arg) {
      if (children[arg]->Equals(*order.expression)) {
        column = arg;
        break;
      }
    }
    if (column == DConstants::INVALID_INDEX) {
      column = column_types.size();
      column_types.emplace_back(order.expression->GetReturnType());
    }
    orders.push_back(
      SortedAggregateStateOrder{column, order.type, order.null_order});
  }
  return column_types;
}

//! The struct type of a buffered row: the buffered columns named v0, v1, ...
LogicalType BufferStructType(const std::vector<LogicalType>& column_types) {
  child_list_t<LogicalType> children;
  children.reserve(column_types.size());
  for (idx_t i = 0; i < column_types.size(); i++) {
    children.emplace_back(absl::StrCat("v", i), column_types[i]);
  }
  return LogicalType::STRUCT(std::move(children));
}

struct SortedAggregateBindData : public FunctionData {
  using Expressions = std::vector<std::unique_ptr<Expression>>;
  using BindInfoPtr = std::unique_ptr<FunctionData>;
  using OrderBys = std::vector<BoundOrderByNode>;

  SortedAggregateBindData(ClientContext& context, Expressions& children,
                          BoundAggregateFunction& aggregate,
                          BindInfoPtr& bind_info, OrderBys& order_bys)
    : context(context),
      function(aggregate),
      bind_info(std::move(bind_info)),
      threshold(Settings::Get<OrderedAggregateThresholdSetting>(context)) {
    std::vector<SortedAggregateStateOrder> order_spec;
    buffered_types = MapSortedColumns(children, order_bys, order_spec);
    const idx_t argument_count = children.size();
    // the arguments are the leading buffered columns (referencing their input
    // slot); appended sort keys follow
    buffered_cols.resize(buffered_types.size());
    for (idx_t i = 0; i < argument_count; i++) {
      buffered_cols[i] = i;
    }
    for (idx_t o = 0; o < order_spec.size(); o++) {
      if (order_spec[o].column >= argument_count) {
        buffered_cols[order_spec[o].column] = argument_count + o;
      }
    }
    SetOrder(order_spec, argument_count);
  }

  SortedAggregateBindData(ClientContext& context,
                          BoundAggregateExpression& expr)
    : SortedAggregateBindData(context, expr.GetChildrenMutable(),
                              expr.FunctionMutable(), expr.BindInfoMutable(),
                              expr.GetOrderBysMutable()->orders) {}

  SortedAggregateBindData(ClientContext& context, BoundWindowExpression& expr)
    : SortedAggregateBindData(context, expr.GetChildrenMutable(),
                              *expr.AggregateFunction(), expr.BindInfoMutable(),
                              expr.ArgOrdersMutable()) {}

  //! Reconstruct from an exported buffer state - the buffer struct, the per-key
  //! (column, modifiers) and the leading argument count fully describe the
  //! layout, no original expressions are needed.
  SortedAggregateBindData(
    ClientContext& context, const BoundAggregateFunction& inner_function,
    std::unique_ptr<FunctionData> inner_bind_info,
    const LogicalType& buffer_struct,
    const std::vector<SortedAggregateStateOrder>& order_spec,
    idx_t argument_count)
    : context(context),
      function(inner_function),
      bind_info(std::move(inner_bind_info)),
      threshold(Settings::Get<OrderedAggregateThresholdSetting>(context)) {
    for (auto& child : StructType::GetChildTypes(buffer_struct)) {
      buffered_cols.emplace_back(buffered_cols.size());
      buffered_types.emplace_back(child.second);
    }
    SetOrder(order_spec, argument_count);
  }

  void SetOrder(std::vector<SortedAggregateStateOrder> order_spec,
                idx_t argument_count_p) {
    argument_count = argument_count_p;
    sorted_on_args = buffered_types.size() == argument_count;
    orders = std::move(order_spec);
    buffered_struct_type = BufferStructType(buffered_types);
    GetSegmentDataFunctions(buffered_funcs, buffered_struct_type);
  }

  SortedAggregateBindData(const SortedAggregateBindData& other)
    : FunctionData(other),
      context(other.context),
      function(other.function),
      orders(other.orders),
      argument_count(other.argument_count),
      buffered_cols(other.buffered_cols),
      buffered_types(other.buffered_types),
      buffered_struct_type(other.buffered_struct_type),
      buffered_funcs(other.buffered_funcs),
      sorted_on_args(other.sorted_on_args),
      threshold(other.threshold) {
    if (other.bind_info) {
      bind_info = other.bind_info->Copy();
    }
  }

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<SortedAggregateBindData>(*this);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<SortedAggregateBindData>(other_p);
    if (bind_info && other.bind_info) {
      if (!bind_info->Equals(*other.bind_info)) {
        return false;
      }
    } else if (bind_info || other.bind_info) {
      return false;
    }
    return function == other.function &&
           buffered_types == other.buffered_types &&
           argument_count == other.argument_count &&
           absl::c_equal(orders, other.orders,
                         [](const auto& lhs, const auto& rhs) {
                           return lhs.column == rhs.column &&
                                  lhs.order_type == rhs.order_type &&
                                  lhs.null_order == rhs.null_order;
                         });
  }

  ClientContext& context;
  BoundAggregateFunction function;
  std::unique_ptr<FunctionData> bind_info;

  std::vector<SortedAggregateStateOrder> orders;
  idx_t argument_count = 0;

  //! The mapping from inputs to buffered columns
  std::vector<column_t> buffered_cols;
  //! The schema of the buffered data
  std::vector<LogicalType> buffered_types;
  //! The struct type holding one buffered row
  LogicalType buffered_struct_type;
  //! The linked list functions for the buffered rows
  ListSegmentFunctions buffered_funcs;
  //! Can we just use the inputs for sorting?
  bool sorted_on_args = true;

  const idx_t threshold;
};

//! The sorted aggregate buffers its input rows in a linked list of structs,
//! sharing the "list" callbacks
struct SortedAggregateState : ListAggState {};

struct SortedAggregateFinalizeState : FunctionLocalState {
  static constexpr idx_t ROWS_OF_TASK = idx_t(1) << 16;
  static constexpr idx_t ROWS_OF_LARGE_GROUP = 2 * ROWS_OF_TASK;

  explicit SortedAggregateFinalizeState(
    const SortedAggregateBindData& order_bind_p)
    : order_bind(order_bind_p),
      state_size(InnerStateSize(order_bind)),
      bytes_of_task(BytesOfTask(order_bind.context)),
      allocator(BufferManager::GetBufferManager(order_bind.context)
                  .GetBufferAllocator()),
      keys(KeyTypes(order_bind), KeyModifiers(order_bind), 0,
           irs::KeyColumns::TextOwner::Caller) {
    key_chunk.InitializeEmpty(KeyTypes(order_bind));
    arguments.InitializeEmpty(std::vector<LogicalType>(
      order_bind.buffered_types.begin(),
      order_bind.buffered_types.begin() + order_bind.argument_count));
    const auto& callbacks = order_bind.function.GetCallbacks();
    if (callbacks.HasInitLocalStateFinalizeCallback()) {
      inner_local_state = callbacks.GetInitLocalStateFinalizeCallback()(
        order_bind.function, order_bind.bind_info.get());
    }
  }

  static std::unique_ptr<FunctionLocalState> Init(
    const BoundAggregateFunction&, optional_ptr<FunctionData> bind_data) {
    return std::make_unique<SortedAggregateFinalizeState>(
      downCast<SortedAggregateBindData>(*bind_data));
  }

  static idx_t BytesOfTask(ClientContext& context) {
    static constexpr idx_t LEAST = idx_t(1) << 20;
    static constexpr idx_t MOST = idx_t(1) << 25;
    static constexpr idx_t TASKS_IN_SHARE = 8;
    const auto share =
      BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() /
      TaskScheduler::QueryThreads(context);
    return std::clamp(share / TASKS_IN_SHARE, LEAST, MOST);
  }

  bool IsLarge(const idx_t row_count, const idx_t bytes) const {
    return row_count >= ROWS_OF_LARGE_GROUP || bytes >= 2 * bytes_of_task;
  }

  std::span<const LinkedList* const> Buffer(
    std::span<const LinkedList* const> groups) {
    auto row_count = groups[0]->total_capacity;
    idx_t most = 1;
    for (; most < groups.size(); ++most) {
      const auto rows_of_group = groups[most]->total_capacity;
      if (row_count + rows_of_group > order_bind.threshold ||
          IsLarge(rows_of_group, 0)) {
        break;
      }
      row_count += rows_of_group;
    }
    if (rows.ColumnCount() != 0 && row_count <= capacity) {
      rows.Reset();
    } else {
      capacity =
        std::max<idx_t>(std::bit_ceil(row_count), STANDARD_VECTOR_SIZE);
      rows.Destroy();
      rows.Initialize(allocator, {order_bind.buffered_struct_type}, capacity);
    }
    buffered_rows = 0;
    idx_t bytes = 0;
    idx_t buffered = 0;
    for (; buffered < most; ++buffered) {
      const auto& group = *groups[buffered];
      const auto nested_bytes = order_bind.buffered_funcs.NestedBytes(group);
      if (buffered != 0 && (bytes + nested_bytes > bytes_of_task ||
                            IsLarge(group.total_capacity, nested_bytes))) {
        break;
      }
      order_bind.buffered_funcs.BuildListVector(group, rows.data[0],
                                                buffered_rows);
      buffered_rows += group.total_capacity;
      bytes += nested_bytes;
    }
    for (auto& column : Columns()) {
      FlatVector::SetSize(column, count_t(buffered_rows));
    }
    return groups.first(buffered);
  }

  std::vector<Vector>& Columns() {
    return StructVector::GetEntries(rows.data[0]);
  }

  const sel_t* Order(std::span<const LinkedList* const> groups) {
    const auto& columns = Columns();
    const auto row_count = buffered_rows;
    keys.Clear();
    for (idx_t begin = 0; begin < row_count; begin += STANDARD_VECTOR_SIZE) {
      const auto end = std::min<idx_t>(begin + STANDARD_VECTOR_SIZE, row_count);
      for (idx_t key = 0; key < order_bind.orders.size(); ++key) {
        key_chunk.data[key].Slice(columns[order_bind.orders[key].column], begin,
                                  end);
      }
      key_chunk.SetChildCardinality(end - begin);
      keys.Append(key_chunk);
    }
    irs::KeyColumns::Sorter sorter(keys);
    auto* const positions = irs::RoomFor(order, row_count);
    idx_t begin = 0;
    for (const auto* group : groups) {
      const auto end = begin + group->total_capacity;
      sorter.Sort(begin, end, positions + begin);
      for (auto row = begin; row < end; ++row) {
        positions[row] += UnsafeNumericCast<sel_t>(begin);
      }
      begin = end;
    }
    return positions;
  }

  static idx_t InnerStateSize(const SortedAggregateBindData& order_bind) {
    AggregateStateInput input(order_bind.function, order_bind.bind_info.get());
    return AlignValue(
      order_bind.function.GetCallbacks().GetStateSizeCallback()(input));
  }

  static std::vector<LogicalType> KeyTypes(
    const SortedAggregateBindData& order_bind) {
    std::vector<LogicalType> types;
    types.reserve(order_bind.orders.size());
    for (const auto& order : order_bind.orders) {
      types.push_back(order_bind.buffered_types[order.column]);
    }
    return types;
  }

  static std::vector<OrderModifiers> KeyModifiers(
    const SortedAggregateBindData& order_bind) {
    std::vector<OrderModifiers> modifiers;
    modifiers.reserve(order_bind.orders.size());
    for (const auto& order : order_bind.orders) {
      modifiers.emplace_back(order.order_type, order.null_order);
    }
    return modifiers;
  }

  const SortedAggregateBindData& order_bind;
  const idx_t state_size;
  const idx_t bytes_of_task;
  Allocator& allocator;
  DataChunk rows;
  idx_t capacity = 0;
  idx_t buffered_rows = 0;
  irs::KeyColumns keys;
  DataChunk key_chunk;
  irs::ScratchVector<sel_t> order;
  DataChunk arguments;
  AggregateRuns runs;
  std::vector<data_t> inner_states;
  std::unique_ptr<FunctionLocalState> inner_local_state;
};

struct SortedAggregateFunction {
  static LogicalType GetElementType(AggregateInputData& aggr_input_data) {
    return downCast<SortedAggregateBindData>(*aggr_input_data.bind_data)
      .buffered_struct_type;
  }

  static void ScatterUpdate(Vector inputs[],
                            AggregateInputData& aggr_input_data,
                            idx_t input_count, Vector& states, idx_t count) {
    if (!count) {
      return;
    }
    // Pack the buffered columns into a single struct vector and append the rows
    // through the list update
    const auto& order_bind =
      downCast<SortedAggregateBindData>(*aggr_input_data.bind_data);
    const auto& buffered_cols = order_bind.buffered_cols;
    D_ASSERT(buffered_cols.size() ==
             StructType::GetChildCount(order_bind.buffered_struct_type));
    std::vector<Vector> entries;
    entries.reserve(buffered_cols.size());
    for (const auto col : buffered_cols) {
      D_ASSERT(col < input_count);
      entries.emplace_back(Vector::Ref(inputs[col]));
    }
    Vector packed(order_bind.buffered_struct_type,
                  std::make_shared<VectorStructBuffer>(std::move(entries),
                                                       capacity_t(count)));
    FlatVector::SetSize(packed, count_t(count));
    ListUpdateFunction(&packed, aggr_input_data, 1, states, count);
  }

  static void Window(AggregateInputData& aggr_input_data,
                     const WindowPartitionInput& partition,
                     const_data_ptr_t g_state, data_ptr_t l_state,
                     const SubFrames& subframes, Vector& result, idx_t rid) {
    throw InternalException(
      "Sorted aggregates should not be generated for window clauses");
  }

  static void WindowBatch(AggregateInputData& aggr_input_data,
                          const WindowPartitionInput& partition,
                          const_data_ptr_t g_state, data_ptr_t l_state,
                          const SubFrames* subframes_per_row, idx_t count,
                          Vector& result, idx_t row_idx) {
    for (idx_t rid = 0; rid < count; ++rid) {
      Window(aggr_input_data, partition, g_state, l_state,
             subframes_per_row[rid], result, rid);
    }
  }

  static void Update(SortedAggregateFinalizeState& finalize_state,
                     AggregateInputData& inner_input,
                     std::span<const LinkedList* const> groups,
                     data_ptr_t states) {
    const auto& columns = finalize_state.Columns();
    const auto row_count = finalize_state.buffered_rows;
    const auto* const order = finalize_state.Order(groups);
    auto& arguments = finalize_state.arguments;
    auto& runs = finalize_state.runs;
    idx_t group = 0;
    idx_t group_end = groups[0]->total_capacity;
    for (idx_t begin = 0; begin < row_count; begin += STANDARD_VECTOR_SIZE) {
      const auto count =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, row_count - begin);
      const SelectionVector rows(const_cast<sel_t*>(order) + begin, count);
      for (idx_t column = 0; column < arguments.ColumnCount(); ++column) {
        arguments.data[column].Slice(columns[column], rows, count);
      }
      arguments.SetChildCardinality(count);
      for (idx_t row = 0; row < count;
           row = std::min(group_end - begin, count)) {
        while (begin + row == group_end) {
          group_end += groups[++group]->total_capacity;
        }
        runs.Add(row, states + group * finalize_state.state_size);
      }
      runs.Update(finalize_state.order_bind.function, arguments, inner_input);
    }
  }

  static void AppendSegments(const SortedAggregateBindData& order_bind,
                             std::span<const ListSegment* const> segments,
                             const auto& append) {
    DataChunk rows;
    rows.Initialize(order_bind.context, {order_bind.buffered_struct_type});
    DataChunk columns;
    columns.InitializeEmpty(order_bind.buffered_types);
    const auto& functions = order_bind.buffered_funcs;
    for (const auto* segment : segments) {
      ListSegmentScanState scan;
      scan.segment = segment;
      for (idx_t left = segment->count; left != 0; left -= columns.size()) {
        rows.Reset();
        const auto count = functions.scan_data(
          functions, scan, std::min<idx_t>(left, STANDARD_VECTOR_SIZE),
          rows.data[0], 0);
        auto& entries = StructVector::GetEntries(rows.data[0]);
        for (idx_t column = 0; column < entries.size(); ++column) {
          FlatVector::SetSize(entries[column], count_t(count));
          columns.data[column].Reference(entries[column]);
        }
        columns.SetChildCardinality(count);
        append(columns);
      }
    }
  }

  struct PartStates {
    explicit PartStates(Allocator& allocator) : arena(allocator, 0) {}

    std::vector<data_t> states;
    ArenaAllocator arena;
  };

  static void UpdateLargeGroup(SortedAggregateFinalizeState& finalize_state,
                               AggregateInputData& inner_input,
                               const LinkedList& group, const idx_t bytes,
                               const data_ptr_t state) {
    const auto& order_bind = finalize_state.order_bind;
    const auto& inner = order_bind.function;
    const auto has_parts =
      inner.GetConcatenation() != AggregateConcatenation::NONE;
    std::vector<irs::ParallelSort::Key> keys;
    keys.reserve(order_bind.orders.size());
    for (const auto& order : order_bind.orders) {
      keys.push_back(
        {order.column, OrderModifiers(order.order_type, order.null_order)});
    }
    std::vector<idx_t> arguments(order_bind.argument_count);
    absl::c_iota(arguments, 0);
    irs::ParallelSort sort(order_bind.context, order_bind.buffered_types,
                           std::move(keys), arguments, group.total_capacity,
                           has_parts ? irs::RowSorter::Reader::KeepsRows
                                     : irs::RowSorter::Reader::PassesRowsOn);

    std::vector<const ListSegment*> segments;
    for (const ListSegment* segment = group.first_segment; segment;
         segment = segment->next) {
      segments.push_back(segment);
    }
    const auto tasks =
      std::clamp<idx_t>(std::max(group.total_capacity /
                                   SortedAggregateFinalizeState::ROWS_OF_TASK,
                                 bytes / finalize_state.bytes_of_task),
                        1, segments.size());
    sort.Append(tasks, [&](const idx_t task, const auto& append) {
      const auto begin = task * segments.size() / tasks;
      const auto end = (task + 1) * segments.size() / tasks;
      AppendSegments(order_bind,
                     std::span(segments).subspan(begin, end - begin), append);
    });
    if (has_parts) {
      UpdateInParts(finalize_state, inner_input, sort, state);
      return;
    }
    sort.ReadInOrder([&](DataChunk& rows) {
      AggregateRuns::Update(inner, rows, inner_input, state);
    });
  }

  static void UpdateInParts(SortedAggregateFinalizeState& finalize_state,
                            AggregateInputData& inner_input,
                            irs::ParallelSort& sort, const data_ptr_t state) {
    const auto& order_bind = finalize_state.order_bind;
    const auto& inner = order_bind.function;
    const auto& callbacks = inner.GetCallbacks();
    const auto copies =
      inner.GetConcatenation() == AggregateConcatenation::COPIES;
    const auto state_size = finalize_state.state_size;
    std::vector<PartStates> parts;
    const auto states_of_parts = [&] {
      std::vector<data_ptr_t> states;
      for (auto& part : parts) {
        for (idx_t begin = 0; begin < part.states.size(); begin += state_size) {
          states.push_back(part.states.data() + begin);
        }
      }
      return states;
    };
    AggregateInputData combine_input(inner, order_bind.bind_info.get(),
                                     inner_input.allocator,
                                     AggregateCombineType::ALLOW_DESTRUCTIVE);
    absl::Cleanup destroy = [&, destructor =
                                  callbacks.GetStateDestructorCallback()] {
      if (!destructor) {
        return;
      }
      if (auto states = states_of_parts(); !states.empty()) {
        Vector sources(LogicalType::POINTER, data_ptr_cast(states.data()),
                       states.size());
        destructor(sources, combine_input, states.size());
      }
    };
    const auto start = [&](const idx_t count) {
      parts.reserve(count);
      for (idx_t part = 0; part < count; ++part) {
        parts.emplace_back(inner_input.allocator.GetAllocator());
      }
    };
    sort.ReadParts(start, [&](const idx_t number, const auto& visit) {
      auto& part = parts[number];
      AggregateStateInput state_input(inner, order_bind.bind_info.get());
      AggregateInputData part_input(inner, order_bind.bind_info.get(),
                                    part.arena);
      visit([&](DataChunk& rows) {
        const auto used = part.states.size();
        if (used == 0 || copies) {
          part.states.resize(used + state_size);
          auto state = part.states.data() + used;
          callbacks.GetStateInitCallback()(state_input, &state, 1);
        }
        AggregateRuns::Update(
          inner, rows, part_input,
          part.states.data() + part.states.size() - state_size);
      });
    });
    auto source = states_of_parts();
    std::vector<data_ptr_t> target(source.size(), state);
    Vector sources(LogicalType::POINTER, data_ptr_cast(source.data()),
                   source.size());
    Vector targets(LogicalType::POINTER, data_ptr_cast(target.data()),
                   target.size());
    callbacks.GetStateCombineCallback()(sources, targets, combine_input,
                                        source.size());
    if (copies) {
      return;
    }
    for (auto& part : parts) {
      part.arena.Move(inner_input.allocator);
    }
  }

  static void Finalize(Vector& states,
                       AggregateFinalizeInputData& finalize_input_data,
                       Vector& result, idx_t count, const idx_t offset) {
    auto& order_bind =
      downCast<SortedAggregateBindData>(*finalize_input_data.bind_data);
    D_ASSERT(finalize_input_data.local_state);
    auto& finalize_state =
      downCast<SortedAggregateFinalizeState>(*finalize_input_data.local_state);

    const auto& inner = order_bind.function;
    const auto inner_bind = order_bind.bind_info.get();
    const auto& callbacks = inner.GetCallbacks();
    AggregateFinalizeInputData inner_input(
      inner, inner_bind, finalize_input_data.allocator,
      finalize_state.inner_local_state.get());

    const auto state_size = finalize_state.state_size;
    auto& inner_states = finalize_state.inner_states;
    inner_states.resize(
      std::max<idx_t>(inner_states.size(), count * state_size));
    Vector inner_pointers(LogicalType::POINTER,
                          std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
    SetStateAddresses(inner_pointers, inner_states.data(), state_size, count);
    const auto* const pointers =
      FlatVector::GetData<data_ptr_t>(inner_pointers);

    std::vector<const LinkedList*> groups;
    groups.reserve(count);
    const auto state_values = states.Values<SortedAggregateState*>();
    for (idx_t i = 0; i < count; ++i) {
      groups.push_back(&state_values[i].GetValueUnsafe()->linked_list);
    }
    for (idx_t begin = 0; begin < count;) {
      order_bind.context.InterruptCheck();
      const auto bytes = order_bind.buffered_funcs.NestedBytes(*groups[begin]);
      const auto is_large =
        finalize_state.IsLarge(groups[begin]->total_capacity, bytes);
      const auto next =
        std::span<const LinkedList* const>(groups).subspan(begin);
      const auto buffered =
        is_large ? next.first(1) : finalize_state.Buffer(next);
      const auto batch = buffered.size();
      FlatVector::SetSize(inner_pointers, count_t(batch));
      const AggregateStates live_states(inner, inner_bind, inner_pointers,
                                        batch, finalize_input_data.allocator);
      const absl::Cleanup flatten = [&] {
        inner_pointers.SetVectorType(VectorType::FLAT_VECTOR);
      };
      if (is_large) {
        UpdateLargeGroup(finalize_state, inner_input, *groups[begin], bytes,
                         pointers[0]);
      } else if (finalize_state.buffered_rows != 0) {
        Update(finalize_state, inner_input, buffered, pointers[0]);
      }
      inner_pointers.SetVectorType(states.GetVectorType());
      callbacks.GetStateFinalizeCallback()(inner_pointers, inner_input, result,
                                           batch, offset + begin);
      begin += batch;
    }
    result.Verify();
  }
};

//! The exported state of a sorted aggregate is its buffer of values: a
//! LIST<buffered_struct>.
AggregateStateLayout SortedAggregateGetStateType(AggregateLayoutInput& input) {
  auto& bind_data = downCast<SortedAggregateBindData>(*input.bind_data);
  AggregateStateLayout layout;
  layout.type = LogicalType::LIST(bind_data.buffered_struct_type);
  layout.total_state_size = AlignValue<idx_t>(sizeof(SortedAggregateState));
  layout.field = BuildStateField<StateListType<StateReturnType>>();
  AggregateStateField::PopulateListFunctions(layout.type, layout.field);
  return layout;
}

//! Builds the sorted aggregate wrapper AggregateFunction (shared by the forward
//! export path and the re-bind path).
AggregateFunction CreateSortedAggregateWrapper(
  const Identifier& name, const std::vector<LogicalType>& arguments,
  const LogicalType& return_type, FunctionNullHandling null_handling) {
  AggregateFunction ordered_aggregate(
    name, arguments, return_type,
    AggregateFunction::StateSize<SortedAggregateState>,
    AggregateFunction::StateInitialize<SortedAggregateState, ListFunction>,
    SortedAggregateFunction::ScatterUpdate,
    ListCombineFunction<SortedAggregateFunction>,
    SortedAggregateFunction::Finalize, null_handling, nullptr, nullptr, nullptr,
    nullptr, SortedAggregateFunction::WindowBatch);
  ordered_aggregate.SetInitLocalStateFinalizeCallback(
    SortedAggregateFinalizeState::Init);
  ordered_aggregate.SetStructStateExport(SortedAggregateGetStateType);
  return ordered_aggregate;
}

}  // namespace

void FunctionBinder::GetSortedAggregateStateLayout(
  const BoundAggregateExpression& expr, LogicalType& buffer_struct,
  std::vector<SortedAggregateStateOrder>& orders, idx_t& argument_count) {
  D_ASSERT(expr.GetOrderBys());
  argument_count = expr.GetChildren().size();
  buffer_struct = BufferStructType(
    MapSortedColumns(expr.GetChildren(), expr.GetOrderBys()->orders, orders));
}

ResolvedFunction<AggregateFunction> FunctionBinder::BindSortedAggregateState(
  ClientContext& context, const BoundAggregateFunction& inner_function,
  std::unique_ptr<FunctionData> inner_bind_info,
  const LogicalType& buffer_struct,
  const std::vector<SortedAggregateStateOrder>& orders, idx_t argument_count) {
  // the leading buffered columns are passed to the inner aggregate as-is - they
  // must have its argument types
  auto& buffer_columns = StructType::GetChildTypes(buffer_struct);
  auto& inner_arguments = inner_function.GetArguments();
  if (argument_count != inner_arguments.size() ||
      argument_count > buffer_columns.size()) {
    throw BinderException(
      "Aggregate state for %s has %llu state columns, expected at least %llu",
      inner_function.GetName(), (uint64_t)buffer_columns.size(),
      (uint64_t)inner_arguments.size());
  }
  for (idx_t i = 0; i < argument_count; i++) {
    if (inner_arguments[i].IsComplete() &&
        buffer_columns[i].second != inner_arguments[i]) {
      throw BinderException(
        "Aggregate state for %s has state column %llu of type %s, expected %s",
        inner_function.GetName(), (uint64_t)i,
        buffer_columns[i].second.ToString(), inner_arguments[i].ToString());
    }
  }
  const auto null_handling = inner_function.GetNullHandling();
  auto bind_data = std::make_unique<SortedAggregateBindData>(
    context, inner_function, std::move(inner_bind_info), buffer_struct, orders,
    argument_count);
  // the wrapper consumes the buffered columns (the struct fields)
  std::vector<LogicalType> arguments;
  for (const auto& child : StructType::GetChildTypes(buffer_struct)) {
    arguments.emplace_back(child.second);
  }
  return {.function = CreateSortedAggregateWrapper(
            inner_function.GetName(), arguments, inner_function.GetReturnType(),
            null_handling),
          .bind_data = std::move(bind_data)};
}

void FunctionBinder::BindSortedAggregate(
  ClientContext& context, BoundAggregateExpression& expr,
  const std::vector<std::unique_ptr<Expression>>& groups,
  optional_ptr<std::vector<GroupingSet>> grouping_sets) {
  if (!expr.GetOrderBys() || expr.GetOrderBys()->orders.empty() ||
      expr.GetChildren().empty()) {
    // not a sorted aggregate: return
    return;
  }
  // the exported state buffers the values, so the ORDER BY must be preserved
  // verbatim - skip the simplification
  const bool state_export =
    expr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT;
  if (!state_export && Settings::Get<EnableOptimizerSetting>(context)) {
    if (expr.GetOrderBysMutable()->Simplify(groups, grouping_sets)) {
      expr.GetOrderBysMutable().reset();
      return;
    }
  }
  auto& bound_function = expr.Function();
  auto& children = expr.GetChildrenMutable();
  auto& order_bys = *expr.GetOrderBysMutable();

  std::unique_ptr<SortedAggregateBindData> sorted_bind;
  if (state_export) {
    const auto& buffer = ListType::GetChildType(expr.GetReturnType());
    const auto& fields = StructType::GetChildTypes(buffer);
    const auto keys =
      ExportAggregateFunction::GetSortedStateOrders(expr.GetReturnType());
    const auto argument_count = children.size();
    SDB_ENSURE(
      argument_count <= fields.size() && keys.size() == order_bys.orders.size(),
      "the state of an ordered aggregate doesn't match its ORDER BY");
    children.resize(fields.size());
    for (size_t i = 0; i < keys.size(); ++i) {
      if (keys[i].column >= argument_count) {
        children[keys[i].column] = std::move(order_bys.orders[i].expression);
      }
    }
    // the statistics optimizer may have narrowed the buffered column types
    // since the exported type was fixed at bind time (e.g. a small-range group
    // column INTEGER->TINYINT) - cast them back so the buffer matches its
    // declared type. The widening preserves sort order.
    for (size_t i = 0; i < children.size(); ++i) {
      const auto& type = fields[i].second;
      if (children[i]->GetReturnType() != type) {
        children[i] = BoundCastExpression::AddCastToType(
          context, std::move(children[i]), type);
      }
    }
    sorted_bind = std::make_unique<SortedAggregateBindData>(
      context, bound_function, std::move(expr.BindInfoMutable()), buffer, keys,
      argument_count);
  } else {
    sorted_bind = std::make_unique<SortedAggregateBindData>(context, expr);
    if (!sorted_bind->sorted_on_args) {
      // The arguments are the children plus the sort columns.
      for (auto& order : order_bys.orders) {
        children.emplace_back(std::move(order.expression));
      }
    }
  }

  std::vector<LogicalType> arguments;
  arguments.reserve(children.size());
  for (const auto& child : children) {
    arguments.emplace_back(child->GetReturnType());
  }

  // Replace the aggregate with the wrapper
  auto ordered_aggregate = CreateSortedAggregateWrapper(
    bound_function.GetName(), arguments, bound_function.GetReturnType(),
    bound_function.GetNullHandling());

  expr.FunctionMutable().ReplaceImplementation(ordered_aggregate);
  expr.BindInfoMutable() = std::move(sorted_bind);
  expr.GetOrderBysMutable().reset();

  if (state_export) {
    // wire the export onto the wrapper - the AGGREGATE_STATE return type was
    // already set at bind time
    ExportAggregateFunction::SetStateExport(expr, expr.GetReturnType());
  }
}

void FunctionBinder::BindSortedAggregate(ClientContext& context,
                                         BoundWindowExpression& expr) {
  // Make implicit orderings explicit
  auto& aggregate = *expr.AggregateFunction();
  if (aggregate.GetOrderDependent() ==
        AggregateOrderDependent::ORDER_DEPENDENT &&
      expr.ArgOrders().empty()) {
    for (auto& order : expr.OrderBy()) {
      const auto type = order.type;
      const auto null_order = order.null_order;
      auto expression = order.expression->Copy();
      expr.ArgOrdersMutable().emplace_back(type, null_order,
                                           std::move(expression));
    }
  }

  if (expr.ArgOrders().empty() || expr.GetChildren().empty()) {
    // not a sorted aggregate: return
    return;
  }
  // Remove unnecessary ORDER BY clauses and return if nothing remains
  if (Settings::Get<EnableOptimizerSetting>(context)) {
    if (BoundOrderModifier::Simplify(expr.ArgOrdersMutable(),
                                     expr.PartitionsMutable(), nullptr)) {
      expr.ArgOrdersMutable().clear();
      return;
    }
  }
  auto& children = expr.GetChildrenMutable();
  auto& arg_orders = expr.ArgOrdersMutable();
  auto sorted_bind = std::make_unique<SortedAggregateBindData>(context, expr);

  if (!sorted_bind->sorted_on_args) {
    // The arguments are the children plus the sort columns.
    for (auto& order : arg_orders) {
      children.emplace_back(std::move(order.expression));
    }
  }

  std::vector<LogicalType> arguments;
  arguments.reserve(children.size());
  for (const auto& child : children) {
    arguments.emplace_back(child->GetReturnType());
  }

  // Replace the aggregate with the wrapper
  AggregateFunction ordered_aggregate(
    aggregate.GetName(), arguments, aggregate.GetReturnType(),
    AggregateFunction::StateSize<SortedAggregateState>,
    AggregateFunction::StateInitialize<SortedAggregateState, ListFunction>,
    SortedAggregateFunction::ScatterUpdate,
    ListCombineFunction<SortedAggregateFunction>,
    SortedAggregateFunction::Finalize, aggregate.GetNullHandling(), nullptr,
    nullptr, nullptr, nullptr, SortedAggregateFunction::WindowBatch);
  ordered_aggregate.SetWindowCallback(SortedAggregateFunction::Window);
  ordered_aggregate.SetInitLocalStateFinalizeCallback(
    SortedAggregateFinalizeState::Init);

  aggregate.ReplaceImplementation(ordered_aggregate);
  expr.BindInfoMutable() = std::move(sorted_bind);
  expr.ArgOrdersMutable().clear();
}

}  // namespace duckdb
