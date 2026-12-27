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

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <limits>
#include <utility>

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/sorting/sort.hpp"
#include "iresearch/common/types/list_segment.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/function/aggregate/aggregate_runs.hpp"
#include "iresearch/function/aggregate/list_aggregate.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/aggregate_state_layout.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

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
      scan_cols.emplace_back(i + 1);
      scan_types.emplace_back(buffered_types[i]);
    }
    for (idx_t o = 0; o < order_spec.size(); o++) {
      if (order_spec[o].column >= argument_count) {
        buffered_cols[order_spec[o].column] = argument_count + o;
      }
    }
    sorted_on_args = (buffered_types.size() == argument_count);
    BuildSort(order_spec);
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
    for (idx_t i = 0; i < argument_count; i++) {
      scan_cols.emplace_back(i + 1);
      scan_types.emplace_back(buffered_types[i]);
    }
    sorted_on_args = (argument_count == buffered_types.size());
    BuildSort(order_spec);
  }

  //! Builds the sort once the buffered columns and per-key (column, modifiers)
  //! are known: prefixes the group number, lays out the buffered struct and
  //! creates the sort. Sort keys reference buffered columns, offset by the
  //! prefix.
  void BuildSort(const std::vector<SortedAggregateStateOrder>& order_spec) {
    sort_types.emplace_back(LogicalType::USMALLINT);
    orders.emplace_back(
      OrderType::ASCENDING, OrderByNullType::NULLS_FIRST,
      std::make_unique<BoundReferenceExpression>(LogicalType::USMALLINT, 0U));
    for (const auto& buffered_type : buffered_types) {
      sort_types.emplace_back(buffered_type);
    }
    buffered_struct_type = BufferStructType(buffered_types);
    GetSegmentDataFunctions(buffered_funcs, buffered_struct_type);
    for (const auto& entry : order_spec) {
      orders.emplace_back(entry.order_type, entry.null_order,
                          std::make_unique<BoundReferenceExpression>(
                            buffered_types[entry.column],
                            UnsafeNumericCast<idx_t>(entry.column + 1)));
      order_cols.emplace_back(entry.column);
      order_types.emplace_back(buffered_types[entry.column]);
      order_modifiers.emplace_back(entry.order_type, entry.null_order);
    }
    sort = std::make_shared<Sort>(context, orders, sort_types, scan_cols);
  }

  SortedAggregateBindData(const SortedAggregateBindData& other)
    : FunctionData(other),
      context(other.context),
      function(other.function),
      sort_types(other.sort_types),
      scan_cols(other.scan_cols),
      scan_types(other.scan_types),
      sort(other.sort),
      buffered_cols(other.buffered_cols),
      buffered_types(other.buffered_types),
      buffered_struct_type(other.buffered_struct_type),
      buffered_funcs(other.buffered_funcs),
      order_cols(other.order_cols),
      order_types(other.order_types),
      order_modifiers(other.order_modifiers),
      sorted_on_args(other.sorted_on_args),
      threshold(other.threshold) {
    if (other.bind_info) {
      bind_info = other.bind_info->Copy();
    }
    for (auto& order : other.orders) {
      orders.emplace_back(order.Copy());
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
    if (function != other.function) {
      return false;
    }
    if (orders.size() != other.orders.size()) {
      return false;
    }
    for (size_t i = 0; i < orders.size(); ++i) {
      if (!orders[i].Equals(other.orders[i])) {
        return false;
      }
    }
    return true;
  }

  ClientContext& context;
  BoundAggregateFunction function;
  std::unique_ptr<FunctionData> bind_info;

  //! The sort expressions (all references as the expressions have been
  //! computed)
  std::vector<BoundOrderByNode> orders;
  //! The types of the sunk columns
  std::vector<LogicalType> sort_types;
  //! The sorted columns that have the arguments
  std::vector<column_t> scan_cols;
  //! The types of the sunk columns
  std::vector<LogicalType> scan_types;
  //! The immutable shared sort specification
  std::shared_ptr<const Sort> sort;

  //! The mapping from inputs to buffered columns
  std::vector<column_t> buffered_cols;
  //! The schema of the buffered data
  std::vector<LogicalType> buffered_types;
  //! The struct type holding one buffered row
  LogicalType buffered_struct_type;
  //! The linked list functions for the buffered rows
  ListSegmentFunctions buffered_funcs;
  std::vector<column_t> order_cols;
  std::vector<LogicalType> order_types;
  std::vector<OrderModifiers> order_modifiers;
  //! Can we just use the inputs for sorting?
  bool sorted_on_args = true;

  //! The sort flush threshold
  const idx_t threshold;
};

//! The sorted aggregate buffers its input rows in a linked list of structs,
//! sharing the "list" callbacks
struct SortedAggregateState : ListAggState {};

//! Caches the chunks, contexts and inner aggregate states used while finalizing
//! the groups of a sorted aggregate. When the caller provides a local state
//! slot (e.g. the hash table scan), this state survives across finalize calls
//! instead of being re-instantiated for every result chunk.
struct SortedAggregateFinalizeState : FunctionLocalState {
  static idx_t StateSize(const SortedAggregateBindData& order_bind) {
    AggregateStateInput input(order_bind.function, order_bind.bind_info.get());
    return AlignValue<idx_t>(
      order_bind.function.GetCallbacks().GetStateSizeCallback()(input));
  }

  explicit SortedAggregateFinalizeState(
    const SortedAggregateBindData& order_bind)
    : thread(order_bind.context),
      context(order_bind.context, thread, nullptr),
      state_size(StateSize(order_bind)),
      agg_states(LogicalType::POINTER, STANDARD_VECTOR_SIZE),
      order(STANDARD_VECTOR_SIZE) {
    auto& buffer_allocator =
      BufferManager::GetBufferManager(order_bind.context).GetBufferAllocator();
    rows.Initialize(buffer_allocator, {order_bind.buffered_struct_type});
    arguments.InitializeEmpty(order_bind.scan_types);
    order_columns.InitializeEmpty(order_bind.order_types);
    sort_keys.Initialize(buffer_allocator, {LogicalType::BLOB});

    // The local state of the inner aggregate's finalize is kept alive across
    // finalize calls as well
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

  void InitializeSort(const SortedAggregateBindData& order_bind) {
    if (scanned.ColumnCount()) {
      return;
    }
    auto& buffer_allocator =
      BufferManager::GetBufferManager(order_bind.context).GetBufferAllocator();
    scanned.Initialize(buffer_allocator, order_bind.scan_types);
    prefixed.Initialize(buffer_allocator, order_bind.sort_types);
  }

  void ReserveStates(idx_t count) {
    if (count <= state_count) {
      return;
    }
    agg_memory = std::make_unique_for_overwrite<data_t[]>(count * state_size);
    auto* pointers = FlatVector::GetDataMutable<data_ptr_t>(agg_states);
    for (idx_t i = 0; i < count; ++i) {
      pointers[i] = agg_memory.get() + i * state_size;
    }
    state_count = count;
  }

  //! The execution context for the sort operator
  ThreadContext thread;
  ExecutionContext context;
  InterruptState interrupt;
  //! The buffered rows of (possibly many) groups
  DataChunk rows;
  ListSegmentScanState scan;
  DataChunk arguments;
  DataChunk order_columns;
  DataChunk sort_keys;
  std::array<absl::uint128, STANDARD_VECTOR_SIZE> sort_rows;
  //! The chunk for scanning the sorted data
  DataChunk scanned;
  //! The sink chunk holding the buffered rows prefixed with the group number
  DataChunk prefixed;
  //! The states of the inner aggregate
  const idx_t state_size;
  idx_t state_count = 0;
  std::unique_ptr<data_t[]> agg_memory;
  Vector agg_states;
  AggregateRuns runs;
  SelectionVector order;
  //! The local state used by the inner aggregate's finalize (may be null)
  std::unique_ptr<FunctionLocalState> inner_local_state;
};

class SortedGroupFinalizer {
 public:
  SortedGroupFinalizer(AggregateFinalizeInputData& input,
                       VectorType states_type, Vector& result, idx_t offset)
    : _bind(downCast<SortedAggregateBindData>(*input.bind_data)),
      _state(downCast<SortedAggregateFinalizeState>(*input.local_state)),
      _callbacks(_bind.function.GetCallbacks()),
      _inner_input(_bind.function, _bind.bind_info.get(), input.allocator,
                   _state.inner_local_state.get()),
      _states_type(states_type),
      _result(result),
      _next_result(offset) {
    _state.runs.Clear();
    _state.rows.Reset();
  }

  ~SortedGroupFinalizer() { DestroyStates(); }

  void Add(const LinkedList& list) {
    const auto rows = list.total_capacity;
    if (rows > STANDARD_VECTOR_SIZE) {
      FinalizeChunk();
      SinkLarge(list);
      return;
    }
    if (!_rows_left.empty()) {
      FinalizeLarge();
    }
    if (_small_groups == STANDARD_VECTOR_SIZE ||
        _state.runs.Rows() + rows > STANDARD_VECTOR_SIZE) {
      FinalizeChunk();
    }
    if (rows) {
      auto& functions = _bind.buffered_funcs;
      functions.InitializeScan(list, _state.scan);
      functions.scan_data(functions, _state.scan, rows, _state.rows.data[0],
                          _state.runs.Rows());
      _state.runs.Add(
        FlatVector::GetData<data_ptr_t>(_state.agg_states)[_small_groups],
        rows);
    }
    ++_small_groups;
  }

  void Finish() {
    FinalizeChunk();
    if (!_rows_left.empty()) {
      FinalizeLarge();
    }
  }

 private:
  void CreateStates(idx_t count) {
    AggregateStateInput input(_bind.function, _bind.bind_info.get());
    _callbacks.GetStateInitCallback()(
      input, FlatVector::GetDataMutable<data_ptr_t>(_state.agg_states), count);
    _created_states = count;
  }

  void DestroyStates() {
    const auto count = std::exchange(_created_states, 0);
    if (count && _callbacks.HasStateDestructorCallback()) {
      _callbacks.GetStateDestructorCallback()(_state.agg_states, _inner_input,
                                              count);
    }
  }

  void FinalizeStates() {
    const auto count = _created_states;
    _state.agg_states.SetVectorType(_states_type);
    absl::Cleanup restore = [&] {
      _state.agg_states.SetVectorType(VectorType::FLAT_VECTOR);
    };
    _callbacks.GetStateFinalizeCallback()(_state.agg_states, _inner_input,
                                          _result, count, _next_result);
    DestroyStates();
    _next_result += count;
  }

  void FinalizeChunk() {
    if (!_small_groups) {
      return;
    }
    CreateStates(std::exchange(_small_groups, 0));
    auto& runs = _state.runs;
    if (const auto rows = runs.Rows()) {
      auto& columns = StructVector::GetEntries(_state.rows.data[0]);
      for (auto& column : columns) {
        FlatVector::SetSize(column, count_t(rows));
      }
      auto& arguments = _state.arguments;
      const bool reordered = runs.Runs() != rows && SortRuns(columns, rows);
      for (column_t i = 0; i < arguments.ColumnCount(); ++i) {
        if (reordered) {
          arguments.data[i].Slice(columns[i], _state.order, rows);
        } else {
          arguments.data[i].Reference(columns[i]);
        }
      }
      runs.Update(_bind.function, _inner_input, arguments.data.data(),
                  arguments.ColumnCount());
      runs.Clear();
      _state.rows.Reset();
    }
    FinalizeStates();
  }

  bool SortRuns(const std::vector<Vector>& columns, idx_t rows) {
    for (idx_t i = 0; i < _bind.order_cols.size(); ++i) {
      _state.order_columns.data[i].Reference(columns[_bind.order_cols[i]]);
    }
    _state.order_columns.SetChildCardinality(rows);
    _state.sort_keys.Reset();
    CreateSortKeyHelpers::CreateSortKey(
      _state.order_columns, _bind.order_modifiers, _state.sort_keys.data[0]);
    const auto* keys = FlatVector::GetData<string_t>(_state.sort_keys.data[0]);
    constexpr auto kKeyBytes = string_t::INLINE_LENGTH;
    static_assert(kKeyBytes == sizeof(uint64_t) + sizeof(uint32_t));
    auto* sorted = _state.sort_rows.data();
    bool longer = false;
    for (idx_t row = 0; row < rows; ++row) {
      const auto* key = keys[row].GetData();
      sorted[row] = absl::MakeUint128(
        absl::big_endian::Load64(key),
        uint64_t{absl::big_endian::Load32(key + sizeof(uint64_t))} << 32 | row);
      longer |= keys[row].GetSize() > kKeyBytes;
    }
    const auto row_of = [](const absl::uint128& entry) {
      return static_cast<sel_t>(absl::Uint128Low64(entry));
    };
    const auto less = [&](const absl::uint128& left,
                          const absl::uint128& right) {
      if ((left >> 32) != (right >> 32)) {
        return left < right;
      }
      const auto order =
        keys[row_of(left)].AsView().compare(keys[row_of(right)].AsView());
      return order != 0 ? order < 0 : row_of(left) < row_of(right);
    };
    bool moved = false;
    for (idx_t run = 0; run < _state.runs.Runs(); ++run) {
      auto* begin = sorted + _state.runs.Start(run);
      auto* end = sorted + _state.runs.Start(run + 1);
      if (longer ? !std::is_sorted(begin, end, less)
                 : !std::is_sorted(begin, end)) {
        longer ? std::sort(begin, end, less) : std::sort(begin, end);
        moved = true;
      }
    }
    if (moved) {
      std::transform(sorted, sorted + rows, _state.order.data(), row_of);
    }
    return moved;
  }

  void SinkLarge(const LinkedList& list) {
    auto& sort = *_bind.sort;
    if (_rows_left.empty()) {
      _state.InitializeSort(_bind);
      _global_sink = sort.GetGlobalSinkState(_bind.context);
      _local_sink = sort.GetLocalSinkState(_state.context);
    }
    auto& prefixed = _state.prefixed;
    std::fill_n(FlatVector::GetDataMutable<uint16_t>(prefixed.data[0]),
                STANDARD_VECTOR_SIZE,
                UnsafeNumericCast<uint16_t>(_rows_left.size()));
    _rows_left.push_back(list.total_capacity);
    _sunk_rows += list.total_capacity;

    auto& rows = _state.rows;
    auto& functions = _bind.buffered_funcs;
    functions.InitializeScan(list, _state.scan);
    OperatorSinkInput sink{*_global_sink, *_local_sink, _state.interrupt};
    while (const auto count = functions.Scan(_state.scan, rows.data[0])) {
      FlatVector::SetSize(prefixed.data[0], count_t(count));
      auto& columns = StructVector::GetEntries(rows.data[0]);
      for (column_t i = 0; i < columns.size(); ++i) {
        prefixed.data[i + 1].Reference(columns[i]);
        FlatVector::SetSize(prefixed.data[i + 1], count_t(count));
      }
      sort.Sink(_state.context, prefixed, sink);
      rows.Reset();
    }
    if (_sunk_rows >= _bind.threshold ||
        _rows_left.size() > std::numeric_limits<uint16_t>::max()) {
      FinalizeLarge();
    }
  }

  void FinalizeLarge() {
    auto& sort = *_bind.sort;
    OperatorSinkCombineInput combine{*_global_sink, *_local_sink,
                                     _state.interrupt};
    sort.Combine(_state.context, combine);
    OperatorSinkFinalizeInput finalize{*_global_sink, _state.interrupt};
    sort.Finalize(_bind.context, finalize);
    auto global_source =
      sort.GetGlobalSourceState(_bind.context, *_global_sink);
    auto local_source =
      sort.GetLocalSourceState(_state.context, *global_source);
    OperatorSourceInput source{*global_source, *local_source, _state.interrupt};

    auto& scanned = _state.scanned;
    auto& arguments = _state.arguments;
    auto& runs = _state.runs;
    auto* const inner = FlatVector::GetData<data_ptr_t>(_state.agg_states)[0];
    idx_t group = 0;
    CreateStates(1);
    for (;;) {
      scanned.Reset();
      if (sort.GetData(_state.context, scanned, source) ==
          SourceResultType::FINISHED) {
        break;
      }
      for (idx_t consumed = 0; consumed < scanned.size();) {
        if (!_rows_left[group]) {
          FinalizeStates();
          CreateStates(1);
          ++group;
        }
        const auto count =
          std::min(_rows_left[group], scanned.size() - consumed);
        for (column_t i = 0; i < arguments.ColumnCount(); ++i) {
          arguments.data[i].Slice(scanned.data[i], consumed, consumed + count);
        }
        runs.Clear();
        runs.Add(inner, count);
        runs.Update(_bind.function, _inner_input, arguments.data.data(),
                    arguments.ColumnCount());
        consumed += count;
        _rows_left[group] -= count;
      }
    }
    runs.Clear();
    FinalizeStates();
    _rows_left.clear();
    _sunk_rows = 0;
  }

  const SortedAggregateBindData& _bind;
  SortedAggregateFinalizeState& _state;
  const AggregateFunctionCallbacks& _callbacks;
  AggregateFinalizeInputData _inner_input;
  const VectorType _states_type;
  Vector& _result;
  idx_t _next_result;
  idx_t _small_groups = 0;
  idx_t _created_states = 0;
  std::vector<idx_t> _rows_left;
  idx_t _sunk_rows = 0;
  std::unique_ptr<GlobalSinkState> _global_sink;
  std::unique_ptr<LocalSinkState> _local_sink;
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

  static void Finalize(Vector& states,
                       AggregateFinalizeInputData& finalize_input_data,
                       Vector& result, idx_t count, const idx_t offset) {
    // The local state holds the chunks and contexts - callers can keep it alive
    // across finalize calls so they do not have to be re-instantiated for every
    // finalize call
    D_ASSERT(finalize_input_data.local_state);
    downCast<SortedAggregateFinalizeState>(*finalize_input_data.local_state)
      .ReserveStates(std::min<idx_t>(count, STANDARD_VECTOR_SIZE));
    SortedGroupFinalizer finalizer{
      finalize_input_data,
      states.GetVectorType() == VectorType::CONSTANT_VECTOR
        ? VectorType::CONSTANT_VECTOR
        : VectorType::FLAT_VECTOR,
      result, offset};
    const auto groups = states.Values<SortedAggregateState*>();
    for (idx_t i = 0; i < count; ++i) {
      finalizer.Add(groups[i].GetValueUnsafe()->linked_list);
    }
    finalizer.Finish();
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

  if (state_export) {
    // the statistics optimizer may have narrowed the buffered column types
    // since the exported type was fixed at bind time (e.g. a small-range group
    // column INTEGER->TINYINT) - cast them back so the buffer matches its
    // declared type. The widening preserves sort order; casting reused columns
    // to the same type keeps matching.
    LogicalType plan_struct;
    std::vector<SortedAggregateStateOrder> order_columns;
    idx_t argument_count;
    GetSortedAggregateStateLayout(expr, plan_struct, order_columns,
                                  argument_count);
    auto& logical_fields =
      StructType::GetChildTypes(ListType::GetChildType(expr.GetReturnType()));
    auto cast_to = [&](std::unique_ptr<Expression>& e,
                       const LogicalType& type) {
      if (e->GetReturnType() != type) {
        e = BoundCastExpression::AddCastToType(context, std::move(e), type);
      }
    };
    for (idx_t i = 0; i < children.size() && i < logical_fields.size(); i++) {
      cast_to(children[i], logical_fields[i].second);
    }
    for (idx_t o = 0; o < order_bys.orders.size() && o < order_columns.size();
         o++) {
      cast_to(order_bys.orders[o].expression,
              logical_fields[order_columns[o].column].second);
    }
  }

  auto sorted_bind = std::make_unique<SortedAggregateBindData>(context, expr);

  if (!sorted_bind->sorted_on_args) {
    // The arguments are the children plus the sort columns.
    for (auto& order : order_bys.orders) {
      children.emplace_back(std::move(order.expression));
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
