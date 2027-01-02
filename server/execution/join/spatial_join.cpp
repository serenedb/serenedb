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

#include "server/execution/join/spatial_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/join/comparison_join.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

using irs::geo::ShapeJoin;
using irs::geo::ShapePair;

constexpr idx_t kShape = DConstants::INVALID_INDEX;

const SelectionVector& InOrder() {
  return *FlatVector::IncrementalSelectionVector();
}

bool EmitsLeft(JoinType type) {
  return type != JoinType::RIGHT_SEMI && type != JoinType::RIGHT_ANTI;
}

bool EmitsRight(JoinType type) {
  return type != JoinType::SEMI && type != JoinType::ANTI;
}

bool EmitsPairs(JoinType type) { return EmitsLeft(type) && EmitsRight(type); }

struct ComputedShape {
  void Replace(std::unique_ptr<Expression>& expression) const {
    if (shape->GetExpressionClass() == ExpressionClass::BOUND_REF) {
      return;
    }
    if (expression->Equals(*shape)) {
      expression = std::make_unique<BoundReferenceExpression>(
        shape->GetReturnType(), index);
      return;
    }
    ExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<Expression>& child) { Replace(child); });
  }

  std::unique_ptr<Expression> shape;
  idx_t index;
};

class SideReader {
 public:
  SideReader(ClientContext& context, const SpatialJoinSide& side)
    : _executor{context} {
    std::vector<LogicalType> types;
    for (const auto* expression : {side.shape.get(), side.distance.get()}) {
      if (expression) {
        _executor.AddExpression(*expression);
        types.push_back(expression->GetReturnType());
      }
    }
    _values.Initialize(context, types);
  }

  void Read(DataChunk& input) {
    _values.Reset();
    _executor.Execute(input, _values);
    if (_values.ColumnCount() == 1) {
      return;
    }
    const VectorIterator<double> distances{_values.data[1]};
    for (idx_t row = 0; row != input.size(); ++row) {
      _distances[row] = distances[row].IsValid()
                          ? distances[row].GetValueUnsafe()
                          : std::numeric_limits<double>::quiet_NaN();
    }
  }

  const Vector& Shapes() const noexcept { return _values.data[0]; }
  const double* Distances() const noexcept {
    return _values.ColumnCount() == 1 ? nullptr : _distances.data();
  }

 private:
  ExpressionExecutor _executor;
  DataChunk _values;
  std::array<double, STANDARD_VECTOR_SIZE> _distances;
};

class SpatialJoinGlobalSinkState final : public GlobalSinkState {
 public:
  SpatialJoinGlobalSinkState(ClientContext& context,
                             const PhysicalSpatialJoin& op)
    : shapes{ShapeJoin::Of(op.conditions.rule, op.layout->GetOffsets()[0])},
      rows{BufferManager::GetBufferManager(context), op.layout,
           MemoryTag::EXTENSION} {}

  std::unique_ptr<ShapeJoin> shapes;
  TupleDataCollection rows;
  absl::Mutex combining;
  std::vector<std::unique_ptr<ShapeJoin::Collector>> collectors;
};

class SpatialJoinLocalSinkState final : public LocalSinkState {
 public:
  SpatialJoinLocalSinkState(ClientContext& context,
                            const PhysicalSpatialJoin& op,
                            const SpatialJoinGlobalSinkState& global)
    : keys{context, op.conditions.right},
      rows{BufferManager::GetBufferManager(context), op.layout,
           MemoryTag::EXTENSION},
      collector{global.shapes->StartCollecting(BufferAllocator::Get(context))},
      no_shape{Value::GEO("", op.layout->GetTypes()[0]),
               count_t(STANDARD_VECTOR_SIZE)} {
    rows.InitializeAppend(append,
                          TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
    stored.InitializeEmpty(op.layout->GetTypes());
  }

  SideReader keys;
  TupleDataCollection rows;
  TupleDataAppendState append;
  std::unique_ptr<ShapeJoin::Collector> collector;
  DataChunk stored;
  Vector no_shape;
  SelectionVector found{STANDARD_VECTOR_SIZE};
  std::array<data_ptr_t, STANDARD_VECTOR_SIZE> found_rows;
};

std::unique_ptr<TableFilter> MeetsBox(ClientContext& context,
                                      const irs::geo::FloatBox<2>& box,
                                      const LogicalType& type) {
  std::vector<std::unique_ptr<Expression>> corners;
  for (const auto corner : {box.low[0], box.low[1], box.high[0], box.high[1]}) {
    corners.push_back(
      std::make_unique<BoundConstantExpression>(Value::DOUBLE(corner)));
  }
  const auto envelope =
    GetBuiltinScalarFunction(
      context, "st_makeenvelope",
      std::vector<LogicalType>(corners.size(), LogicalType::DOUBLE))
      ->Bind(context, std::move(corners));
  std::vector<std::unique_ptr<Expression>> shapes;
  shapes.push_back(std::make_unique<BoundReferenceExpression>(type, 0));
  shapes.push_back(std::make_unique<BoundConstantExpression>(
    ExpressionExecutor::EvaluateScalar(context, *envelope)));
  auto meets = std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(GetBuiltinScalarFunction(
      context, "st_intersects_extent",
      {LogicalType::GEOMETRY(), LogicalType::GEOMETRY()})),
    std::move(shapes), nullptr);
  return std::make_unique<ExpressionFilter>(
    CreateOptionalFilterExpression(std::move(meets), type));
}

class PairFilterState {
 public:
  PairFilterState(ClientContext& context,
                  const PhysicalSpatialJoin::PairFilter& filter)
    : _filter{filter}, _executor{context} {
    if (!filter.condition) {
      return;
    }
    _executor.AddExpression(*filter.condition);
    std::vector<LogicalType> types;
    types.reserve(filter.columns.size());
    for (const auto& column : filter.columns) {
      types.push_back(column.type);
    }
    _pairs.Initialize(context, types);
  }

  bool IsEmpty() const noexcept { return !_filter.condition; }

  template<typename Fill>
  size_t Keep(std::span<ShapePair> pairs, Fill&& fill) {
    _pairs.Reset();
    for (size_t at = 0; at != _filter.columns.size(); ++at) {
      fill(_filter.columns[at], _pairs.data[at]);
    }
    _pairs.SetCardinalityUnsafe(pairs.size());
    const auto kept = _executor.SelectExpression(_pairs, _kept);
    for (idx_t at = 0; at != kept; ++at) {
      pairs[at] = pairs[_kept.get_index(at)];
    }
    return kept;
  }

 private:
  const PhysicalSpatialJoin::PairFilter& _filter;
  ExpressionExecutor _executor;
  DataChunk _pairs;
  SelectionVector _kept{STANDARD_VECTOR_SIZE};
};

class SpatialJoinOperatorState final : public CachingOperatorState {
 public:
  SpatialJoinOperatorState(ClientContext& context,
                           const PhysicalSpatialJoin& op,
                           const SpatialJoinGlobalSinkState& sink)
    : _op{op},
      _shapes{*sink.shapes},
      _stored{sink.rows},
      _keys{context, op.conditions.left},
      _probe{_shapes.StartProbing()},
      _checker{_shapes.StartChecking()},
      _cheap{context, op.cheap},
      _costly{context, op.costly},
      _counted{context, op.counted} {
    std::vector<LogicalType> types;
    const auto& input = op.children[0].get().GetTypes();
    types.reserve(op.left_output.size());
    for (const auto column : op.left_output) {
      types.push_back(input[column]);
    }
    _left.InitializeEmpty(types);
  }

  bool IsStarted() const noexcept { return _probed != nullptr; }

  void Start(DataChunk& input) {
    _keys.Read(input);
    _probed = &_probe->Begin(_keys.Shapes(), input.size(), _keys.Distances());
    _left.ReferenceColumns(input, _op.left_output);
    _matched.fill(false);
    _is_searched = false;
    _found = 0;
  }

  bool IsDone() const noexcept { return _is_searched && _found == 0; }
  void Finish() noexcept { _probed = nullptr; }

  size_t Search(ClientContext& context, const DataChunk& input) {
    const bool one_per_row = !EmitsRight(_op.join_type);
    while (!_is_searched && _found < STANDARD_VECTOR_SIZE) {
      context.InterruptCheck();
      const auto pairs =
        std::span{_pairs}.subspan(_found, STANDARD_VECTOR_SIZE);
      const auto candidates =
        _probe->Next(pairs, one_per_row ? _matched.data() : nullptr);
      if (candidates == 0) {
        _is_searched = true;
        break;
      }
      const auto kept = Check(input, pairs.first(candidates), one_per_row);
      Confirm(input, pairs.first(kept));
      Mark(pairs.first(kept));
      if (EmitsPairs(_op.join_type)) {
        _found += kept;
      }
    }
    return _found;
  }

  void EmitPairs(DataChunk& chunk) {
    const auto count = std::min<size_t>(_found, STANDARD_VECTOR_SIZE);
    const std::span pairs{_pairs.data(), count};
    Point(pairs);
    chunk.Slice(_left, _rows, count);
    for (size_t at = 0; at != _op.right_output.size(); ++at) {
      Gather(_op.right_output[at], chunk.data[_left.ColumnCount() + at], count);
    }
    _found -= count;
    std::copy_n(_pairs.data() + count, _found, _pairs.data());
  }

  void EmitRows(DataChunk& chunk, idx_t count, bool matched) {
    idx_t size = 0;
    for (idx_t row = 0; row != count; ++row) {
      if (_matched[row] == matched) {
        _rows.set_index(size++, row);
      }
    }
    if (size == 0) {
      return;
    }
    chunk.Slice(_left, _rows, size);
    for (auto at = _left.ColumnCount(); at != chunk.ColumnCount(); ++at) {
      ConstantVector::SetNull(chunk.data[at], count_t(size));
    }
  }

 private:
  size_t Check(const DataChunk& input, std::span<ShapePair> pairs,
               bool one_per_row) {
    size_t kept = pairs.size();
    if (_op.join_type == JoinType::RIGHT_SEMI ||
        _op.join_type == JoinType::RIGHT_ANTI) {
      kept = 0;
      for (const auto pair : pairs) {
        pairs[kept] = pair;
        kept += !LoadRacy(FoundFlagOf(pair.entry));
      }
    }
    kept = Filter(_cheap, input, pairs.first(kept));
    if (_checker) {
      kept = _checker->Keep(*_probed, pairs.first(kept),
                            one_per_row && _costly.IsEmpty());
    }
    return Filter(_costly, input, pairs.first(kept));
  }

  void Confirm(const DataChunk& input, std::span<const ShapePair> pairs) {
    if (_op.conditions.rule.nearest == 0) {
      return;
    }
    if (_counted.IsEmpty()) {
      _probe->Confirm(pairs);
      return;
    }
    _counted_pairs.assign(pairs.begin(), pairs.end());
    const auto counted = Filter(_counted, input, _counted_pairs);
    _probe->Confirm(std::span{_counted_pairs}.first(counted));
  }

  size_t Filter(PairFilterState& filter, const DataChunk& input,
                std::span<ShapePair> pairs) {
    if (filter.IsEmpty() || pairs.empty()) {
      return pairs.size();
    }
    Point(pairs);
    return filter.Keep(pairs, [&](const PhysicalSpatialJoin::PairColumn& column,
                                  Vector& values) {
      if (!column.of_left) {
        Gather(column.column, values, pairs.size());
      } else if (column.column == kShape) {
        values.Slice(_keys.Shapes(), _rows, pairs.size());
      } else {
        values.Slice(input.data[column.column], _rows, pairs.size());
      }
    });
  }

  void Mark(std::span<const ShapePair> pairs) {
    if (EmitsLeft(_op.join_type)) {
      for (const auto& pair : pairs) {
        _matched[pair.row] = true;
      }
    }
    if (PropagatesBuildSide(_op.join_type)) {
      for (const auto& pair : pairs) {
        StoreRacy(FoundFlagOf(pair.entry), true);
      }
    }
  }

  bool& FoundFlagOf(uint32_t entry) const noexcept {
    return *reinterpret_cast<bool*>(_shapes.RowOf(entry) + _op.found_offset);
  }

  void Point(std::span<const ShapePair> pairs) {
    auto* const stored = FlatVector::GetDataMutable<data_ptr_t>(_stored_rows);
    for (size_t at = 0; at != pairs.size(); ++at) {
      _rows.set_index(at, pairs[at].row);
      stored[at] = _shapes.RowOf(pairs[at].entry);
    }
    FlatVector::SetSize(_stored_rows, count_t(pairs.size()));
  }

  void Gather(idx_t column, Vector& values, idx_t count) {
    _stored.Gather(_stored_rows, InOrder(), count, column, values, InOrder(),
                   nullptr);
    FlatVector::SetSize(values, count_t(count));
  }

  const PhysicalSpatialJoin& _op;
  const ShapeJoin& _shapes;
  const TupleDataCollection& _stored;
  SideReader _keys;
  std::unique_ptr<ShapeJoin::Probe> _probe;
  std::unique_ptr<ShapeJoin::Checker> _checker;
  PairFilterState _cheap;
  PairFilterState _costly;
  PairFilterState _counted;
  std::vector<ShapePair> _counted_pairs;
  DataChunk _left;
  SelectionVector _rows{STANDARD_VECTOR_SIZE};
  Vector _stored_rows{LogicalType::POINTER};
  const ShapeJoin::Probed* _probed = nullptr;
  size_t _found = 0;
  bool _is_searched = false;
  std::array<bool, STANDARD_VECTOR_SIZE> _matched;
  std::array<ShapePair, 2 * STANDARD_VECTOR_SIZE> _pairs;
};

class SpatialJoinGlobalSourceState final : public GlobalSourceState {
 public:
  explicit SpatialJoinGlobalSourceState(const PhysicalSpatialJoin& op)
    : rows{downCast<SpatialJoinGlobalSinkState>(*op.sink_state).rows},
      columns{op.right_output} {
    columns.push_back(op.layout->ColumnCount() - 1);
    rows.InitializeScan(scan, columns);
  }

  idx_t MaxThreads() final { return rows.ChunkCount(); }

  TupleDataCollection& rows;
  std::vector<column_t> columns;
  TupleDataParallelScanState scan;
  std::atomic<idx_t> scanned = 0;
};

class SpatialJoinLocalSourceState final : public LocalSourceState {
 public:
  explicit SpatialJoinLocalSourceState(
    const SpatialJoinGlobalSourceState& global) {
    global.rows.InitializeScan(scan, global.columns);
    global.rows.InitializeScanChunk(scan, chunk);
  }

  TupleDataLocalScanState scan;
  DataChunk chunk;
  SelectionVector wanted{STANDARD_VECTOR_SIZE};
};

}  // namespace

PhysicalSpatialJoin::PhysicalSpatialJoin(PhysicalPlan& physical_plan,
                                         LogicalSpatialJoin& op,
                                         PhysicalOperator& left,
                                         PhysicalOperator& right)
  : PhysicalJoin(physical_plan, op, TYPE, op.join_type,
                 op.estimated_cardinality),
    conditions(std::move(op.conditions)),
    filter_targets(std::move(op.filter_targets)) {
  children.emplace_back(left);
  children.emplace_back(right);
  caching_supported = false;

  const auto left_width = left.GetTypes().size();
  const auto& right_types = right.GetTypes();
  const auto width = left_width + right_types.size();
  const std::array computed{
    ComputedShape{conditions.left.shape->Copy(), width},
    ComputedShape{conditions.right.shape->Copy(), width + 1},
  };
  for (auto* expression :
       {&conditions.right.shape, &conditions.right.distance}) {
    if (*expression) {
      ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
        *expression, [&](auto& reference, auto&) {
          reference.IndexMutable() -= left_width;
        });
    }
  }
  std::vector<LogicalType> stored{conditions.right.shape->GetReturnType()};
  irs::containers::FlatHashMap<idx_t, idx_t> places;
  if (conditions.right.shape->GetExpressionClass() ==
      ExpressionClass::BOUND_REF) {
    places.emplace(
      downCast<BoundReferenceExpression>(*conditions.right.shape).Index(), 0);
  }
  const auto store = [&](idx_t column) {
    const auto [place, added] = places.try_emplace(column, stored.size());
    if (added) {
      stored.push_back(right_types[column]);
      stored_columns.push_back(column);
    }
    return place->second;
  };
  if (EmitsLeft(join_type)) {
    left_output = FillProjectionMap(left, op.left_projection_map);
  }
  if (EmitsRight(join_type)) {
    for (const auto column :
         FillProjectionMap(right, op.right_projection_map)) {
      right_output.push_back(store(column));
    }
  }

  const auto filter_of = [&](std::vector<std::unique_ptr<Expression>>& parts) {
    PairFilter filter;
    if (parts.empty()) {
      return filter;
    }
    filter.condition = std::move(parts[0]);
    for (size_t at = 1; at != parts.size(); ++at) {
      filter.condition = std::make_unique<BoundConjunctionExpression>(
        ExpressionType::CONJUNCTION_AND, std::move(filter.condition),
        std::move(parts[at]));
    }
    for (const auto& shape : computed) {
      shape.Replace(filter.condition);
    }
    irs::containers::FlatHashMap<idx_t, idx_t> columns;
    ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
      filter.condition, [&](auto& reference, auto&) {
        auto& index = reference.IndexMutable();
        const auto [place, added] =
          columns.try_emplace(index, filter.columns.size());
        if (added) {
          const bool of_left = index < left_width || index == width;
          filter.columns.push_back({
            .of_left = of_left,
            .column = [&] -> idx_t {
              if (index >= width) {
                return of_left ? kShape : 0;
              }
              return of_left ? index : store(index - left_width);
            }(),
            .type = reference.GetReturnType(),
          });
        }
        index = place->second;
      });
    return filter;
  };
  cheap = filter_of(conditions.cheap);
  costly = filter_of(conditions.costly);
  counted = filter_of(conditions.counted);
  keeps_shapes =
    absl::c_contains(right_output, idx_t{0}) ||
    absl::c_any_of(
      std::array{&cheap, &costly, &counted}, [](const PairFilter* filter) {
        return absl::c_any_of(filter->columns, [](const auto& column) {
          return !column.of_left && column.column == 0;
        });
      });

  if (PropagatesBuildSide(join_type)) {
    stored.emplace_back(LogicalType::BOOLEAN);
  }
  layout = std::make_shared<TupleDataLayout>();
  layout->Initialize(std::move(stored),
                     TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  found_offset = layout->GetOffsets()[layout->ColumnCount() - 1];
}

InsertionOrderPreservingMap<std::string> PhysicalSpatialJoin::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Join Type"] = magic_enum::enum_name(join_type);
  result["Conditions"] = conditions.text;
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

std::unique_ptr<GlobalSinkState> PhysicalSpatialJoin::GetGlobalSinkState(
  ClientContext& context) const {
  for (const auto& target : filter_targets) {
    target.filters->ClearFilters(*this);
  }
  return std::make_unique<SpatialJoinGlobalSinkState>(context, *this);
}

std::unique_ptr<LocalSinkState> PhysicalSpatialJoin::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<SpatialJoinLocalSinkState>(
    context.client, *this, downCast<SpatialJoinGlobalSinkState>(*sink_state));
}

SinkResultType PhysicalSpatialJoin::Sink(ExecutionContext&, DataChunk& chunk,
                                         OperatorSinkInput& input) const {
  auto& state = downCast<SpatialJoinLocalSinkState>(input.local_state);
  state.keys.Read(chunk);
  const auto found = state.collector->Read(state.keys.Shapes(), chunk.size(),
                                           state.keys.Distances());
  const bool keeps_all = PropagatesBuildSide(join_type);
  if (found.empty() && !keeps_all) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  size_t next = 0;
  auto& stored = state.stored;
  const bool with_shapes = keeps_shapes || !state.collector->KnowsShapes();
  if (with_shapes) {
    stored.data[next++].Reference(state.keys.Shapes());
  } else {
    stored.data[next++].Slice(state.no_shape, 0, chunk.size());
  }
  for (const auto column : stored_columns) {
    stored.data[next++].Reference(chunk.data[column]);
  }
  if (keeps_all) {
    stored.data[next++].Reference(Value::BOOLEAN(false), count_t(chunk.size()));
  }
  stored.SetCardinalityUnsafe(chunk.size());
  const auto* const rows =
    FlatVector::GetData<data_ptr_t>(state.append.chunk_state.row_locations);
  if (!keeps_all) {
    for (size_t at = 0; at != found.size(); ++at) {
      state.found.set_index(at, found[at]);
    }
    state.rows.Append(state.append, stored, state.found, found.size());
    state.collector->Add(rows, with_shapes);
    return SinkResultType::NEED_MORE_INPUT;
  }
  state.rows.Append(state.append, stored);
  for (size_t at = 0; at != found.size(); ++at) {
    state.found_rows[at] = rows[found[at]];
  }
  state.collector->Add(state.found_rows.data(), with_shapes);
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalSpatialJoin::Combine(
  ExecutionContext&, OperatorSinkCombineInput& input) const {
  auto& global = downCast<SpatialJoinGlobalSinkState>(input.global_state);
  auto& state = downCast<SpatialJoinLocalSinkState>(input.local_state);
  state.rows.FinishAppend(state.append);
  absl::MutexLock combining{global.combining};
  global.rows.Combine(state.rows);
  global.collectors.push_back(std::move(state.collector));
  return SinkCombineResultType::FINISHED;
}

SinkFinalizeType PhysicalSpatialJoin::Finalize(
  Pipeline&, Event&, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& state = downCast<SpatialJoinGlobalSinkState>(input.global_state);
  auto& shapes = *state.shapes;
  shapes.Finish(state.collectors, BufferAllocator::Get(context),
                irs::On(context));
  state.collectors.clear();
  if (state.rows.Count() == 0 && EmptyResultIfRHSIsEmpty()) {
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }
  if (const auto box = shapes.Bounds()) {
    for (const auto& target : filter_targets) {
      target.filters->PushFilter(*this, target.column,
                                 MeetsBox(context, *box, target.type));
    }
  }
  return SinkFinalizeType::READY;
}

std::unique_ptr<OperatorState> PhysicalSpatialJoin::GetOperatorState(
  ExecutionContext& context) const {
  return std::make_unique<SpatialJoinOperatorState>(
    context.client, *this, downCast<SpatialJoinGlobalSinkState>(*sink_state));
}

OperatorResultType PhysicalSpatialJoin::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState&, OperatorState& operator_state) const {
  if (downCast<SpatialJoinGlobalSinkState>(*sink_state).rows.Count() == 0) {
    return JoinEmptyRight(input, chunk, /*has_null=*/false, &left_output);
  }
  auto& state = downCast<SpatialJoinOperatorState>(operator_state);
  if (!state.IsStarted()) {
    state.Start(input);
  }
  const bool emits_rows = EmitsLeft(join_type) &&
                          join_type != JoinType::INNER &&
                          join_type != JoinType::RIGHT;
  if (state.Search(context.client, input) != 0) {
    state.EmitPairs(chunk);
    if (emits_rows || !state.IsDone()) {
      return OperatorResultType::HAVE_MORE_OUTPUT;
    }
  } else if (emits_rows) {
    state.EmitRows(chunk, input.size(), join_type == JoinType::SEMI);
  }
  state.Finish();
  return OperatorResultType::NEED_MORE_INPUT;
}

std::unique_ptr<GlobalSourceState> PhysicalSpatialJoin::GetGlobalSourceState(
  ClientContext&) const {
  return std::make_unique<SpatialJoinGlobalSourceState>(*this);
}

std::unique_ptr<LocalSourceState> PhysicalSpatialJoin::GetLocalSourceState(
  ExecutionContext&, GlobalSourceState& global) const {
  return std::make_unique<SpatialJoinLocalSourceState>(
    downCast<SpatialJoinGlobalSourceState>(global));
}

SourceResultType PhysicalSpatialJoin::GetDataInternal(
  ExecutionContext&, DataChunk& chunk, OperatorSourceInput& input) const {
  auto& global = downCast<SpatialJoinGlobalSourceState>(input.global_state);
  auto& state = downCast<SpatialJoinLocalSourceState>(input.local_state);
  if (!global.rows.Scan(global.scan, state.scan, state.chunk)) {
    return SourceResultType::FINISHED;
  }
  global.scanned.fetch_add(state.chunk.size(), std::memory_order_relaxed);
  const auto* const found = FlatVector::GetData<bool>(state.chunk.data.back());
  const bool wanted = join_type == JoinType::RIGHT_SEMI;
  idx_t count = 0;
  for (idx_t row = 0; row != state.chunk.size(); ++row) {
    if (found[row] == wanted) {
      state.wanted.set_index(count++, row);
    }
  }
  for (idx_t at = 0; at != left_output.size(); ++at) {
    ConstantVector::SetNull(chunk.data[at], count_t(count));
  }
  for (idx_t at = 0; at != right_output.size(); ++at) {
    chunk.data[left_output.size() + at].Slice(state.chunk.data[at],
                                              state.wanted, count);
  }
  chunk.SetCardinalityUnsafe(count);
  return SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalSpatialJoin::GetProgress(ClientContext&,
                                              GlobalSourceState& source) const {
  const auto& state = downCast<SpatialJoinGlobalSourceState>(source);
  ProgressData progress;
  progress.done = state.scanned.load(std::memory_order_relaxed);
  progress.total = std::max<idx_t>(state.rows.Count(), 1);
  return progress;
}

}  // namespace duckdb
