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

#include "iresearch/spatial/operators/spatial_join_physical.hpp"

#include <absl/algorithm/container.h>

#include <bit>
#include <cmath>
#include <queue>
#include <span>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/operator/join/physical_comparison_join.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/table_filter.hpp"
#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/spatial/geometry/bbox.hpp"
#include "iresearch/spatial/geometry/sgl.hpp"
#include "iresearch/spatial/operators/spatial_join_logical.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/spatial/util/math.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//======================================================================================================================
// Flat RTree
//======================================================================================================================

// #define DUCKDB_SPATIAL_DEBUG_JOIN

namespace {

template<typename T>
class typed_view {
 public:
  size_t size() const { return len; }
  T* data() { return ptr; }
  const T* data() const { return ptr; }
  T& operator[](size_t idx) { return data()[idx]; }
  const T& operator[](size_t idx) const { return data()[idx]; }

  void set(T* ptr_p, const size_t len_p) {
    ptr = ptr_p;
    len = len_p;
  }

 private:
  T* ptr = nullptr;
  size_t len = 0;
};

class FlatRTreeScanState {
  friend class FlatRTree;
  using Box = Box2D<float>;

 public:
  explicit FlatRTreeScanState() : matches(LogicalType::POINTER) {}

 public:
  Vector matches;
  idx_t matches_count = 0;
  idx_t matches_idx = 0;

 private:
  std::queue<size_t> search_queue;
  Box search_box;
  size_t entry_beg = 0;
  size_t entry_pos = 0;
  bool exhausted = true;
};

class FlatRTree {
 public:
  using Box = Box2D<float>;

  FlatRTree(Allocator& alloc, uint32_t item_count_p, uint32_t node_size_p)
    : item_count(item_count_p), node_size(node_size_p) {
    ComputeLayerBounds();

    if (item_count_p == 0) {
      return;
    }

    const auto nodes = layer_bounds.back();

    box_array_mem = alloc.Allocate(sizeof(Box) * nodes);
    idx_array_mem = alloc.Allocate(sizeof(uint32_t) * nodes);
    row_array_mem = alloc.Allocate(sizeof(data_ptr_t) * item_count);

    box_array.set(reinterpret_cast<Box*>(box_array_mem.get()), nodes);
    idx_array.set(reinterpret_cast<uint32_t*>(idx_array_mem.get()), nodes);
    row_array.set(reinterpret_cast<data_ptr_t*>(row_array_mem.get()),
                  item_count);

    // Make sure that memory is initialized
    for (size_t i = 0; i < nodes; i++) {
      box_array[i] = Box();
      idx_array[i] = 0;
    }
    for (size_t i = 0; i < item_count; i++) {
      row_array[i] = nullptr;
    }
  }

  uint32_t Count() const { return item_count; }

  // The bounding box covering all items in the tree (for DWithin joins this is
  // already expanded by the constant distance, since the per-item boxes are
  // expanded before being pushed)
  const Box& Bounds() const { return tree_box; }

  // Return insertion index
  uint32_t Push(const Box& box, data_ptr_t row) {
    // Push the index and the box
    idx_array[current_position] = current_position;
    box_array[current_position] = box;

    // Update the bounds
    tree_box.Union(box);

    // Store the row pointer
    row_array[current_position] = row;

    return current_position++;
  }

  void STRSort(typed_view<Box>& box_array, typed_view<uint32_t> idx_array) {
    // Perform Sort-tile-recursive (STR) packing

    const auto num_leaf_nodes = (item_count + node_size - 1) / node_size;
    const auto num_vertical_slices =
      static_cast<uint32_t>(std::ceil(std::sqrt(num_leaf_nodes)));
    const auto slice_size =
      (item_count + num_vertical_slices - 1) / num_vertical_slices;

    std::vector<uint32_t> indexes(item_count);
    absl::c_iota(indexes, 0U);

    // Sort by x-axis into vertical slices
    absl::c_sort(indexes, [&](uint32_t a, uint32_t b) {
      return box_array[a].Center().x < box_array[b].Center().x;
    });

    // Then sort each vertical slice by y-axis
    for (uint32_t slice_idx = 0; slice_idx < num_vertical_slices; slice_idx++) {
      const auto slice_beg = slice_idx * slice_size;
      const auto slice_end =
        std::min<uint32_t>(slice_beg + slice_size, item_count);
      absl::c_sort(std::span{indexes}.subspan(slice_beg, slice_end - slice_beg),
                   [&](uint32_t a, uint32_t b) {
                     return box_array[a].Center().y < box_array[b].Center().y;
                   });
    }

    // Reorder the box_array and idx_array based on the sorted indexes
    // DO this in-place. There cannot be any cycles since all indexes are unique
    for (int i = 0; i < item_count; i++) {
      if (indexes[i] == -1) {
        continue;  // index `i` has been processed, skip
      }
      auto box = box_array[i];
      auto idx = idx_array[i];

      int x = i,
          y =
            indexes[i];  // `x` is the current index, `y` is the "target" index
      while (y != i) {
        indexes[x] = -1;  // mark index as processed
        box_array[x] = box_array[y];
        idx_array[x] = idx_array[y];
        x = y;
        y = indexes[x];
      }
      // Now `x` is the index that satisfies `indices[x] == i`.
      box_array[x] = box;
      idx_array[x] = idx;
      indexes[x] = -1;
    }
  }

  void Build() {
    D_ASSERT(current_position <= item_count);

    if (current_position < item_count) {
      // Fewer items were pushed than the tree was sized for, shrink to what was
      // actually pushed.
      item_count = current_position;
      ComputeLayerBounds();
    }

    if (item_count == 0) {
      // Nothing was pushed, there is nothing to build, and scans are guarded by
      // Count() == 0.
      return;
    }

    if (item_count <= node_size) {
      box_array[current_position++] = tree_box;
      return;
    }

    // Generate hilbert curve values
    // TODO: Parallelize this with tasks when the number of items is large?

    std::vector<uint64_t> keys(idx_array.data(), idx_array.data() + item_count);
    SortByCurve(keys);
    for (uint32_t i = 0; i < item_count; i++) {
      idx_array[i] = static_cast<uint32_t>(keys[i]);
    }
    ReorderBoxes(keys);
    // STRSort(box_array, idx_array);

    size_t layer_idx = 0;
    size_t entry_idx = 0;

    while (layer_idx < layer_bounds.size() - 1) {
      const auto entry_end = layer_bounds[layer_idx];

      while (entry_idx < entry_end) {
        auto node_idx = entry_idx;
        auto node_box = box_array[entry_idx];

        size_t child_idx = 0;
        while (child_idx < node_size && entry_idx < entry_end) {
          node_box.Union(box_array[entry_idx]);

          child_idx++;
          entry_idx++;
        }

        // Add a new parent node
        idx_array[current_position] = node_idx;
        box_array[current_position] = node_box;
        current_position++;
      }

      // Go to the next layer
      layer_idx++;
    }
  }

  size_t UpperBound(size_t node_idx) const {
    const auto it = absl::c_upper_bound(layer_bounds, node_idx);
    if (it == layer_bounds.end()) {
      return layer_bounds.back();
    }
    return *it;
  }

  void InitScan(FlatRTreeScanState& state, const Box& box) const {
    while (!state.search_queue.empty()) {
      state.search_queue.pop();
    }
    state.search_box = box;
    // The root node is the last entry of the top layer.
    // Note that this may be less than box_array.size() - 1 when Build() shrank
    // the tree below its allocated size.
    state.entry_beg = layer_bounds.back() - 1;
    state.entry_pos = state.entry_beg;

    state.exhausted = false;
    state.matches_idx = 0;
    state.matches_count = 0;
  }

  bool Scan(FlatRTreeScanState& state) const {
    if (state.exhausted) {
      return false;
    }

    idx_t count = 0;
    const auto ptr = FlatVector::GetDataMutable<data_ptr_t>(state.matches);
    Lookup(state, [&](const data_ptr_t& row) {
      ptr[count++] = row;
      return count == STANDARD_VECTOR_SIZE;
    });
    // Set the count of the result vector
    state.matches_count = count;
    state.matches_idx = 0;

    return count > 0;
  }

  template<typename CALLBACK>
  void Lookup(FlatRTreeScanState& state, CALLBACK&& callback) const {
    while (true) {
      const auto entry_end =
        std::min(state.entry_beg + node_size, UpperBound(state.entry_beg));

      while (state.entry_pos < entry_end) {
        if (!state.search_box.Intersects(box_array[state.entry_pos])) {
          state.entry_pos++;
          continue;
        }

        auto yield = false;

        if (state.entry_beg >= item_count) {
          // Internal node
          state.search_queue.push(idx_array[state.entry_pos]);
        } else {
          // Leaf node
          yield = callback(row_array[idx_array[state.entry_pos]]);
        }

        state.entry_pos++;

        if (yield) {
          // Yield!, return true to signal that there might be more rows!
          return;
        }
      }

      if (state.search_queue.empty()) {
        // There is no more nodes to search, return false!
        state.exhausted = true;
        return;
      }

      state.entry_beg = state.search_queue.front();
      state.entry_pos = state.entry_beg;
      state.search_queue.pop();
    }
  }

 private:
  static bool IsFinite(const PointXY<float>& point) {
    return std::isfinite(point.x) && std::isfinite(point.y);
  }

  void SetCurveCodes(std::span<uint64_t> keys) const {
    std::vector<PointXY<float>> centers(keys.size());
    Box bounds;
    for (size_t i = 0; i < keys.size(); i++) {
      const auto& box = box_array[static_cast<uint32_t>(keys[i])];
      centers[i] = {box.min.x / 2 + box.max.x / 2,
                    box.min.y / 2 + box.max.y / 2};
      if (IsFinite(centers[i])) {
        bounds.Stretch(centers[i]);
      }
    }

    const auto x_scale =
      sgl::math::hilbert_scale<double>(bounds.min.x, bounds.max.x);
    const auto y_scale =
      sgl::math::hilbert_scale<double>(bounds.min.y, bounds.max.y);
    for (size_t i = 0; i < keys.size(); i++) {
      auto code = std::numeric_limits<uint32_t>::max();
      if (IsFinite(centers[i])) {
        const auto x = static_cast<uint16_t>(
          x_scale * (double{centers[i].x} - bounds.min.x));
        const auto y = static_cast<uint16_t>(
          y_scale * (double{centers[i].y} - bounds.min.y));
        code = sgl::math::hilbert_encode(x, y);
      }
      keys[i] = uint64_t{code} << 32 | static_cast<uint32_t>(keys[i]);
    }
  }

  void SortByCurve(std::span<uint64_t> keys) const {
    SetCurveCodes(keys);
    absl::c_sort(keys);

    for (size_t cell = 0; cell + node_size < keys.size(); cell++) {
      if (keys[cell] >> 32 != keys[cell + node_size] >> 32) {
        continue;
      }
      const auto cell_end = std::upper_bound(keys.begin() + cell, keys.end(),
                                             keys[cell] | 0xFFFFFFFF);
      const auto cell_keys = keys.subspan(cell, cell_end - keys.begin() - cell);
      if (cell_keys.size() < keys.size()) {
        SortByCurve(cell_keys);
      }
      cell += cell_keys.size() - 1;
    }
  }

  void ReorderBoxes(std::span<uint64_t> buffer) {
    for (const auto corner : {&Box::min, &Box::max}) {
      for (uint32_t i = 0; i < item_count; i++) {
        buffer[i] = std::bit_cast<uint64_t>(box_array[idx_array[i]].*corner);
      }
      for (uint32_t i = 0; i < item_count; i++) {
        box_array[i].*corner = std::bit_cast<PointXY<float>>(buffer[i]);
      }
    }
  }

  //! (Re)compute the cumulative per-layer node counts for the current
  //! item_count
  void ComputeLayerBounds() {
    layer_bounds.clear();
    uint32_t count = item_count;
    uint32_t nodes = item_count;
    layer_bounds.push_back(nodes);
    if (item_count == 0) {
      return;
    }
    do {
      count = (count + node_size - 1) / node_size;
      nodes += count;
      layer_bounds.push_back(nodes);
    } while (count > 1);
  }

  std::vector<uint32_t> layer_bounds;

  AllocatedData box_array_mem;
  AllocatedData idx_array_mem;
  AllocatedData row_array_mem;

  typed_view<uint32_t> idx_array;
  typed_view<Box> box_array;
  typed_view<data_ptr_t> row_array;

  Box tree_box;

  uint32_t item_count = 0;
  uint32_t node_size = 0;
  uint32_t current_position = 0;
};

}  // namespace

//======================================================================================================================
// Helpers
//======================================================================================================================

static std::unique_ptr<Expression> GetBBOXExpression(
  ClientContext& context, const LogicalType& geom_type) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::make_unique<BoundReferenceExpression>(geom_type, 0));
  return GetBuiltinScalarFunction(context, "st_extent_approx", {geom_type})
    ->Bind(context, std::move(children));
}

static Box2D<float> BoxOfEmptyGeometry() {
  const PointXY<float> nowhere{std::numeric_limits<float>::infinity(),
                               std::numeric_limits<float>::infinity()};
  return {nowhere, nowhere};
}

// Build a constant GEOMETRY value (a rectangular polygon) covering the given
// box by constant-folding ST_MakeEnvelope. Used to construct the bounding-box
// filter pushed into the probe side.
static Value MakeEnvelopeValue(ClientContext& context,
                               const Box2D<float>& box) {
  auto func =
    GetBuiltinScalarFunction(context, "st_makeenvelope",
                             {LogicalType::DOUBLE, LogicalType::DOUBLE,
                              LogicalType::DOUBLE, LogicalType::DOUBLE});

  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value::DOUBLE(box.min.x)));
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value::DOUBLE(box.min.y)));
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value::DOUBLE(box.max.x)));
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value::DOUBLE(box.max.y)));

  auto envelope_expr = std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(func), std::move(children), nullptr);

  return ExpressionExecutor::EvaluateScalar(context, *envelope_expr);
}

// Build an `ST_Intersects_Extent(<column>, <const envelope>)` expression filter
// for the build-side bounding box. The column is referenced as BoundReference
// index 0
// - (the convention for expression filters, which are evaluated against the
// single filtered column).
static std::unique_ptr<TableFilter> MakeBoundingBoxFilter(
  ClientContext& context, const Value& envelope,
  const LogicalType& column_type) {
  auto func = GetBuiltinScalarFunction(
    context, "st_intersects_extent",
    {LogicalType::GEOMETRY(), LogicalType::GEOMETRY()});

  // The column reference must carry the column's exact type (e.g. GEOMETRY with
  // a CRS)
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(
    std::make_unique<BoundReferenceExpression>(column_type, 0));
  children.push_back(std::make_unique<BoundConstantExpression>(envelope));

  auto predicate = std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(func), std::move(children), nullptr);

  // The filter is redundant with the join itself (every probe row is checked
  // exactly against the R-tree), so wrap it as optional, mirroring what the
  // hash join does with its pushed min/max filters. This makes the filter still
  // participate in stats pruning and can feed a deferred R-tree scan its
  // bounds, but it skips the per-row evaluation, which would deserialize
  // geometries per probe row just to pre-check a bbox. (which the r-tree in the
  // spatial join already does)
  return std::make_unique<ExpressionFilter>(
    CreateOptionalFilterExpression(std::move(predicate), column_type));
}

//======================================================================================================================
// Physical Spatial Join Operator
//======================================================================================================================

PhysicalSpatialJoin::PhysicalSpatialJoin(
  PhysicalPlan& physical_plan, LogicalOperator& op, PhysicalOperator& left,
  PhysicalOperator& right, std::unique_ptr<Expression> condition_p,
  JoinType join_type, idx_t estimated_cardinality, bool has_const_distance,
  double const_distance,
  std::vector<SpatialJoinPushdownTarget> filter_pushdown_targets)
  : PhysicalJoin(physical_plan, op, PhysicalOperatorType::EXTENSION, join_type,
                 estimated_cardinality),
    condition(std::move(condition_p)),
    has_const_distance(has_const_distance),
    const_distance(const_distance),
    filter_pushdown_targets(std::move(filter_pushdown_targets)) {
  children.emplace_back(left);
  children.emplace_back(right);

  // Disable operator caching: our output usually references large geometry
  // blobs (zero-copy string_t's into the build-side collection), and the
  // caching wrapper would deep-copy them into its cache chunk. With low match
  // rates
  // (= small output chunks) every chunk gets cached, accumulating gigabytes of
  // copied blobs per thread.
  caching_supported = false;

  auto& func = downCast<BoundFunctionExpression>(*condition);

  // Extract the probe side and build side join keys
  probe_side_key = func.GetChildren()[0].get();
  build_side_key = func.GetChildren()[1].get();

  pairs_empty_geometries = func.Function().GetName() == "st_equals";

  // Only simple join types are supported
  D_ASSERT(join_type == JoinType::INNER || join_type == JoinType::LEFT ||
           join_type == JoinType::OUTER || join_type == JoinType::RIGHT);

  // Always make sure we have a consistent order of the output columns,
  // regardless if we have projection maps or not

  const auto& lop = downCast<LogicalSpatialJoin>(op);

  // Probe-side
  const auto& probe_side_input_types = children[0].get().types;
  probe_side_output_columns =
    FillProjectionMap(children[0].get(), lop.left_projection_map);
  irs::containers::ReserveMore(probe_side_output_types,
                               probe_side_output_columns.size());
  for (const auto& probe_col_idx : probe_side_output_columns) {
    const auto type = probe_side_input_types[probe_col_idx];
    probe_side_output_types.push_back(type);
  }

  // The build side is slightly different.
  // Here we reorder the layout so that join keys are first, and the payload
  // columns. For right outer, the match column is added at the end

  irs::containers::NodeHashMap<idx_t, idx_t> conditions_in_layout;
  // TODO: Loop over multiple conds
  if (build_side_key->GetExpressionClass() == ExpressionClass::BOUND_REF) {
    conditions_in_layout.emplace(
      downCast<BoundReferenceExpression>(*build_side_key).Index(),
      0);  // TODO: i, not 0
  }
  // TODO Add rest too
  build_side_key_types.push_back(build_side_key->GetReturnType());

  const auto& build_side_input_types = children[1].get().types;
  auto right_projection_map_copy =
    FillProjectionMap(children[1].get(), lop.right_projection_map);
  irs::containers::ReserveMore(build_side_output_types,
                               right_projection_map_copy.size());
  for (auto& rhs_col : right_projection_map_copy) {
    auto& rhs_type = build_side_input_types[rhs_col];

    auto it = conditions_in_layout.find(rhs_col);
    if (it == conditions_in_layout.end()) {
      // This column is not a condition, but we want to include it in the
      // output. And thus need to add it to the layout
      build_side_output_columns.push_back(build_side_key_types.size() +
                                          build_side_payload_types.size());
      build_side_payload_types.push_back(rhs_type);
      build_side_payload_columns.push_back(rhs_col);
    } else {
      // This condition is part of the layout already, so just project it out
      // (conditions are added to the layout separately below)
      build_side_output_columns.push_back(it->second);
    }
    build_side_output_types.push_back(rhs_type);
  }

  std::vector<LogicalType> layout_types;
  // Insert all condition types
  layout_types.insert(layout_types.end(), build_side_key_types.begin(),
                      build_side_key_types.end());
  layout_types.insert(layout_types.end(), build_side_payload_types.begin(),
                      build_side_payload_types.end());
  if (PropagatesBuildSide(join_type)) {
    // Add it to the ned
    layout_types.push_back(LogicalType::BOOLEAN);
  }

  // Initialize the layout
  // TODO: Align?
  layout = std::make_shared<TupleDataLayout>();
  layout->Initialize(std::move(layout_types),
                     TupleDataValidityType::CAN_HAVE_NULL_VALUES);

  // For right/outer joins, this is where the build side match column goes
  if (PropagatesBuildSide(join_type)) {
    const auto& offsets = layout->GetOffsets();
    build_side_match_offset =
      offsets[build_side_key_types.size() + build_side_payload_types.size()];
  }
}

InsertionOrderPreservingMap<std::string> PhysicalSpatialJoin::ParamsToString()
  const {
  // TODO: Add condition to the result (GetName is wrong)
  auto result = PhysicalOperator::ParamsToString();
  result["Join Type"] = magic_enum::enum_name(join_type);
  result["Conditions"] = condition->GetName().GetIdentifierName();
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

std::string PhysicalSpatialJoin::GetName() const { return "SPATIAL_JOIN"; }

//----------------------------------------------------------------------------------------------------------------------
// Sink Interface
//----------------------------------------------------------------------------------------------------------------------
class SpatialJoinGlobalState final : public GlobalSinkState {
 public:
  std::unique_ptr<TupleDataCollection> collection;

  // The number of non-null and non-empty geometries on the build side
  idx_t total_rtree_size = 0;

  // This is initialized in the finalize state
  std::unique_ptr<FlatRTree> rtree = nullptr;

  absl::Mutex combine_lock;
};

std::unique_ptr<GlobalSinkState> PhysicalSpatialJoin::GetGlobalSinkState(
  ClientContext& context) const {
  // Clear any filters previously pushed by this operator. The same physical
  // operator can be executed multiple times (e.g. in a recursive CTE), and the
  // build-side bounding box differs each time. Stale filters must be cleared.
  for (auto& target : filter_pushdown_targets) {
    target.dynamic_filters->ClearFilters(*this);
  }

  auto gstate = std::make_unique<SpatialJoinGlobalState>();
  gstate->collection = std::make_unique<TupleDataCollection>(
    BufferManager::GetBufferManager(context), layout, MemoryTag::EXTENSION);

  return std::move(gstate);
}

class SpatialJoinLocalState final : public LocalSinkState {
 public:
  SpatialJoinLocalState(const PhysicalSpatialJoin& op, ClientContext& context,
                        const std::shared_ptr<TupleDataLayout>& layout)
    : build_side_key_executor(context), build_side_filter_executor(context) {
    // Dont keep the tuples in memory after appending.
    collection = std::make_unique<TupleDataCollection>(
      BufferManager::GetBufferManager(context), layout, MemoryTag::EXTENSION);
    collection->InitializeAppend(append_state,
                                 TupleDataPinProperties::UNPIN_AFTER_DONE);

    // TODO: Add other join condition expressions here
    build_side_key_executor.AddExpression(*op.build_side_key);
    build_side_key_chunk.Initialize(context, op.build_side_key_types);

    build_side_row_chunk.InitializeEmpty(layout->GetTypes());

    build_side_payload_chunk.InitializeEmpty(op.build_side_payload_types);

    auto& geom_type = op.build_side_key->GetReturnType();

    std::vector<std::unique_ptr<Expression>> children;
    children.push_back(
      std::make_unique<BoundReferenceExpression>(geom_type, 0));
    auto is_empty_expr =
      GetBuiltinScalarFunction(context, "st_isempty", {geom_type})
        ->Bind(context, std::move(children));

    auto is_not_empty_expr = std::make_unique<BoundOperatorExpression>(
      ExpressionType::OPERATOR_NOT, LogicalTypeId::BOOLEAN);
    is_not_empty_expr->GetChildrenMutable().push_back(std::move(is_empty_expr));

    auto is_not_null_expr = std::make_unique<BoundOperatorExpression>(
      ExpressionType::OPERATOR_IS_NOT_NULL, LogicalTypeId::BOOLEAN);
    is_not_null_expr->GetChildrenMutable().push_back(
      std::make_unique<BoundReferenceExpression>(geom_type, 0));

    if (op.pairs_empty_geometries) {
      build_side_filter_expr = std::move(is_not_null_expr);
    } else {
      build_side_filter_expr = std::make_unique<BoundConjunctionExpression>(
        ExpressionType::CONJUNCTION_AND, std::move(is_not_empty_expr),
        std::move(is_not_null_expr));
    }
    build_side_filter_executor.AddExpression(*build_side_filter_expr);
    build_side_filter_sel.Initialize(STANDARD_VECTOR_SIZE);
  }

  TupleDataAppendState append_state;
  std::unique_ptr<TupleDataCollection> collection;

  // Owning DataChunk containing the build side join-key
  DataChunk build_side_key_chunk;
  DataChunk build_side_payload_chunk;
  // Referencing DataChunk chunk, having the same layout as the collection
  DataChunk build_side_row_chunk;
  // Used to execute the build side join key expression
  ExpressionExecutor build_side_key_executor;

  // Used to count how many non-null and non-empty geometries we have on the
  // build side (so we can initialize the rtree to the correct size)
  std::unique_ptr<Expression> build_side_filter_expr;
  ExpressionExecutor build_side_filter_executor;
  SelectionVector
    build_side_filter_sel;  // not used, but needed for the executor

  idx_t build_side_non_null_non_empty_count = 0;
};

std::unique_ptr<LocalSinkState> PhysicalSpatialJoin::GetLocalSinkState(
  ExecutionContext& context) const {
  // auto &gstate = downCast<SpatialJoinGlobalState>(*sink_state);
  auto lstate =
    std::make_unique<SpatialJoinLocalState>(*this, context.client, layout);
  return std::move(lstate);
}

SinkResultType PhysicalSpatialJoin::Sink(ExecutionContext& context,
                                         DataChunk& chunk,
                                         OperatorSinkInput& input) const {
  auto& lstate = downCast<SpatialJoinLocalState>(input.local_state);

  lstate.build_side_key_chunk.Reset();
  lstate.build_side_key_executor.Execute(chunk, lstate.build_side_key_chunk);

  // Count how many non-null and non-empty geometries we have on the build side
  lstate.build_side_non_null_non_empty_count +=
    lstate.build_side_filter_executor.SelectExpression(
      lstate.build_side_key_chunk, lstate.build_side_filter_sel);

  if (build_side_payload_types.empty()) {
    // There are only keys. Make the payload chunk empty
    lstate.build_side_payload_chunk.SetCardinalityUnsafe(chunk.size());
  } else {
    lstate.build_side_payload_chunk.ReferenceColumns(
      chunk, build_side_payload_columns);
  }

  // Now reference the key chunk, the payload chunk, and the build side match
  // column (if needed)
  idx_t layout_col_idx = 0;
  for (auto& key_col : lstate.build_side_key_chunk.data) {
    lstate.build_side_row_chunk.data[layout_col_idx++].Reference(key_col);
  }

  for (auto& payload_col : lstate.build_side_payload_chunk.data) {
    lstate.build_side_row_chunk.data[layout_col_idx++].Reference(payload_col);
  }

  if (PropagatesBuildSide(join_type)) {
    lstate.build_side_row_chunk.data[layout_col_idx++].Reference(
      Value::BOOLEAN(false), count_t(chunk.size()));
  }

  // Set the cardinality to match the input
  lstate.build_side_row_chunk.SetCardinalityUnsafe(chunk.size());

  // Sink the build side chunk
  lstate.collection->Append(lstate.append_state, lstate.build_side_row_chunk);

  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalSpatialJoin::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<SpatialJoinGlobalState>(input.global_state);
  auto& lstate = downCast<SpatialJoinLocalState>(input.local_state);

  // Flush the append state
  lstate.collection->FinishAppend(lstate.append_state);

  // Append the local collection to the global collection
  absl::MutexLock lock(gstate.combine_lock);
  gstate.collection->Combine(*lstate.collection);

  // Merge the non-null and non-empty count
  gstate.total_rtree_size += lstate.build_side_non_null_non_empty_count;

  return SinkCombineResultType::FINISHED;
}

// This is where we would build the rtree, by iterating through the tupledata
// collection we've created
SinkFinalizeType PhysicalSpatialJoin::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<SpatialJoinGlobalState>(input.global_state);

  if (gstate.collection->Count() == 0) {
    return EmptyResultIfRHSIsEmpty() ? SinkFinalizeType::NO_OUTPUT_POSSIBLE
                                     : SinkFinalizeType::READY;
  }

  // Initialize the flat R-Tree
  static constexpr auto RTREE_NODE_SIZE = 32;
  gstate.rtree = std::make_unique<FlatRTree>(
    BufferAllocator::Get(context), gstate.total_rtree_size, RTREE_NODE_SIZE);

  // Now, this is where we build the rtree, by iterating over the tuples in the
  // collection. We need to keep everything pinned so that we can probe the
  // pointers later
  TupleDataChunkIterator iterator(
    *gstate.collection, TupleDataPinProperties::KEEP_EVERYTHING_PINNED, true);

  auto& row_pointer_vector = iterator.GetChunkState().row_locations;
  auto rows_ptr = FlatVector::GetData<data_ptr_t>(row_pointer_vector);

  auto& sel = *FlatVector::IncrementalSelectionVector();

  DataChunk geom_chunk;
  geom_chunk.Initialize(context, {build_side_key_types[0]});
  auto& geom_vec = geom_chunk.data[0];

  // Setup the bounding box
  DataChunk bbox_chunk;
  bbox_chunk.Initialize(context, {GeoTypes::BOX_2DF()});
  auto bbox_expr = GetBBOXExpression(context, build_side_key_types[0]);
  ExpressionExecutor bbox_executor(context);
  bbox_executor.AddExpression(*bbox_expr);

  bool has_empty_geometry = false;

  do {
    const auto row_count = iterator.GetCurrentChunkCount();

    geom_chunk.Reset();
    bbox_chunk.Reset();
    geom_chunk.SetCardinalityUnsafe(row_count);
    bbox_chunk.SetCardinalityUnsafe(row_count);

    // We only need to fetch the build-side key column to build the rtree.
    // The key column is always the first column in the layout.
    constexpr auto build_side_key_col = 0;       // TODO: layout_key_col_idx
    D_ASSERT(build_side_key_types.size() == 1);  // TODO: remove this

    gstate.collection->Gather(row_pointer_vector, sel, row_count,
                              build_side_key_col, geom_vec, sel, nullptr);
    FlatVector::SetSize(geom_vec, count_t(row_count));

    // This should be flat to begin with, but just to be sure
    bbox_chunk.Flatten();

    // Execute the bbox expression
    bbox_executor.Execute(geom_chunk, bbox_chunk);
    auto& entries = StructVector::GetEntries(bbox_chunk.data[0]);
    const auto xmin_data = FlatVector::GetData<float>(entries[0]);
    const auto ymin_data = FlatVector::GetData<float>(entries[1]);
    const auto xmax_data = FlatVector::GetData<float>(entries[2]);
    const auto ymax_data = FlatVector::GetData<float>(entries[3]);

    // Push the bounding boxes into the R-Tree
    auto& validity = FlatVector::Validity(bbox_chunk.data[0]);
    const auto& geom_validity = FlatVector::Validity(geom_vec);

    for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
      if (!validity.RowIsValid(row_idx)) {
        if (pairs_empty_geometries && geom_validity.RowIsValid(row_idx)) {
          gstate.rtree->Push(BoxOfEmptyGeometry(), rows_ptr[row_idx]);
          has_empty_geometry = true;
        }
        continue;
      }

      Box2D<float> bbox;
      bbox.min.x = xmin_data[row_idx];
      bbox.min.y = ymin_data[row_idx];
      bbox.max.x = xmax_data[row_idx];
      bbox.max.y = ymax_data[row_idx];

      if (has_const_distance) {
        // If this is a ST_DWithin join, we need to expand the bounding box by
        // the constant distance
        bbox.min.x = MathUtil::DoubleToFloatDown(bbox.min.x - const_distance);
        bbox.min.y = MathUtil::DoubleToFloatDown(bbox.min.y - const_distance);
        bbox.max.x = MathUtil::DoubleToFloatUp(bbox.max.x + const_distance);
        bbox.max.y = MathUtil::DoubleToFloatUp(bbox.max.y + const_distance);
      }

      // Push the bounding box into the R-Tree
      gstate.rtree->Push(bbox, rows_ptr[row_idx]);
    }
  } while (iterator.Next());

  // Build the R-Tree once we've gathered everything
  gstate.rtree->Build();

  // If we have probe-side targets, push down a bounding-box filter derived from
  // the build-side R-tree. Every match requires the probe geometry's bbox to
  // intersect some build box, which is contained in the R-tree's root box, so
  // probe rows outside it can be pruned. For ST_DWithin the distance is already
  // baked into the root box. (the per-item boxes were expanded before
  // insertion).
  if (!filter_pushdown_targets.empty() && gstate.rtree->Count() > 0 &&
      !has_empty_geometry) {
    const auto envelope = MakeEnvelopeValue(context, gstate.rtree->Bounds());
    for (auto& target : filter_pushdown_targets) {
      target.dynamic_filters->PushFilter(
        *this, target.probe_column_index,
        MakeBoundingBoxFilter(context, envelope, target.column_type));
    }
  }

  return SinkFinalizeType::READY;
}

//----------------------------------------------------------------------------------------------------------------------
// Operator Interface
//----------------------------------------------------------------------------------------------------------------------
// This is where we do the probing of the rtree.

enum class SpatialJoinState {
  START = 0,
  INIT,
  PROBE,
  SCAN,
  EMIT,
  EMIT_LHS,
};

class SpatialJoinLocalOperatorState final : public CachingOperatorState {
 public:
  bool is_initialized = false;

  idx_t input_index = 0;
  SpatialJoinState state = SpatialJoinState::START;

  DataChunk overflow_matches;

  FlatRTreeScanState scan;

  DataChunk probe_side_row_chunk;  // holds the projected lhs columns
  DataChunk probe_side_key_chunk;  // holds the lhs probe key
  DataChunk probe_side_box_chunk;  // holds the lhs probe key as a box
  DataChunk build_side_key_chunk;  // holds the rhs build key
  DataChunk match_pred_arg_chunk;  // references the lhs probe key and the rhs
                                   // build key, used to compute the predicate

  ExpressionExecutor join_probe_executor;  // used to compute the probe key
  ExpressionExecutor join_match_executor;  // used to compute the predicate
  ExpressionExecutor
    bbox_probe_executor;  // used to compute the bounding box for the probe key

  UnifiedVectorFormat probe_side_key_vformat;  // used to access the probe side
                                               // key, after its been computed
  UnifiedVectorFormat
    probe_side_box_vformat;  // used to access the probe side bounding box,
                             // after its been computed
  UnifiedVectorFormat probe_side_box_xmin_vformat;
  UnifiedVectorFormat probe_side_box_ymin_vformat;
  UnifiedVectorFormat probe_side_box_xmax_vformat;
  UnifiedVectorFormat probe_side_box_ymax_vformat;

  std::unique_ptr<Expression> match_expr;  // to evaluate the predicate
  std::unique_ptr<Expression>
    bound_expr;  // to compute the bounding box of the probe key

  SelectionVector probe_side_source_sel;  // maps what output rows correspond to
                                          // which input lhs rows
  SelectionVector build_side_source_sel;  // used when gathering the build side
  SelectionVector build_side_target_sel;  // used when gathering the build side
  SelectionVector
    match_sel;  // used to select the output rows, by executing the predicate

  SelectionVector
    lhs_match_sel;  // this is only used when emitting the lhs side of the join

  uint8_t left_outer_marker[STANDARD_VECTOR_SIZE] = {};

  idx_t build_side_match_offset = 0;
  std::unique_ptr<data_ptr_t[]> build_side_pointers = nullptr;

  explicit SpatialJoinLocalOperatorState(ClientContext& context)
    : join_probe_executor(context),
      join_match_executor(context),
      bbox_probe_executor(context),
      probe_side_source_sel(STANDARD_VECTOR_SIZE),
      build_side_source_sel(STANDARD_VECTOR_SIZE),
      build_side_target_sel(STANDARD_VECTOR_SIZE),
      match_sel(STANDARD_VECTOR_SIZE),
      lhs_match_sel(STANDARD_VECTOR_SIZE) {
    build_side_pointers = std::make_unique<data_ptr_t[]>(STANDARD_VECTOR_SIZE);
  }

  Box2D<float> ProbeBox(idx_t geom_idx) const {
    const auto side = [&](const UnifiedVectorFormat& format) {
      return UnifiedVectorFormat::GetData<float>(
        format)[format.sel->get_index(geom_idx)];
    };
    return {
      {side(probe_side_box_xmin_vformat), side(probe_side_box_ymin_vformat)},
      {side(probe_side_box_xmax_vformat), side(probe_side_box_ymax_vformat)}};
  }
};

class SpatialJoinGlobalOperatorState final : public GlobalOperatorState {
 public:
  std::unique_ptr<FlatRTree> rtree;
  std::unique_ptr<TupleDataCollection> collection;

#ifdef DUCKDB_SPATIAL_DEBUG_JOIN
  // TODO: Move this into proper profiling metrics later
  // Statistics
  std::atomic<idx_t> total_rtree_probes = {0};
  std::atomic<idx_t> total_rtree_successfull_probes = {0};
  std::atomic<idx_t> total_rtree_candidates = {0};
  std::atomic<idx_t> max_candidates = {0};
  std::atomic<idx_t> min_candidates = {std::numeric_limits<idx_t>::max()};

  ~SpatialJoinGlobalOperatorState() override {
    Printer::PrintF("Spatial Join RTree Probes: %llu\n",
                    total_rtree_probes.load());
    Printer::PrintF("Spatial Join RTree Successful Probes: %llu\n",
                    total_rtree_successfull_probes.load());
    Printer::PrintF("Spatial Join RTree Candidates: %llu\n",
                    total_rtree_candidates.load());
    Printer::PrintF("Spatial Join RTree Max Candidates per Probe: %llu\n",
                    max_candidates.load());
    Printer::PrintF("Spatial Join RTree Min Candidates per Probe: %llu\n",
                    min_candidates.load());
  }
#endif
};

std::unique_ptr<OperatorState> PhysicalSpatialJoin::GetOperatorState(
  ExecutionContext& context) const {
  auto lstate = std::make_unique<SpatialJoinLocalOperatorState>(context.client);

  // Create a match expression using the condition, that will be used to filter
  // the results
  lstate->match_expr = condition->Copy();
  auto& func_expr = downCast<BoundFunctionExpression>(*lstate->match_expr);
  func_expr.GetChildrenMutable()[0] =
    std::make_unique<BoundReferenceExpression>(probe_side_key->GetReturnType(),
                                               0);
  func_expr.GetChildrenMutable()[1] =
    std::make_unique<BoundReferenceExpression>(build_side_key->GetReturnType(),
                                               1);

  lstate->join_match_executor.AddExpression(*lstate->match_expr);

  // Add the probe side join key expression
  lstate->join_probe_executor.AddExpression(*probe_side_key);

  // Make bbox expression for probe side
  lstate->bound_expr =
    GetBBOXExpression(context.client, probe_side_key->GetReturnType());
  lstate->bbox_probe_executor.AddExpression(*lstate->bound_expr);

  // The chunks we need for the join
  lstate->probe_side_row_chunk.Initialize(context.client,
                                          probe_side_output_types);
  lstate->probe_side_key_chunk.Initialize(context.client,
                                          {probe_side_key->GetReturnType()});
  lstate->probe_side_box_chunk.Initialize(
    context.client, {lstate->bound_expr->GetReturnType()});
  lstate->build_side_key_chunk.Initialize(context.client,
                                          {build_side_key->GetReturnType()});
  lstate->match_pred_arg_chunk.Initialize(
    context.client,
    {probe_side_key->GetReturnType(), build_side_key->GetReturnType()});

  return std::move(lstate);
}

std::unique_ptr<GlobalOperatorState>
PhysicalSpatialJoin::GetGlobalOperatorState(ClientContext& context) const {
  auto& gstate = downCast<SpatialJoinGlobalState>(*sink_state);

  auto result = std::make_unique<SpatialJoinGlobalOperatorState>();
  // Steal the built rtree from the sink state.
  result->rtree = std::move(gstate.rtree);
  // Steal the tuple data collection
  result->collection = std::move(gstate.collection);

  return std::move(result);
}

OperatorResultType PhysicalSpatialJoin::ExecuteInternal(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate_p, OperatorState& lstate_p) const {
  auto& gstate = downCast<SpatialJoinGlobalOperatorState>(gstate_p);
  auto& lstate = downCast<SpatialJoinLocalOperatorState>(lstate_p);

  idx_t output_index = 0;
  idx_t output_count = STANDARD_VECTOR_SIZE;

  while (true) {
    switch (lstate.state) {
      //--------------------------------------------------------------------------------------------------------------
      // START
      //--------------------------------------------------------------------------------------------------------------
      case SpatialJoinState::START: {
        // Check if the build side is empty
        if (gstate.rtree == nullptr || gstate.rtree->Count() == 0) {
          if (EmptyResultIfRHSIsEmpty()) {
            return OperatorResultType::FINISHED;
          }

          // Slice the input chunk to what we need
          lstate.probe_side_row_chunk.ReferenceColumns(
            input, probe_side_output_columns);

          // Construct empty join result
          PhysicalComparisonJoin::ConstructEmptyJoinResult(
            join_type, false, lstate.probe_side_row_chunk, chunk);

          return OperatorResultType::NEED_MORE_INPUT;
        }

        lstate.state = SpatialJoinState::INIT;
      }  // fall through
      //--------------------------------------------------------------------------------------------------------------
      // INIT
      //--------------------------------------------------------------------------------------------------------------
      case SpatialJoinState::INIT: {
        // We have a new fresh input chunk
        lstate.probe_side_key_chunk.Reset();
        lstate.probe_side_box_chunk.Reset();

        // Compute the probe side join key
        lstate.join_probe_executor.Execute(input, lstate.probe_side_key_chunk);
        lstate.probe_side_key_chunk.data[0].ToUnifiedFormat(
          lstate.probe_side_key_vformat);

        // Setup bounding box
        lstate.bbox_probe_executor.Execute(lstate.probe_side_key_chunk,
                                           lstate.probe_side_box_chunk);
        lstate.probe_side_box_chunk.data[0].ToUnifiedFormat(
          lstate.probe_side_box_vformat);

        auto& entries =
          StructVector::GetEntries(lstate.probe_side_box_chunk.data[0]);
        entries[0].ToUnifiedFormat(lstate.probe_side_box_xmin_vformat);
        entries[1].ToUnifiedFormat(lstate.probe_side_box_ymin_vformat);
        entries[2].ToUnifiedFormat(lstate.probe_side_box_xmax_vformat);
        entries[3].ToUnifiedFormat(lstate.probe_side_box_ymax_vformat);

        // Reference the columns that we actually care about
        lstate.probe_side_row_chunk.ReferenceColumns(input,
                                                     probe_side_output_columns);

        // zero miss vector
        memset(lstate.left_outer_marker, 0, sizeof(lstate.left_outer_marker));

        // Reset the input index and move on to the next state
        lstate.input_index = 0;
        lstate.state = SpatialJoinState::PROBE;

      }  // fall through
      //--------------------------------------------------------------------------------------------------------------
      // PROBE
      //--------------------------------------------------------------------------------------------------------------
      case SpatialJoinState::PROBE: {
        if (lstate.input_index == input.size()) {
          lstate.state = SpatialJoinState::EMIT;
          continue;
        }

        // Loop over the bounding boxes
        const auto geom_idx =
          lstate.probe_side_box_vformat.sel->get_index(lstate.input_index);
        const auto& key = lstate.probe_side_key_vformat;
        Box2D<float> bbox;
        if (lstate.probe_side_box_vformat.validity.RowIsValid(geom_idx)) {
          bbox = lstate.ProbeBox(geom_idx);
        } else if (pairs_empty_geometries &&
                   key.validity.RowIsValid(
                     key.sel->get_index(lstate.input_index))) {
          bbox = BoxOfEmptyGeometry();
        } else {
          lstate.input_index++;
          continue;
        }

        gstate.rtree->InitScan(lstate.scan, bbox);

#ifdef DUCKDB_SPATIAL_DEBUG_JOIN
        gstate.total_rtree_probes += 1;
#endif

        if (!gstate.rtree->Scan(lstate.scan)) {
          lstate.input_index++;
          continue;
        }

#ifdef DUCKDB_SPATIAL_DEBUG_JOIN
        gstate.total_rtree_successfull_probes += 1;
        gstate.total_rtree_candidates += lstate.scan.matches_count;
        gstate.max_candidates =
          std::max(gstate.max_candidates.load(), lstate.scan.matches_count);
        gstate.min_candidates =
          std::min(gstate.min_candidates.load(), lstate.scan.matches_count);
#endif

        lstate.state = SpatialJoinState::SCAN;
      }  // fall through
      //--------------------------------------------------------------------------------------------------------------
      // SCAN
      //--------------------------------------------------------------------------------------------------------------
      case SpatialJoinState::SCAN: {
        const auto matches_remaining =
          lstate.scan.matches_count - lstate.scan.matches_idx;
        if (matches_remaining == 0) {
          // We are out of matches. Try to get the next probe
          if (gstate.rtree->Scan(lstate.scan)) {
            continue;
          }
          // Otherwise, we are done with this probe
          lstate.input_index++;
          lstate.state = SpatialJoinState::PROBE;
          continue;
        }

        const auto output_remaining = output_count - output_index;
        const auto scan_count = std::min(output_remaining, matches_remaining);

        D_ASSERT(scan_count != 0);

        for (idx_t i = 0; i < scan_count; i++) {
          // These control what we gather from the build side
          lstate.build_side_target_sel.set_index(i, output_index + i);
          lstate.build_side_source_sel.set_index(i,
                                                 lstate.scan.matches_idx + i);

          // This stores which probe side row we used to gather the build side
          lstate.probe_side_source_sel.set_index(output_index + i,
                                                 lstate.input_index);
        }

        // Fetch each column from the build side
        D_ASSERT(build_side_key_types.size() == 1);
        // TODO: Add more key conditions here
        constexpr auto build_side_key_col = 0;

        auto& row_pointers = lstate.scan.matches;

        // Collect the build side join key(s)
        // TODO: Multiple join keys
        gstate.collection->Gather(row_pointers, lstate.build_side_source_sel,
                                  scan_count, build_side_key_col,
                                  lstate.build_side_key_chunk.data[0],
                                  lstate.build_side_target_sel, nullptr);

        // Now, lets collect the rest of the build side columns
        for (idx_t i = 0; i < build_side_output_columns.size(); i++) {
          auto& target = chunk.data[probe_side_output_columns.size() + i];
          const auto build_side_col_idx = build_side_output_columns[i];
          D_ASSERT(target.GetType() == build_side_output_types[i]);

          // TODO: We should use cached cast vectors here to improve performance
          // of nested array payloads
          gstate.collection->Gather(row_pointers, lstate.build_side_source_sel,
                                    scan_count, build_side_col_idx, target,
                                    lstate.build_side_target_sel, nullptr);
        }

        // Also collect the build side row pointers (if we have a match column)
        // Note: we must offset by matches_idx here, just like
        // build_side_source_sel above. A single probe's candidate batch can be
        // split across multiple output chunks, and in that case we resume in
        // the middle of the batch. Reading from the start of the batch would
        // mark the wrong build rows as matched, dropping them from the
        // right-outer output while emitting the actual matches twice.
        if (IsRightOuterJoin(join_type)) {
          const auto ptrs =
            FlatVector::GetDataMutable<data_ptr_t>(row_pointers);
          for (idx_t i = 0; i < scan_count; i++) {
            lstate.build_side_pointers[output_index + i] =
              ptrs[lstate.scan.matches_idx + i];
          }
        }

        // Increment the output and match index
        output_index += scan_count;
        lstate.scan.matches_idx += scan_count;

        // Update vector sizes to match the data we have written so far
        FlatVector::SetSize(lstate.build_side_key_chunk.data[0],
                            count_t(output_index));
        for (idx_t i = 0; i < build_side_output_columns.size(); i++) {
          auto& target = chunk.data[probe_side_output_columns.size() + i];
          FlatVector::SetSize(target, count_t(output_index));
        }

        if (output_index != output_count) {
          // We still have space left. Scan more!
          continue;
        }

        lstate.state = SpatialJoinState::EMIT;
      }  // fall through
      //--------------------------------------------------------------------------------------------------------------
      // EMIT
      //--------------------------------------------------------------------------------------------------------------
      case SpatialJoinState::EMIT: {
        // Start by adding the lhs columns
        chunk.Slice(lstate.probe_side_row_chunk, lstate.probe_side_source_sel,
                    output_index);

        // Now, lets actually evaluate the predicate
        lstate.match_pred_arg_chunk.data[0].Slice(
          lstate.probe_side_key_chunk.data[0], lstate.probe_side_source_sel,
          output_index);
        lstate.match_pred_arg_chunk.data[1].Reference(
          lstate.build_side_key_chunk.data[0]);
        lstate.match_pred_arg_chunk.SetCardinalityUnsafe(output_index);

        const auto filtered = lstate.join_match_executor.SelectExpression(
          lstate.match_pred_arg_chunk, lstate.match_sel);

        if (IsLeftOuterJoin(join_type)) {
          for (idx_t i = 0; i < filtered; i++) {
            // This is kinda crazy
            // We're first selecting all the output rows that matched.
            // And then figuring out which lhs row that belongs to, by using the
            // probe_side_source_sel vector
            const auto match_source_idx = lstate.match_sel.get_index(i);
            const auto probe_source_idx =
              lstate.probe_side_source_sel.get_index(match_source_idx);
            lstate.left_outer_marker[probe_source_idx] = 1;
          }
        }

        if (IsRightOuterJoin(join_type)) {
          // Mark each row in the build side as being matched.
          // We need to do this so we dont emit them again in the right-outer
          // join phase

          // This is where the bool match offset is
          const auto tuple_size = build_side_match_offset;

          for (idx_t i = 0; i < filtered; i++) {
            const auto match_source_idx = lstate.match_sel.get_index(i);
            const auto data_ptr =
              lstate.build_side_pointers[match_source_idx] + tuple_size;
            // Set the match column to true
            StoreRacy(*reinterpret_cast<bool*>(data_ptr), true);
          }
        }

        chunk.Slice(lstate.match_sel, filtered);

        if (lstate.input_index != input.size()) {
          // We still have more input rows to process
          lstate.state = SpatialJoinState::SCAN;
          return OperatorResultType::HAVE_MORE_OUTPUT;
        }

        if (IsLeftOuterJoin(join_type)) {
          // Before we can ask for more input, we need to emit the outer left
          // side But we need a clean output chunk, so we need to return here
          // (cant just fall through)

          lstate.state = SpatialJoinState::EMIT_LHS;
          return OperatorResultType::HAVE_MORE_OUTPUT;
        }

        // Otherwise, we need to wait for more input
        lstate.state = SpatialJoinState::INIT;
        return OperatorResultType::NEED_MORE_INPUT;
      }
      //--------------------------------------------------------------------------------------------------------------
      // EMIT LEFT OUTER
      //--------------------------------------------------------------------------------------------------------------
      case SpatialJoinState::EMIT_LHS: {
        // Emit the outer left side

        idx_t remaining_count = 0;
        for (idx_t i = 0; i < input.size(); i++) {
          if (!lstate.left_outer_marker[i]) {
            lstate.lhs_match_sel.set_index(remaining_count++, i);
          }
        }

        if (remaining_count > 0) {
          chunk.Slice(lstate.probe_side_row_chunk, lstate.lhs_match_sel,
                      remaining_count);

          // Null the RHS columns
          for (idx_t i = 0; i < build_side_output_columns.size(); i++) {
            auto& target = chunk.data[probe_side_output_columns.size() + i];
            ConstantVector::SetNull(target, count_t(remaining_count));
          }
        }

        lstate.state = SpatialJoinState::INIT;
        return OperatorResultType::NEED_MORE_INPUT;
      }
      default:
        D_ASSERT(false);
        break;
    }
  }
}

//----------------------------------------------------------------------------------------------------------------------
// Source Interface
//----------------------------------------------------------------------------------------------------------------------
class SpatialJoinGlobalSourceState final : public GlobalSourceState {
 public:
  explicit SpatialJoinGlobalSourceState(const PhysicalSpatialJoin& op)
    : op(op) {
    D_ASSERT(op.sink_state);
    const auto& state = downCast<SpatialJoinGlobalOperatorState>(*op.op_state);

    // Initialize a parallel scan
    std::vector<column_t> column_ids;

    column_ids.insert(column_ids.end(), op.build_side_output_columns.begin(),
                      op.build_side_output_columns.end());

    // Also add the match column
    column_ids.push_back(op.build_side_key_types.size() +
                         op.build_side_payload_types.size());

    // We dont need to keep the tuples aroun after scanning
    state.collection->InitializeScan(scan_state, std::move(column_ids),
                                     TupleDataPinProperties::UNPIN_AFTER_DONE);

    tuples_maximum = state.collection->Count();
  }

  const PhysicalSpatialJoin& op;

  absl::Mutex scan_lock;
  TupleDataParallelScanState scan_state;

  // How many tuples we have scanned so far
  idx_t tuples_maximum = 0;
  std::atomic<idx_t> tuples_scanned = {0};

 public:
  idx_t MaxThreads() override {
    const auto& state = downCast<SpatialJoinGlobalOperatorState>(*op.op_state);
    return state.collection->ChunkCount();
  }

  bool Scan(TupleDataLocalScanState& local_scan, DataChunk& chunk) {
    const auto& collection =
      downCast<SpatialJoinGlobalOperatorState>(*op.op_state).collection;

    absl::MutexLock guard(scan_lock);
    const auto not_empty = collection->Scan(scan_state, local_scan, chunk);
    tuples_scanned += chunk.size();

    return not_empty;
  }
};

class SpatialJoinLocalSourceState final : public LocalSourceState {
 public:
  explicit SpatialJoinLocalSourceState(const PhysicalSpatialJoin& op)
    : match_sel(STANDARD_VECTOR_SIZE) {
    D_ASSERT(op.sink_state);
    const auto& state = downCast<SpatialJoinGlobalOperatorState>(*op.op_state);

    std::vector<column_t> column_ids;

    column_ids.insert(column_ids.end(), op.build_side_output_columns.begin(),
                      op.build_side_output_columns.end());

    // Also add the match column
    column_ids.push_back(op.build_side_key_types.size() +
                         op.build_side_payload_types.size());

    // We dont need to keep the tuples aroun after scanning
    state.collection->InitializeScan(scan_state, std::move(column_ids));
    state.collection->InitializeScanChunk(scan_state, scan_chunk);
  }

  TupleDataLocalScanState scan_state;
  DataChunk scan_chunk;
  SelectionVector match_sel;
};

std::unique_ptr<GlobalSourceState> PhysicalSpatialJoin::GetGlobalSourceState(
  ClientContext& context) const {
  auto gstate = std::make_unique<SpatialJoinGlobalSourceState>(*this);
  return std::move(gstate);
}

std::unique_ptr<LocalSourceState> PhysicalSpatialJoin::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate_p) const {
  auto lstate = std::make_unique<SpatialJoinLocalSourceState>(*this);
  return std::move(lstate);
}

SourceResultType PhysicalSpatialJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  D_ASSERT(PropagatesBuildSide(join_type));

  auto& gstate = downCast<SpatialJoinGlobalSourceState>(input.global_state);
  auto& lstate = downCast<SpatialJoinLocalSourceState>(input.local_state);

  if (!gstate.Scan(lstate.scan_state, lstate.scan_chunk)) {
    return SourceResultType::FINISHED;
  }

  const auto matches =
    FlatVector::GetDataMutable<bool>(lstate.scan_chunk.data.back());

  idx_t result_count = 0;
  for (idx_t i = 0; i < lstate.scan_chunk.size(); i++) {
    if (!matches[i]) {
      lstate.match_sel.set_index(result_count++, i);
    }
  }

  if (result_count > 0) {
    const auto lhs_col_count = probe_side_output_columns.size();
    const auto rhs_col_count = build_side_output_columns.size();

    // Null the LHS columns
    for (idx_t i = 0; i < lhs_col_count; i++) {
      auto& target = chunk.data[i];
      ConstantVector::SetNull(target, count_t(result_count));
    }

    // Set the RHS columns
    for (idx_t i = 0; i < rhs_col_count; i++) {
      auto& target = chunk.data[lhs_col_count + i];
      // Offset by one here to skip the match column
      target.Slice(lstate.scan_chunk.data[i], lstate.match_sel, result_count);
    }
  }

  chunk.SetCardinalityUnsafe(result_count);
  return SourceResultType::HAVE_MORE_OUTPUT;
}

//----------------------------------------------------------------------------------------------------------------------
// Misc
//----------------------------------------------------------------------------------------------------------------------

ProgressData PhysicalSpatialJoin::GetProgress(ClientContext& context,
                                              GlobalSourceState& gstate) const {
  const auto& state = downCast<SpatialJoinGlobalSourceState>(gstate);
  ProgressData res;
  if (state.tuples_maximum) {
    res.done = state.tuples_scanned.load();
    res.total = state.tuples_maximum;
  } else {
    res.SetInvalid();
  }
  return res;
}

}  // namespace duckdb
