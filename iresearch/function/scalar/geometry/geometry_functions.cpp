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

#include "iresearch/function/scalar/geometry_functions.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>

#include "iresearch/common/types/geometry.hpp"
#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/geo/accessors.hpp"
#include "iresearch/geo/boxes.hpp"
#include "iresearch/geo/sphere.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/geometry_stats.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

template<typename MakeFunction>
static ScalarFunctionSet ForEachGeoType(MakeFunction&& make_function) {
  ScalarFunctionSet set;
  for (const auto id : {LogicalTypeId::GEOMETRY, LogicalTypeId::GEOGRAPHY}) {
    set.AddFunction(make_function(LogicalType{id}));
  }
  return set;
}

static void FromWKBFunction(DataChunk& input, ExpressionState& state,
                            Vector& result) {
  Geometry::FromBinary(input.data[0], result, input.size(), true);
}

template<typename ToGeometry>
static void GeogFrom(DataChunk& input, Vector& result,
                     ToGeometry&& to_geometry) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    input.data[0], result, [&](const string_t& value) {
      if (irs::geo::HasProjectedSrid(value.AsView())) {
        throw InvalidInputException(std::string{irs::geo::kOnlyLonLat});
      }
      string_t geometry;
      to_geometry(value, geometry, heap);
      return irs::geo::OntoGlobe(geometry, heap);
    });
}

static void GeogFromWKBFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  GeogFrom(input, result,
           [](const string_t& wkb, string_t& geometry, StringHeap& heap) {
             Geometry::FromBinary(wkb, geometry, heap, true);
           });
}

static void GeogFromTextFunction(DataChunk& input, ExpressionState& state,
                                 Vector& result) {
  GeogFrom(input, result,
           [](const string_t& text, string_t& geometry, StringHeap& heap) {
             Geometry::FromString(text, geometry, heap, true, QueryLocation());
           });
}

static auto FromWKBStats(ClientContext& context, FunctionStatisticsInput& input)
  -> std::unique_ptr<BaseStatistics> {
  const auto& child_stats = input.child_stats[0];

  // Start from fully unknown geometry stats and copy over the validity
  // (null-ness) of the input.
  auto result = GeometryStats::CreateUnknown(input.expr.GetReturnType());
  result.CopyValidity(child_stats);

  if (!StringStats::HasMinMax(child_stats)) {
    // No min/max available, we can't say anything about the types
    return result.ToUnique();
  }

  // The lexicographically smallest and largest WKB blobs. Any prefix shared by
  // both is shared by every row, so if the first 5 bytes (byte order + type
  // meta) match, all rows have the exact same geometry type and ZM flags.
  const auto min_blob = StringStats::Min(child_stats);
  const auto max_blob = StringStats::Max(child_stats);

  constexpr idx_t WKB_HEADER_SIZE = sizeof(uint8_t) + sizeof(uint32_t);
  if (min_blob.size() < WKB_HEADER_SIZE || max_blob.size() < WKB_HEADER_SIZE) {
    return result.ToUnique();
  }
  if (memcmp(min_blob.data(), max_blob.data(), WKB_HEADER_SIZE) != 0) {
    // The headers differ, so multiple geometry types may be present
    return result.ToUnique();
  }

  // Now parse the 5-byte WKB header (byte order + type meta) into a
  // geometry/vertex type.
  const auto* header = min_blob.data();
  const auto meta = header[0] == 1 ? absl::little_endian::Load32(header + 1)
                                   : absl::big_endian::Load32(header + 1);

  const WKBTypeCode type_code(meta);
  if (!type_code.HasValidType() || !type_code.HasValidVertexType()) {
    // Unsupported or invalid geometry type, we can't say anything about the
    // types
    return result.ToUnique();
  }
  const auto geom_type = type_code.GetType();
  const auto vert_type = type_code.GetVertexType();

  // The single inferred type implies a minimum body length: a POINT serializes
  // all of its ordinates inline (even when empty, encoded as NaNs); every other
  // type serializes at least a 4-byte element count. If the shortest row (the
  // exact minimum over all rows) can't hold that, the column has a truncated
  // blob, so bail.
  const auto min_valid_size =
    geom_type == GeometryType::POINT
      ? WKB_HEADER_SIZE + GetDimensions(vert_type) * sizeof(double)
      : WKB_HEADER_SIZE + sizeof(uint32_t);

  const auto min_len = StringStats::MinStringLength(child_stats);
  if (!min_len.IsValid() || min_len.GetIndex() < min_valid_size) {
    // Only bounds the byte envelope, not that a declared element count matches
    // the body. In general, we cant guarantee that the WKB is valid without
    // parsing every row. But we're generally OK with optimizing assuming valid
    // input - anything else is essentially UB.
    return result.ToUnique();
  }

  // All rows share this single geometry type. The extent and emptiness can't be
  // inferred from the truncated string stats, so those remain unknown.
  auto& types = GeometryStats::GetTypes(result);
  types = GeometryTypeSet::Empty();
  types.Add(geom_type, vert_type);

  return result.ToUnique();
}

ScalarFunction StGeomfromwkbFun::GetFunction() {
  ScalarFunction function({}, LogicalType::GEOMETRY(), FromWKBFunction);
  function.GetSignature().AddParameter("wkb", LogicalType::BLOB);
  function.SetStatisticsCallback(FromWKBStats);
  // throws when the input is not valid WKB
  function.SetFallible();
  return function;
}

ScalarFunction StGeogfromwkbFun::GetFunction() {
  ScalarFunction function({}, LogicalType::GEOGRAPHY(), GeogFromWKBFunction);
  function.GetSignature().AddParameter("wkb", LogicalType::BLOB);
  function.SetStatisticsCallback(FromWKBStats);
  function.SetFallible();
  return function;
}

ScalarFunction StGeogfromtextFun::GetFunction() {
  ScalarFunction function({}, LogicalType::GEOGRAPHY(), GeogFromTextFunction);
  function.GetSignature().AddParameter("text", LogicalType::VARCHAR);
  function.SetFallible();
  return function;
}

static void ToWKBFunction(DataChunk& input, ExpressionState& state,
                          Vector& result) {
  Geometry::ToBinary(input.data[0], result);
}

ScalarFunctionSet StAswkbFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    ScalarFunction function({}, LogicalType::BLOB, ToWKBFunction);
    function.GetSignature().AddParameter("geom", type);
    return function;
  });
}

static void ToWKTFunction(DataChunk& input, ExpressionState& state,
                          Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    input.data[0], result,
    [&](const string_t& geom) { return Geometry::ToString(heap, geom); });
}

ScalarFunctionSet StAstextFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    ScalarFunction function({}, LogicalType::VARCHAR, ToWKTFunction);
    function.GetSignature().AddParameter("geom", type);
    return function;
  });
}

static void IntersectsExtentFunction(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  irs::geo::BoxesIntersect(input.data[0], input.data[1], input.size(), result);
}

// Prune row groups for `geom1 && geom2` (a.k.a. ST_Intersects_Extent), which is
// true iff the two bounding boxes intersect. One argument must be a constant
// geometry; the other is the column we prune against. Both operands' statistics
// are derived for us (the constant's geometry stats already carry its bounding
// box, and the column's look through any CRS-only cast), so this works
// regardless of which side the constant is on.
static FilterPropagateResult IntersectsExtentFilterPrune(
  const FunctionStatisticsPruneInput& input) {
  auto& children = input.function.GetChildren();
  if (children.size() != 2) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  // Constants are folded by the time we get here, so the constant operand is a
  // plain BoundConstantExpression.
  const auto lhs_is_const =
    children[0]->GetExpressionType() == ExpressionType::VALUE_CONSTANT;
  const auto rhs_is_const =
    children[1]->GetExpressionType() == ExpressionType::VALUE_CONSTANT;
  if (lhs_is_const == rhs_is_const) {
    // Need exactly one constant operand and one column operand.
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  const idx_t constant_idx = lhs_is_const ? 0 : 1;

  auto column_stats = input.ChildStats(1 - constant_idx);
  auto constant_stats = input.ChildStats(constant_idx);
  if (!column_stats ||
      column_stats->GetStatsType() != StatisticsType::GEOMETRY_STATS ||
      !constant_stats ||
      constant_stats->GetStatsType() != StatisticsType::GEOMETRY_STATS) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!column_stats->CanHaveNoNull()) {
    // no non-null values are possible: always false
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  const auto& col_extent = GeometryStats::GetExtent(*column_stats);
  if (!col_extent.CanPruneXY()) {
    // If neither axis is set (the extent is empty or fully unknown), we cannot
    // prune.
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }

  const auto& const_extent = GeometryStats::GetExtent(*constant_stats);
  if (const_extent.IsEmptyXY()) {
    // An empty constant geometry never intersects anything.
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  const auto model = ModelOf(column_stats->GetType());
  if (!const_extent.IntersectsXY(col_extent, model)) {
    // The column zonemap does not intersect the constant: no row can match.
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  if (const_extent.ContainsXY(col_extent, model)) {
    // The constant fully covers the column zonemap, so every row that is
    // represented in the zonemap matches. Rows that are not represented in it
    // do not: NULL rows (the predicate evaluates to NULL for them) and empty
    // geometries (which contribute no vertices, but never intersect anything).
    // Only when neither can be present may we prune the filter away entirely.
    if (column_stats->CanHaveNull() ||
        GeometryStats::GetFlags(*column_stats).HasEmptyGeometry()) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    return FilterPropagateResult::FILTER_ALWAYS_TRUE;
  }
  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

static ScalarFunctionSet IntersectsExtent(bind_scalar_function_t bind) {
  return ForEachGeoType([&](const LogicalType& type) {
    ScalarFunction function({}, LogicalType::BOOLEAN, IntersectsExtentFunction,
                            bind);
    function.GetSignature()
      .AddParameter("geom1", type)
      .AddParameter("geom2", type);
    function.SetFilterPruneCallback(IntersectsExtentFilterPrune);
    return function;
  });
}

ScalarFunctionSet StIntersectsExtentFun::GetFunctions() {
  return IntersectsExtent(GeoTypes::PropagateCRS);
}

ScalarFunctionSet ExtentsOverlapFun::GetFunctions() {
  return IntersectsExtent(nullptr);
}

static Value GetCRSValue(const LogicalType& logical_type) {
  const auto* crs = GeoType::GetCRS(logical_type);
  return crs ? Value(crs->GetDefinition()) : Value(LogicalTypeId::VARCHAR);
}

static void CRSFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  auto& type = args.data[0].GetType();
  result.Reference(GetCRSValue(type), count_t(args.size()));
}

static std::unique_ptr<Expression> BindCRSFunctionExpression(
  FunctionBindExpressionInput& input) {
  const auto& return_type = input.children[0]->GetReturnType();
  if (!GeoType::IsGeo(return_type)) {
    // parameter - unknown return type
    return nullptr;
  }

  return std::make_unique<BoundConstantExpression>(GetCRSValue(return_type));
}

static std::unique_ptr<FunctionData> BindCRSFunction(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();

  if (!GeoType::IsGeo(arguments[0]->GetReturnType())) {
    return nullptr;
  }

  // Propagate the CRS from the input argument to the parameter type
  bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
  return nullptr;
}

ScalarFunctionSet StCrsFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    ScalarFunction function({}, LogicalType::VARCHAR, CRSFunction,
                            BindCRSFunction);
    function.GetSignature().AddParameter("geom", type);
    function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
    function.SetBindExpressionCallback(BindCRSFunctionExpression);
    return function;
  });
}

static std::unique_ptr<FunctionData> SetCRSBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();

  // Check if the CRS is set in the second argument
  const auto crs_val = input.GetConstant(1);
  if (crs_val.IsNull()) {
    return nullptr;
  }

  const auto& crs_str = StringValue::Get(crs_val);

  // Try to convert to identify, or pass on the raw string (better than nothing)
  const auto lookup = CoordinateReferenceSystem::TryIdentify(crs_str);
  bound_function.SetReturnType(
    GeoType::WithCRS(bound_function.GetReturnType(),
                     lookup ? lookup->GetDefinition() : crs_str));
  return nullptr;
}

static void SetCRSFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  result.Reinterpret(args.data[0]);
}

ScalarFunctionSet StSetcrsFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    ScalarFunction function({}, type, SetCRSFunction, SetCRSBind);
    function.GetSignature()
      .AddParameter("geom", type)
      .AddParameter("crs", LogicalType::VARCHAR);
    return function;
  });
}

namespace {

struct VertexExtractBindData final : public FunctionData {
  explicit VertexExtractBindData(idx_t vertex_index)
    : vertex_index(vertex_index) {}

  idx_t vertex_index;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<VertexExtractBindData>(vertex_index);
  }

  auto Equals(const FunctionData& other) const -> bool override {
    auto& other_bind = downCast<VertexExtractBindData>(other);
    return vertex_index == other_bind.vertex_index;
  }
};

}  // namespace

static auto VertexExtractBind(BindScalarFunctionInput& input)
  -> std::unique_ptr<FunctionData> {
  const auto vertex_val = input.GetNonNullConstant(1);
  const auto vertex_str = absl::AsciiStrToLower(StringValue::Get(vertex_val));
  if (vertex_str == "x") {
    return std::make_unique<VertexExtractBindData>(static_cast<idx_t>(0));
  }
  if (vertex_str == "y") {
    return std::make_unique<VertexExtractBindData>(static_cast<idx_t>(1));
  }
  if (vertex_str == "z") {
    return std::make_unique<VertexExtractBindData>(static_cast<idx_t>(2));
  }
  if (vertex_str == "m") {
    return std::make_unique<VertexExtractBindData>(static_cast<idx_t>(3));
  }
  throw BinderException(
    "vertex_extract: invalid vertex argument '%s', expected one of 'x', 'y', "
    "'z', or 'm'",
    vertex_str);
}

static auto VertexExtractStats(ClientContext& context,
                               FunctionStatisticsInput& input)
  -> std::unique_ptr<BaseStatistics> {
  const auto& child_stats = input.child_stats;
  const auto& bind_data = downCast<VertexExtractBindData>(*input.bind_data);

  const auto& box = GeometryStats::GetExtent(child_stats[0]);
  const auto extent = ModelOf(child_stats[0].GetType()) == GeometryModel::SPHERE
                        ? irs::geo::SphereToPlane(box)
                        : box;
  const auto& types = GeometryStats::GetTypes(child_stats[0]);
  const auto& flags = GeometryStats::GetFlags(child_stats[0]);

  auto new_stats = NumericStats::CreateUnknown(LogicalType::DOUBLE);

  if (!types.Has(GeometryType::POINT) || !flags.HasNonEmptyGeometry()) {
    // No non-empty points present, so vertex extraction will always return NULL
    *input.expr_ptr =
      std::make_unique<BoundConstantExpression>(Value(LogicalType::DOUBLE));
    new_stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
    new_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    return new_stats.ToUnique();
  }

  new_stats.CopyValidity(child_stats[0]);

  if (!types.HasOnly(GeometryType::POINT)) {
    // If there are non-point geometries, we cannot guarantee that all rows will
    // yield a valid value
    new_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }

  // If there are empty geometries, we cannot guarantee that all rows will yield
  // a valid value
  if (flags.HasEmptyGeometry()) {
    new_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }

  if (bind_data.vertex_index == 2) {
    // Z is absent on XY and XYM points
    if (types.Has(VertexType::XY) || types.Has(VertexType::XYM)) {
      new_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    }
    if (!types.Has(VertexType::XYZ) && !types.Has(VertexType::XYZM)) {
      // If there are no vertex types with Z, we can guarantee that all rows
      // will yield NULL
      *input.expr_ptr =
        std::make_unique<BoundConstantExpression>(Value(LogicalType::DOUBLE));
      new_stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
      new_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
      return new_stats.ToUnique();
    }
  }

  if (bind_data.vertex_index == 3) {
    // M is absent on XY and XYZ points
    if (types.Has(VertexType::XY) || types.Has(VertexType::XYZ)) {
      new_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    }
    if (!types.Has(VertexType::XYM) && !types.Has(VertexType::XYZM)) {
      // If there are no vertex types with M, we can guarantee that all rows
      // will yield NULL
      *input.expr_ptr =
        std::make_unique<BoundConstantExpression>(Value(LogicalType::DOUBLE));
      new_stats.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
      new_stats.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
      return new_stats.ToUnique();
    }
  }

  if (bind_data.vertex_index == 0 && extent.HasXY()) {  // X
    NumericStats::SetMin(new_stats, extent.x_min);
    NumericStats::SetMax(new_stats, extent.x_max);
    return new_stats.ToUnique();
  }
  if (bind_data.vertex_index == 1 && extent.HasXY()) {  // Y
    NumericStats::SetMin(new_stats, extent.y_min);
    NumericStats::SetMax(new_stats, extent.y_max);
    return new_stats.ToUnique();
  }
  if (bind_data.vertex_index == 2 && extent.HasZ()) {  // Z
    NumericStats::SetMin(new_stats, extent.z_min);
    NumericStats::SetMax(new_stats, extent.z_max);
    return new_stats.ToUnique();
  }
  if (bind_data.vertex_index == 3 && extent.HasM()) {  // M
    NumericStats::SetMin(new_stats, extent.m_min);
    NumericStats::SetMax(new_stats, extent.m_max);
    return new_stats.ToUnique();
  }

  return nullptr;
}

static auto VertexExtractFunction(DataChunk& input, ExpressionState& state,
                                  Vector& result) {
  const auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& bind_data =
    downCast<VertexExtractBindData>(*func_expr.BindInfo());
  irs::geo::OrdinatesOrNull(input.data[0], bind_data.vertex_index, input.size(),
                            result);
}

ScalarFunctionSet VertexExtractFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    ScalarFunction function({}, LogicalTypeId::DOUBLE, VertexExtractFunction,
                            VertexExtractBind, VertexExtractStats);
    function.GetSignature()
      .AddParameter("geom", type)
      .AddParameter("coordinate", LogicalTypeId::VARCHAR)
      .SetReturnType(LogicalType::DOUBLE);
    function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
    return function;
  });
}

}  // namespace duckdb
