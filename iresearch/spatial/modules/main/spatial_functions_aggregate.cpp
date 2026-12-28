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

#include "iresearch/common/types/geometry.hpp"
#include "iresearch/spatial/geometry/geometry_local_state.hpp"
#include "iresearch/spatial/modules/main/spatial_functions.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/spatial/util/function_builder.hpp"

namespace duckdb {
namespace {

//------------------------------------------------------------------------
// ENVELOPE AGG
//------------------------------------------------------------------------
struct ExtentAggFunction {
  template<typename STATE>
  static void Initialize(STATE& state) {
    state = GeometryExtent::Empty();
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target.Merge(source, GeometryModel::PLANE);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    Geometry::GetExtent(input, state, NanOrdinate::MISSING);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& agg, idx_t) {
    Operation<INPUT_TYPE, STATE, OP>(state, input, agg);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.IsEmptyXY()) {
      finalize_data.ReturnNull();
      return;
    }

    target = GeometryLocalState::Serialize(
      finalize_data.result,
      sgl::box_polygon(state.x_min, state.y_min, state.x_max, state.y_max));
  }

  static bool IgnoreNull() { return true; }
};

//------------------------------------------------------------------------------
// Documentation
//------------------------------------------------------------------------------
// static constexpr DocTag DOC_TAGS[] = {{"ext", "spatial"}, {"category",
// "construction"}};
static constexpr const char* DOC_DESCRIPTION = R"(
    Computes the minimal-bounding-box polygon containing the set of input geometries
)";
static constexpr const char* DOC_EXAMPLE = R"(
	SELECT ST_Extent_Agg(geom) FROM UNNEST([ST_Point(1,1), ST_Point(5,5)]) AS _(geom);
	-- POLYGON ((1 1, 1 5, 5 5, 5 1, 1 1))
)";

static constexpr const char* DOC_ALIAS_DESCRIPTION = R"(
	Alias for [ST_Extent_Agg](#st_extent_agg).

	Computes the minimal-bounding-box polygon containing the set of input geometries.
)";

}  // namespace

//------------------------------------------------------------------------
// Register
//------------------------------------------------------------------------
void RegisterSpatialAggregateFunctions(BuiltinFunctions& loader) {
  auto agg = AggregateFunction::UnaryAggregate<GeometryExtent, string_t,
                                               string_t, ExtentAggFunction>(
    LogicalType::GEOMETRY(), LogicalType::GEOMETRY());

  agg.SetBindCallback(GeoTypes::PropagateCRS);

  FunctionBuilder::RegisterAggregate(loader, "ST_Extent_Agg",
                                     [&](AggregateFunctionBuilder& func) {
                                       func.SetFunction(agg);
                                       func.SetDescription(DOC_DESCRIPTION);
                                       func.SetExample(DOC_EXAMPLE);
                                       func.CanThrowErrors();

                                       func.SetCategory("construction");
                                     });

  FunctionBuilder::RegisterAggregate(
    loader, "ST_Envelope_Agg", [&](AggregateFunctionBuilder& func) {
      func.SetFunction(agg);
      func.SetDescription(DOC_ALIAS_DESCRIPTION);
      func.SetExample(DOC_EXAMPLE);
      func.CanThrowErrors();

      func.SetCategory("construction");
    });
}

}  // namespace duckdb
