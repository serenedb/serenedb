#include "iresearch/common/types/geometry.hpp"
#include "iresearch/spatial/geometry/geometry_local_state.hpp"
#include "iresearch/spatial/modules/main/spatial_functions.hpp"
#include "iresearch/spatial/spatial_types.hpp"
#include "iresearch/spatial/util/function_builder.hpp"

#include <array>

namespace duckdb {

namespace {

struct ExtentAggState {
	GeometryExtent extent;
	bool is_set;
};

//------------------------------------------------------------------------
// ENVELOPE AGG
//------------------------------------------------------------------------
struct ExtentAggFunction {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.extent = GeometryExtent::Empty();
		state.is_set = false;
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		target.extent.Merge(source.extent);
		target.is_set |= source.is_set;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		state.is_set |= Geometry::GetExtent(input, state.extent) != 0;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &agg, idx_t) {
		Operation<INPUT_TYPE, STATE, OP>(state, input, agg);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
			return;
		}

		const auto &extent = state.extent;
		const std::array<sgl::vertex_xy, 5> vertices {{{extent.x_min, extent.y_min},
		                                               {extent.x_min, extent.y_max},
		                                               {extent.x_max, extent.y_max},
		                                               {extent.x_max, extent.y_min},
		                                               {extent.x_min, extent.y_min}}};
		sgl::geometry ring(sgl::geometry_type::LINESTRING, false, false);
		ring.set_vertex_array(vertices.data(), vertices.size());

		sgl::geometry polygon(sgl::geometry_type::POLYGON, false, false);
		polygon.append_part(&ring);

		target = GeometryLocalState::Serialize(finalize_data.result, polygon);
	}

	static bool IgnoreNull() {
		return true;
	}
};

//------------------------------------------------------------------------------
// Documentation
//------------------------------------------------------------------------------
// static constexpr DocTag DOC_TAGS[] = {{"ext", "spatial"}, {"category", "construction"}};
static constexpr const char *DOC_DESCRIPTION = R"(
    Computes the minimal-bounding-box polygon containing the set of input geometries
)";
static constexpr const char *DOC_EXAMPLE = R"(
	SELECT ST_Extent_Agg(geom) FROM UNNEST([ST_Point(1,1), ST_Point(5,5)]) AS _(geom);
	-- POLYGON ((1 1, 1 5, 5 5, 5 1, 1 1))
)";

static constexpr const char *DOC_ALIAS_DESCRIPTION = R"(
	Alias for [ST_Extent_Agg](#st_extent_agg).

	Computes the minimal-bounding-box polygon containing the set of input geometries.
)";

} // namespace

//------------------------------------------------------------------------
// Register
//------------------------------------------------------------------------
void RegisterSpatialAggregateFunctions(BuiltinFunctions &loader) {

	auto agg = AggregateFunction::UnaryAggregate<ExtentAggState, string_t, string_t, ExtentAggFunction>(
	    LogicalType::GEOMETRY(), LogicalType::GEOMETRY());

	agg.SetBindCallback(GeoTypes::PropagateCRS);

	FunctionBuilder::RegisterAggregate(loader, "ST_Extent_Agg", [&](AggregateFunctionBuilder &func) {
		func.SetFunction(agg);
		func.SetDescription(DOC_DESCRIPTION);
		func.SetExample(DOC_EXAMPLE);
		func.CanThrowErrors();

		func.SetTag("ext", "spatial");
		func.SetTag("category", "construction");
	});

	FunctionBuilder::RegisterAggregate(loader, "ST_Envelope_Agg", [&](AggregateFunctionBuilder &func) {
		func.SetFunction(agg);
		func.SetDescription(DOC_ALIAS_DESCRIPTION);
		func.SetExample(DOC_EXAMPLE);
		func.CanThrowErrors();

		func.SetTag("ext", "spatial");
		func.SetTag("category", "construction");
	});
}

} // namespace duckdb
