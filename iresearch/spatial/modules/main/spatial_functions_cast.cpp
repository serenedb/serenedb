#include "iresearch/spatial/modules/main/spatial_functions.hpp"
#include "iresearch/spatial/geometry/columnar_geometry.hpp"
#include "iresearch/spatial/geometry/geometry_local_state.hpp"
#include "iresearch/spatial/spatial_types.hpp"

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/vector_operations/generic_executor.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/cast/default_casts.hpp"

#include <absl/strings/str_cat.h>
#include <fmt/compile.h>
#include <fmt/format.h>

namespace duckdb {

namespace {

using LocalState = GeometryLocalState;

//######################################################################################################################
// Cast Functions
//######################################################################################################################

//======================================================================================================================
// GEOMETRY Casts
//======================================================================================================================

struct GeometryCasts {

	//------------------------------------------------------------------------------------------------------------------
	// WKB_BLOB -> GEOMETRY
	//------------------------------------------------------------------------------------------------------------------
	static bool FromWKBCast(Vector &source, Vector &result, idx_t count, CastParameters &params) {
		auto &lstate = LocalState::ResetAndGet(params);
		auto &alloc = lstate.GetAllocator();

		sgl::wkb_reader reader(alloc);
		reader.set_nan_as_empty(true);

		bool success = true;

		UnaryExecutor::Execute<string_t, string_t>(
		    source, result, count, [&](const string_t &wkb) -> std::optional<string_t> {
			    const auto wkb_ptr = wkb.GetDataUnsafe();
			    const auto wkb_len = wkb.GetSize();

			    sgl::geometry geom;

			    // Try parse, if it fails, assign error message and return NULL
			    if (!reader.try_parse(geom, wkb_ptr, wkb_len)) {
				    const auto error = reader.get_error_message();
				    if (success) {
					    success = false;
					    HandleCastError::AssignError(error, params.error_message);
				    }
				    return std::nullopt;
			    }

			    return lstate.Serialize(result, geom);
		    });

		return success;
	}

	//------------------------------------------------------------------------------------------------------------------
	// Register
	//------------------------------------------------------------------------------------------------------------------
	static void Register(BuiltinFunctions &loader) {
		const auto geom_type = LogicalType::GEOMETRY();

		// Geometry -> BLOB is explicitly castable
		loader.AddCastFunction(geom_type, LogicalType::BLOB, DefaultCasts::ReinterpretCast);
	}
};

//======================================================================================================================
// POINT_{2D,3D,4D} / LINESTRING_{2D,3D} / POLYGON_{2D,3D} Casts
//======================================================================================================================

struct ColumnsCasts {

	template <typename COLUMNS>
	static bool ToVarcharCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
		ColumnsToText<COLUMNS>(source, result, count, LocalState::ResetAndGet(parameters));
		return true;
	}

	template <typename COLUMNS>
	static bool ToGeometryCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
		auto &lstate = LocalState::ResetAndGet(parameters);
		GenericExecutor::ExecuteUnary<COLUMNS, PrimitiveType<string_t>>(
		    source, result, count, [&](const COLUMNS &columns) {
			    sgl::geometry geom(COLUMNS::TYPE, COLUMNS::AXES > 2, COLUMNS::AXES > 3);
			    columns.to_rows(lstate.GetAllocator(), geom);
			    return LocalState::Serialize(result, geom);
		    });
		return true;
	}

	template <typename COLUMNS>
	static bool FromGeometryCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
		auto &lstate = LocalState::ResetAndGet(parameters);
		bool all_converted = true;
		GenericExecutor::ExecuteUnary<PrimitiveType<string_t>, COLUMNS>(
		    source, result, count, [&](const PrimitiveType<string_t> &blob) -> std::optional<typename COLUMNS::ROWS> {
			    sgl::geometry geom;
			    lstate.Deserialize(blob.val, geom);

			    const auto is_other_type = geom.get_type() != COLUMNS::TYPE;
			    if (is_other_type || (COLUMNS::TYPE == sgl::geometry_type::POINT && geom.is_empty())) [[unlikely]] {
				    HandleCastError::AssignError(absl::StrCat("Cannot cast ", is_other_type ? "non-" : "empty ",
				                                              COLUMNS::NAME, " GEOMETRY to ",
				                                              result.GetType().ToString()),
				                                 parameters);
				    all_converted = false;
				    return std::nullopt;
			    }
			    return typename COLUMNS::ROWS(geom);
		    });
		return all_converted;
	}

	template <typename COLUMNS>
	static void Register(BuiltinFunctions &loader, const LogicalType &type) {
		loader.AddCastFunction(type, LogicalType::VARCHAR,
		                       BoundCastInfo(ToVarcharCast<COLUMNS>, nullptr, LocalState::InitCast), 1);
		loader.AddCastFunction(type, LogicalType::GEOMETRY(),
		                       BoundCastInfo(ToGeometryCast<COLUMNS>, nullptr, LocalState::InitCast), 1);
		loader.AddCastFunction(LogicalType::GEOMETRY(), type,
		                       BoundCastInfo(FromGeometryCast<COLUMNS>, nullptr, LocalState::InitCast), 1);
	}

	static void Register(BuiltinFunctions &loader) {
		Register<PointColumnsType<2>>(loader, GeoTypes::POINT_2D());
		Register<PointColumnsType<3>>(loader, GeoTypes::POINT_3D());
		Register<PointColumnsType<4>>(loader, GeoTypes::POINT_4D());
		Register<LineStringType<2>>(loader, GeoTypes::LINESTRING_2D());
		Register<LineStringType<3>>(loader, GeoTypes::LINESTRING_3D());
		Register<PolygonType<2>>(loader, GeoTypes::POLYGON_2D());
		Register<PolygonType<3>>(loader, GeoTypes::POLYGON_3D());

		loader.AddCastFunction(GeoTypes::POINT_3D(), GeoTypes::POINT_2D(), DefaultCasts::GetDefaultCastFunction, 1);
		loader.AddCastFunction(GeoTypes::POINT_4D(), GeoTypes::POINT_2D(), DefaultCasts::GetDefaultCastFunction, 1);
		loader.AddCastFunction(GeoTypes::LINESTRING_3D(), GeoTypes::LINESTRING_2D(),
		                       DefaultCasts::GetDefaultCastFunction, 1);
		loader.AddCastFunction(GeoTypes::POLYGON_3D(), GeoTypes::POLYGON_2D(), DefaultCasts::GetDefaultCastFunction, 1);
	}
};

//======================================================================================================================
// BOX_{2D,2DF} Casts
//======================================================================================================================

struct BoxCasts {

	static bool ToVarcharCast(Vector &source, Vector &result, idx_t count, CastParameters &) {
		BoxToText(source, result, count);
		return true;
	}

	template <typename T>
	static bool ToGeometryCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
		using BOX_TYPE = StructTypeQuaternary<T, T, T, T>;
		auto &lstate = LocalState::ResetAndGet(parameters);
		GenericExecutor::ExecuteUnary<BOX_TYPE, PrimitiveType<string_t>>(
		    source, result, count, [&](const BOX_TYPE &box) {
			    sgl::geometry polygon;
			    sgl::polygon::init_from_bbox(lstate.GetAllocator(), box.a_val, box.b_val, box.c_val, box.d_val,
			                                 polygon);
			    return LocalState::Serialize(result, polygon);
		    });
		return true;
	}

	static void Register(BuiltinFunctions &loader) {
		loader.AddCastFunction(GeoTypes::BOX_2D(), LogicalType::VARCHAR, BoundCastInfo(ToVarcharCast), 1);
		loader.AddCastFunction(GeoTypes::BOX_2D(), LogicalType::GEOMETRY(),
		                       BoundCastInfo(ToGeometryCast<double>, nullptr, LocalState::InitCast), 1);
		loader.AddCastFunction(GeoTypes::BOX_2DF(), LogicalType::GEOMETRY(),
		                       BoundCastInfo(ToGeometryCast<float>, nullptr, LocalState::InitCast), 1);
	}
};

} // namespace

void BoxToText(const Vector &source, Vector &result, idx_t count) {
	using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;
	GenericExecutor::ExecuteUnary<BOX_TYPE, PrimitiveType<string_t>>(source, result, count, [&](const BOX_TYPE &box) {
		return StringVector::AddString(
		    result, fmt::format(FMT_COMPILE("BOX({} {}, {} {})"), box.a_val, box.b_val, box.c_val, box.d_val));
	});
}

//######################################################################################################################
// Register
//######################################################################################################################

void RegisterSpatialCastFunctions(BuiltinFunctions &loader) {
	GeometryCasts::Register(loader);
	ColumnsCasts::Register(loader);
	BoxCasts::Register(loader);
}

} // namespace duckdb
