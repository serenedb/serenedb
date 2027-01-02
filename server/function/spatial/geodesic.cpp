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

#include "server/function/spatial/geodesic.hpp"

#include "geodesic.h"
#include "iresearch/vector/executor/generic.hpp"
#include "server/function/spatial/geometry/columnar_geometry.hpp"
#include "server/function/spatial/geometry/local_state.hpp"
#include "server/function/spatial/settings.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/util/function_builder.hpp"

namespace duckdb {
namespace {

// ######################################################################################################################
//  Geodesic Functions
// ######################################################################################################################

const geod_geodesic& Earth() {
  static const auto kEarth = [] {
    geod_geodesic earth;
    geod_init(&earth, 6378137, 1 / 298.257223563);
    return earth;
  }();
  return kEarth;
}

class Spheroid {
 public:
  explicit Spheroid(const ExpressionState& state)
    : order(AxisOrder::Get(state)) {}

  double GetDistance(const sgl::vertex_xy& lhs,
                     const sgl::vertex_xy& rhs) const {
    const auto lhs_position = order.ToLatLon(lhs);
    const auto rhs_position = order.ToLatLon(rhs);
    double distance;
    geod_inverse(&geod, lhs_position.x, lhs_position.y, rhs_position.x,
                 rhs_position.y, &distance, nullptr, nullptr);
    return distance;
  }

  template<typename VERTICES>
  double GetLineLength(const VERTICES& line) const {
    if (line.size() < 2) {
      return 0;
    }
    const auto path = GetPath(line, line.size(), true);
    double length;
    geod_polygon_compute(&geod, &path, 0, 1, nullptr, &length);
    return length;
  }

  template<typename VERTICES>
  double GetRingLength(const VERTICES& ring) const {
    if (ring.size() < 4) {
      return 0;
    }
    const auto path = GetPath(ring, ring.size() - 1, false);
    double length;
    geod_polygon_compute(&geod, &path, 0, 1, nullptr, &length);
    return length;
  }

  template<typename VERTICES>
  double GetRingArea(const VERTICES& ring) const {
    if (ring.size() < 4) {
      return 0;
    }
    const auto path = GetPath(ring, ring.size() - 1, false);
    double area;
    geod_polygon_compute(&geod, &path, 0, 1, &area, nullptr);
    return std::abs(area);
  }

 private:
  template<typename VERTICES>
  geod_polygon GetPath(const VERTICES& vertices, size_t count,
                       bool is_line) const {
    geod_polygon path;
    geod_polygon_init(&path, is_line);
    for (size_t i = 0; i < count; i++) {
      const auto position = order.ToLatLon(vertices[i]);
      geod_polygon_addpoint(&geod, &path, position.x, position.y);
    }
    return path;
  }

  const AxisOrder& order;
  const geod_geodesic& geod = Earth();
};

template<typename MEASURE>
struct SpheroidMeasure {
  using COLUMNS = MEASURE::COLUMNS;

  static void ExecuteColumns(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    const Spheroid spheroid(state);

    GenericExecutor::ExecuteUnary<COLUMNS, PrimitiveType<double>>(
      args.data[0], result, args.size(), [&](const COLUMNS& columns) {
        return MEASURE::Add(spheroid, columns, 0);
      });
  }

  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    const Spheroid spheroid(state);

    UnaryExecutor::Execute<string_t, double>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        double total = 0;
        sgl::visit_parts_of<COLUMNS::TYPE>(
          geom, [&](const sgl::geometry& part) {
            total = MEASURE::Add(spheroid, typename COLUMNS::ROWS(part), total);
          });
        return total;
      });
  }

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, MEASURE::NAME, [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetBind(AxisOrder::Bind);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter(MEASURE::PARAMETER, MEASURE::GetType());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetBind(AxisOrder::Bind);
          variant.SetFunction(ExecuteColumns);
          variant.CanThrowErrors();
        });

        func.SetDescription(MEASURE::DESCRIPTION);

        func.SetCategory("spheroid");
      });
  }
};

//======================================================================================================================
// ST_Area_Spheroid
//======================================================================================================================

struct ST_Area_Spheroid {
  static constexpr auto NAME = "ST_Area_Spheroid";
  static constexpr auto PARAMETER = "poly";
  using COLUMNS = PolygonType<2>;

  static LogicalType GetType() { return GeoTypes::POLYGON_2D(); }

  template<typename PART>
  static double Add(const Spheroid& spheroid, const PART& part, double total) {
    part.visit_rings([&](const auto& ring, bool is_shell) {
      const auto area = spheroid.GetRingArea(ring);
      total += is_shell ? area : -area;
    });
    return total;
  }

  static constexpr auto DESCRIPTION = R"(
    Returns the area of a geometry in meters, using an ellipsoidal model of the earth

    The input geometry is assumed to be in the [EPSG:4326](https://en.wikipedia.org/wiki/World_Geodetic_System) coordinate system (WGS84), with [latitude, longitude] axis order and the area is returned in square meters. This function uses the [GeographicLib](https://geographiclib.sourceforge.io/) library, calculating the area using an ellipsoidal model of the earth. This is a highly accurate method for calculating the area of a polygon taking the curvature of the earth into account, but is also the slowest.

    Returns `0.0` for any geometry that is not a `POLYGON`, `MULTIPOLYGON` or `GEOMETRYCOLLECTION` containing polygon geometries.
	)";
};

//======================================================================================================================
// ST_Perimeter_Spheroid
//======================================================================================================================

struct ST_Perimeter_Spheroid {
  static constexpr auto NAME = "ST_Perimeter_Spheroid";
  static constexpr auto PARAMETER = "poly";
  using COLUMNS = PolygonType<2>;

  static LogicalType GetType() { return GeoTypes::POLYGON_2D(); }

  template<typename PART>
  static double Add(const Spheroid& spheroid, const PART& part, double total) {
    part.visit_rings(
      [&](const auto& ring, bool) { total += spheroid.GetRingLength(ring); });
    return total;
  }

  static constexpr auto DESCRIPTION = R"(
		Returns the length of the perimeter in meters using an ellipsoidal model of the earths surface

		The input geometry is assumed to be in the [EPSG:4326](https://en.wikipedia.org/wiki/World_Geodetic_System) coordinate system (WGS84), with [latitude, longitude] axis order and the length is returned in meters. This function uses the [GeographicLib](https://geographiclib.sourceforge.io/) library, calculating the perimeter using an ellipsoidal model of the earth. This is a highly accurate method for calculating the perimeter of a polygon taking the curvature of the earth into account, but is also the slowest.

		Returns `0.0` for any geometry that is not a `POLYGON`, `MULTIPOLYGON` or `GEOMETRYCOLLECTION` containing polygon geometries.
	)";
};

//======================================================================================================================
// ST_Length_Spheroid
//======================================================================================================================

struct ST_Length_Spheroid {
  static constexpr auto NAME = "ST_Length_Spheroid";
  static constexpr auto PARAMETER = "line";
  using COLUMNS = LineStringType<2>;

  static LogicalType GetType() { return GeoTypes::LINESTRING_2D(); }

  template<typename PART>
  static double Add(const Spheroid& spheroid, const PART& part, double total) {
    return total + spheroid.GetLineLength(part);
  }

  static constexpr auto DESCRIPTION = R"(
		Returns the length of the input geometry in meters, using an ellipsoidal model of the earth

		The input geometry is assumed to be in the [EPSG:4326](https://en.wikipedia.org/wiki/World_Geodetic_System) coordinate system (WGS84), with [latitude, longitude] axis order and the length is returned in meters. This function uses the [GeographicLib](https://geographiclib.sourceforge.io/) library, calculating the length using an ellipsoidal model of the earth. This is a highly accurate method for calculating the length of a line geometry taking the curvature of the earth into account, but is also the slowest.

		Returns `0.0` for any geometry that is not a `LINESTRING`, `MULTILINESTRING` or `GEOMETRYCOLLECTION` containing line geometries.
	)";
};

//======================================================================================================================
// ST_Distance_Spheroid
//======================================================================================================================

struct ST_Distance_Spheroid {
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    const Spheroid spheroid(state);

    GenericExecutor::ExecuteBinary<PointType, PointType, PrimitiveType<double>>(
      args.data[0], args.data[1], result, args.size(),
      [&](const PointType& lhs, const PointType& rhs) {
        return spheroid.GetDistance(lhs, rhs);
      });
  }

  static constexpr auto DESCRIPTION = R"(
    Returns the distance between two geometries in meters using an ellipsoidal model of the earths surface

	The input geometry is assumed to be in the [EPSG:4326](https://en.wikipedia.org/wiki/World_Geodetic_System) coordinate system (WGS84), with [latitude, longitude] axis order and the distance limit is expected to be in meters. This function uses the [GeographicLib](https://geographiclib.sourceforge.io/) library to solve the [inverse geodesic problem](https://en.wikipedia.org/wiki/Geodesics_on_an_ellipsoid#Solution_of_the_direct_and_inverse_problems), calculating the distance between two points using an ellipsoidal model of the earth. This is a highly accurate method for calculating the distance between two arbitrary points taking the curvature of the earths surface into account, but is also the slowest.
	)";

  static constexpr auto EXAMPLE = R"(
	-- Note: the coordinates are in WGS84 and [latitude, longitude] axis order
	-- Whats the distance between New York and Amsterdam (JFK and AMS airport)?
	SELECT st_distance_spheroid(
	st_point(40.6446, -73.7797),
	st_point(52.3130, 4.7725)
	);
	----
	5863418.7459356235
	-- Roughly 5863km!
	)";

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Distance_Spheroid", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("p1", GeoTypes::POINT_2D());
          variant.AddParameter("p2", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetBind(AxisOrder::Bind);

          variant.SetFunction(Execute);
          variant.CanThrowErrors();
        });

        func.SetExample(EXAMPLE);
        func.SetDescription(DESCRIPTION);

        func.SetCategory("spheroid");
      });
  }
};

//======================================================================================================================
// ST_DWithin_Spheroid
//======================================================================================================================

struct ST_DWithin_Spheroid {
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    const Spheroid spheroid(state);

    GenericExecutor::ExecuteTernary<PointType, PointType, PrimitiveType<double>,
                                    PrimitiveType<bool>>(
      args.data[0], args.data[1], args.data[2], result, args.size(),
      [&](const PointType& lhs, const PointType& rhs,
          const PrimitiveType<double>& limit) {
        return spheroid.GetDistance(lhs, rhs) <= limit.val;
      });
  }

  static constexpr auto DESCRIPTION = R"(
		Returns if two POINT_2D's are within a target distance in meters, using an ellipsoidal model of the earths surface

		The input geometry is assumed to be in the [EPSG:4326](https://en.wikipedia.org/wiki/World_Geodetic_System) coordinate system (WGS84), with [latitude, longitude] axis order and the distance is returned in meters. This function uses the [GeographicLib](https://geographiclib.sourceforge.io/) library to solve the [inverse geodesic problem](https://en.wikipedia.org/wiki/Geodesics_on_an_ellipsoid#Solution_of_the_direct_and_inverse_problems), calculating the distance between two points using an ellipsoidal model of the earth. This is a highly accurate method for calculating the distance between two arbitrary points taking the curvature of the earths surface into account, but is also the slowest.
	)";

  // TODO: add example
  static constexpr auto EXAMPLE = "";

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_DWithin_Spheroid", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("p1", GeoTypes::POINT_2D());
          variant.AddParameter("p2", GeoTypes::POINT_2D());
          variant.AddParameter("distance", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::BOOLEAN);
          variant.SetBind(AxisOrder::Bind);

          variant.SetFunction(Execute);
          variant.CanThrowErrors();
        });

        func.SetExample(EXAMPLE);
        func.SetDescription(DESCRIPTION);

        func.SetCategory("spheroid");
      });
  }
};

}  // namespace

void RegisterGeodesicModule(BuiltinFunctions& loader) {
  SpheroidMeasure<ST_Area_Spheroid>::Register(loader);
  SpheroidMeasure<ST_Perimeter_Spheroid>::Register(loader);
  SpheroidMeasure<ST_Length_Spheroid>::Register(loader);
  ST_Distance_Spheroid::Register(loader);
  ST_DWithin_Spheroid::Register(loader);
}

}  // namespace duckdb
