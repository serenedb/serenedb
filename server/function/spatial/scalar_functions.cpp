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

// Spatial
#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <numbers>
#include <numeric>
#include <optional>

#include "iresearch/types/blob.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/executor/generic.hpp"
#include "iresearch/vector/executor/variadic.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/spatial/geometry/allocator.hpp"
#include "server/function/spatial/geometry/columnar_geometry.hpp"
#include "server/function/spatial/geometry/local_state.hpp"
#include "server/function/spatial/geometry/serialization.hpp"
#include "server/function/spatial/geometry/vertex.hpp"
#include "server/function/spatial/register.hpp"
#include "server/function/spatial/settings.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/util/binary_reader.hpp"
#include "server/function/spatial/util/distance_extract.hpp"
#include "server/function/spatial/util/function_builder.hpp"
#include "server/function/spatial/util/geometry_predicate_stats.hpp"
#include "server/function/spatial/util/math.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowInputError(
  std::string_view message, int errcode = ERRCODE_INVALID_PARAMETER_VALUE) {
  THROW_SQL_ERROR(ERR_CODE(errcode), ERR_MSG(message));
}

VertexType GetVertexType(const string_t& blob) {
  return WKBTypeCode(
           absl::little_endian::Load32(blob.GetData() + sizeof(uint8_t)))
    .GetVertexType();
}

IRS_FORCE_INLINE std::optional<sgl::vertex_xy> ReadPoint(
  const string_t& blob, const char* type_error) {
  WKBReader reader(blob.GetData(), static_cast<uint32_t>(blob.GetSize()));
  if (reader.ReadHeader().first != GeometryType::POINT) [[unlikely]] {
    ThrowInputError(type_error);
  }
  const auto x = reader.Read<double>();
  const auto y = reader.Read<double>();
  auto is_empty = std::isnan(x) && std::isnan(y);
  while (is_empty && !reader.IsAtEnd()) {
    is_empty = std::isnan(reader.Read<double>());
  }
  if (is_empty) {
    return std::nullopt;
  }
  return sgl::vertex_xy{x, y};
}

template<typename COLUMNS, auto VALUE>
void ExecuteConstant(DataChunk& args, ExpressionState&, Vector& result) {
  GenericExecutor::ExecuteUnary<COLUMNS, PrimitiveType<decltype(VALUE)>>(
    args.data[0], result, args.size(), [](const COLUMNS&) { return VALUE; });
}

template<typename OPERATION>
string_t Transform(GeometryLocalState& lstate, Vector& result,
                   const string_t& blob, OPERATION&& operation) {
  lstate.GetArena().Reset();
  sgl::geometry geom;
  lstate.Deserialize(blob, geom);
  operation(geom);
  return GeometryLocalState::Serialize(result, geom);
}

string_t SerializePoint(Vector& result, const sgl::geometry& source,
                        const void* vertex) {
  sgl::geometry point(sgl::geometry_type::POINT, source.has_z(),
                      source.has_m());
  point.set_vertex_array(vertex, vertex ? 1 : 0);
  return GeometryLocalState::Serialize(result, point);
}

string_t SerializeParts(Vector& result, const sgl::geometry& multi) {
  return GeometryLocalState::Serialize(
    result, multi.get_part_count() == 1 ? *multi.get_first_part() : multi);
}

// ######################################################################################################################
//  Functions
// ######################################################################################################################

//======================================================================================================================
// ST_Affine
//======================================================================================================================

struct ST_Affine {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static string_t Apply(GeometryLocalState& lstate, Vector& result,
                        const string_t& blob,
                        const sgl::affine_matrix& matrix) {
    return Transform(lstate, result, blob, [&](sgl::geometry& geom) {
      sgl::ops::affine_transform(lstate.GetAllocator(), geom, matrix);
    });
  }

  static void Execute3D(DataChunk& args, ExpressionState& state,
                        Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    VariadicExecutor::Execute<string_t, string_t, double, double, double,
                              double, double, double, double, double, double,
                              double, double, double>(
      args, result,
      [&](const string_t& blob, const double a, const double b, const double c,
          const double d, const double e, const double f, const double g,
          const double h, const double i, const double xoff, const double yoff,
          const double zoff) {
        return Apply(lstate, result, blob,
                     {{a, b, c, xoff, d, e, f, yoff, g, h, i, zoff}});
      });
  }

  static void Execute2D(DataChunk& args, ExpressionState& state,
                        Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    VariadicExecutor::Execute<string_t, string_t, double, double, double,
                              double, double, double>(
      args, result,
      [&](const string_t& blob, const double a, const double b, const double d,
          const double e, const double xoff, const double yoff) {
        return Apply(lstate, result, blob,
                     {{a, b, 0, xoff, d, e, 0, yoff, 0, 0, 1, 0}});
      });
  }

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Affine", [](ScalarFunctionBuilder& func) {
        // GEOMETRY (3D)
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.AddParameter("a", LogicalType::DOUBLE);
          variant.AddParameter("b", LogicalType::DOUBLE);
          variant.AddParameter("c", LogicalType::DOUBLE);
          variant.AddParameter("d", LogicalType::DOUBLE);
          variant.AddParameter("e", LogicalType::DOUBLE);
          variant.AddParameter("f", LogicalType::DOUBLE);
          variant.AddParameter("g", LogicalType::DOUBLE);
          variant.AddParameter("h", LogicalType::DOUBLE);
          variant.AddParameter("i", LogicalType::DOUBLE);
          variant.AddParameter("xoff", LogicalType::DOUBLE);
          variant.AddParameter("yoff", LogicalType::DOUBLE);
          variant.AddParameter("zoff", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute3D);
        });

        // GEOMETRY (2D)
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.AddParameter("a", LogicalType::DOUBLE);
          variant.AddParameter("b", LogicalType::DOUBLE);
          variant.AddParameter("d", LogicalType::DOUBLE);
          variant.AddParameter("e", LogicalType::DOUBLE);
          variant.AddParameter("xoff", LogicalType::DOUBLE);
          variant.AddParameter("yoff", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute2D);
        });

        func.SetDescription(R"(
				Applies an affine transformation to a geometry.

				For the 2D variant, the transformation matrix is defined as follows:
				```
				| a b xoff |
				| d e yoff |
				| 0 0 1    |
				```

				For the 3D variant, the transformation matrix is defined as follows:
				```
				| a b c xoff |
				| d e f yoff |
				| g h i zoff |
				| 0 0 0 1    |
				```

				The transformation is applied to all vertices of the geometry.
			)");

        func.SetExample(R"(
				-- Translate a point by (2, 3)
				SELECT ST_Affine(ST_Point(1, 1),
				                 1, 0,   -- a, b
				                 0, 1,   -- d, e
				                 2, 3);  -- xoff, yoff
				----
				POINT (3 4)

				-- Scale a geometry by factor 2 in X and Y
				SELECT ST_Affine(ST_Point(1, 1),
				                 2, 0, 0,   -- a, b, c
				                 0, 2, 0,   -- d, e, f
				                 0, 0, 1,   -- g, h, i
				                 0, 0, 0);  -- xoff, yoff, zoff
				----
				POINT (2 2)
			)");

        func.SetCategory("property");
      });

    // Add helper macros
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_scale",
       {{"geom"}, {"xs"}, {"ys"}, {"zs"}},
       "ST_Affine(geom, xs, 0, 0, 0, ys, 0, 0, 0, zs, 0, 0, 0)"},
      "Scales a geometry in X, Y and Z direction. This is a shorthand macro "
      "for calling ST_Affine.",
      R"(
				-- Scale a point by factor 2 in X and 3 in Y
				SELECT ST_Scale(ST_Point(1, 1), 2, 3);
				----
				POINT (2 3)

				-- Scale a 3D point
				SELECT ST_Scale(
					ST_GeomFromText('POINT Z(1 2 3)'),
					2, 2, 2
				);
				----
				POINT Z (2 4 6)
			)");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_scale",
       {{"geom"}, {"xs"}, {"ys"}},
       "ST_Affine(geom, xs, 0, 0, 0, ys, 0, 0, 0, 1, 0, 0, 0)"},
      "Scales a geometry in X and Y direction. This is a shorthand macro for "
      "calling ST_Affine.");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_translate",
       {{"geom"}, {"dx"}, {"dy"}, {"dz"}},
       "ST_Affine(geom, 1, 0, 0, 0, 1, 0, 0, 0, 1, dx, dy, dz)"},
      "Translates a geometry in X, Y and Z direction. This is a shorthand "
      "macro for calling ST_Affine.",
      R"(
				-- Translate a point by (2, 3)
				SELECT ST_Translate(ST_Point(1, 1), 2, 3);
				----
				POINT (3 4)

				-- Translate a linestring
				SELECT ST_Translate(
					ST_GeomFromText('LINESTRING(0 0, 1 1)'),
					5, -2
				);
				----
				LINESTRING (5 -2, 6 -1)
			)");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_translate",
       {{"geom"}, {"dx"}, {"dy"}},
       "ST_Affine(geom, 1, 0, 0, 0, 1, 0, 0, 0, 1, dx, dy, 0)"},
      "Translates a geometry in X and Y direction. This is a shorthand macro "
      "for calling ST_Affine.");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_transscale",
       {{"geom"}, {"dx"}, {"dy"}, {"xs"}, {"ys"}},
       "ST_Affine(geom, xs, 0, 0, 0, ys, 0, 0, 0, 1, dx * xs, dy * ys, 0)"},
      "Translates and then scales a geometry in X and Y direction. This is a "
      "shorthand "
      "macro for calling ST_Affine.",
      R"(
				-- Translate by (1, 2) then scale by (2, 3)
				SELECT ST_TransScale(ST_Point(1, 1), 1, 2, 2, 3);
				----
				POINT (4 9)
			)");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_rotatex",
       {{"geom"}, {"radians"}},
       "ST_Affine(geom, 1, 0, 0, 0, COS(radians), -SIN(radians), 0, "
       "SIN(radians), COS(radians), 0, 0, 0)"},
      "Rotates a geometry around the X axis. This is a shorthand macro for "
      "calling ST_Affine.",
      R"(
				-- Rotate a 3D point 90 degrees (π/2 radians) around the X-axis
				SELECT ST_RotateX(ST_GeomFromText('POINT Z(0 1 0)'), pi()/2);
				----
				POINT Z (0 0 1)
			)");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_rotatey",
       {{"geom"}, {"radians"}},
       "ST_Affine(geom, COS(radians), 0, SIN(radians), 0, 1, 0, -SIN(radians), "
       "0, COS(radians), 0, 0, 0)"},
      "Rotates a geometry around the Y axis. This is a shorthand macro for "
      "calling ST_Affine.",
      R"(
				-- Rotate a 3D point 90 degrees (π/2 radians) around the Y-axis
				SELECT ST_RotateY(ST_GeomFromText('POINT Z(1 0 0)'), pi()/2);
				----
				POINT Z (0 0 -1)
			)");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_rotatez",
       {{"geom"}, {"radians"}},
       "ST_Affine(geom, COS(radians), -SIN(radians), 0, SIN(radians), "
       "COS(radians), 0, 0, 0, 1, 0, 0, 0)"},
      "Rotates a geometry around the Z axis. This is a shorthand macro for "
      "calling ST_Affine.",
      R"(
				-- Rotate a point 90 degrees (π/2 radians) around the Z-axis
				SELECT ST_RotateZ(ST_Point(1, 0), pi()/2);
				----
				POINT (0 1)
			)");
    FunctionBuilder::RegisterMacro(
      loader,
      {"st_rotate", {{"geom"}, {"radians"}}, "ST_RotateZ(geom, radians)"},
      "Alias of ST_RotateZ");
  }
};

//======================================================================================================================
// ST_Area
//======================================================================================================================

struct ST_Area {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, double>(args.data[0], result, args.size(),
                                             [&](const string_t& blob) {
                                               sgl::geometry geom;
                                               lstate.Deserialize(blob, geom);
                                               return sgl::ops::get_area(geom);
                                             });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  static void PolygonAreaFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, PrimitiveType<double>>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        return sgl::get_polygon_area(polygon);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // BOX_2D
  //------------------------------------------------------------------------------------------------------------------
  static void BoxAreaFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;

    GenericExecutor::ExecuteUnary<BOX_TYPE, PrimitiveType<double>>(
      args.data[0], result, args.size(), [](const BOX_TYPE& box) {
        return (box.c_val - box.a_val) * (box.d_val - box.b_val);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr const char* DESCRIPTION = R"(
    Compute the area of a geometry.

    Returns `0.0` for any geometry that is not a `POLYGON`, `MULTIPOLYGON` or `GEOMETRYCOLLECTION` containing polygon
	geometries.

	The area is in the same units as the spatial reference system of the geometry.

    The `POINT_2D` and `LINESTRING_2D` overloads of this function always return `0.0` but are included for completeness.
	)";

  static constexpr const char* EXAMPLE = R"(
    SELECT ST_Area('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))'::GEOMETRY);
	-- 1.0
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Area", [](ScalarFunctionBuilder& func) {
        // GEOMETRY
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        // POLYGON_2D
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetFunction(PolygonAreaFunction);
        });

        // LINESTRING_2D
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetFunction(ExecuteConstant<LineStringType<2>, 0.0>);
        });

        // POINT_2D
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetFunction(ExecuteConstant<PointType, 0.0>);
        });

        // BOX_2D
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetFunction(BoxAreaFunction);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_AsText
//======================================================================================================================

struct ST_AsText {
  //------------------------------------------------------------------------------------------------------------------
  // POINT_2D / LINESTRING_2D / POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  template<typename COLUMNS>
  static void Execute2D(DataChunk& args, ExpressionState& state,
                        Vector& result) {
    ColumnsToText<COLUMNS>(args.data[0], result, args.size(),
                           GeometryLocalState::ResetAndGet(state));
  }

  //------------------------------------------------------------------------------------------------------------------
  // BOX_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteBox(DataChunk& args, ExpressionState& state,
                         Vector& result) {
    BoxToText(args.data[0], result, args.size());
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr const char* DESCRIPTION = R"(
		Returns the geometry as a WKT string
	)";

  static constexpr const char* EXAMPLE = R"(
		SELECT ST_MakeEnvelope(0, 0, 1, 1);
		----
		POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_AsText", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::VARCHAR);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute2D<PointColumnsType<2>>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalType::VARCHAR);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute2D<LineStringType<2>>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(LogicalType::VARCHAR);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute2D<PolygonType<2>>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::VARCHAR);

          variant.SetFunction(ExecuteBox);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("conversion");
      });
  }
};

//======================================================================================================================
// ST_AsWKB
//======================================================================================================================

struct ST_AsWKB {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    return Geometry::ToBinary(args.data[0], result);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION =
    "Returns the geometry as a WKB (Well-Known-Binary) blob";
  static constexpr auto EXAMPLE = R"(
		SELECT ST_AsWKB('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))'::GEOMETRY)::BLOB;
		----
		\x01\x03\x00\x00\x00\x01\x00\x00\x00\x05...
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(loader, "ST_AsWKB",
                                    [](ScalarFunctionBuilder& func) {
                                      func.SetDescription(DESCRIPTION);
                                      func.SetExample(EXAMPLE);

                                      func.SetCategory("conversion");
                                    });
  }
};

//======================================================================================================================
// ST_AsHEXWKB
//======================================================================================================================

struct ST_AsHEXWKB {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        const auto size = blob.GetSize();
        const auto data = const_data_ptr_cast(blob.GetData());

        auto blob_size = size * 2;  // every byte is rendered as two characters
        auto blob_str = StringVector::EmptyString(result, blob_size);
        absl::BytesToHexStringInternal<true>(data, blob_str.GetDataWriteable(),
                                             size);

        blob_str.Finalize();
        return blob_str;
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr const char* DESCRIPTION = R"(
		Returns the geometry as a HEXWKB string
	)";

  static constexpr const char* EXAMPLE = R"(
		SELECT ST_AsHexWKB('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))'::GEOMETRY);
		----
		01030000000100000005000000000000000000000000000...
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_AsHEXWKB", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::VARCHAR);

          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("conversion");
      });
  }
};

//======================================================================================================================
// ST_AsSVG
//======================================================================================================================

struct ST_AsSVG {
  //------------------------------------------------------------------------------------------------------------------
  // SVG Formatting Functions
  //------------------------------------------------------------------------------------------------------------------
  // TODO: Move this to sgl once we have proper double formatting. And make
  // non-recursive please.

  static void FormatPoint(const sgl::geometry* geom, std::vector<char>& buffer,
                          int32_t max_digits, bool rel) {
    D_ASSERT(geom->get_type() == sgl::geometry_type::POINT);
    if (geom->is_empty()) {
      return;
    }
    const auto vert = geom->get_vertex_xy(0);
    if (rel) {
      constexpr auto x = "x=\"";
      constexpr auto y = "y=\"";
      buffer.insert(buffer.end(), x, x + 3);
      MathUtil::format_coord(vert.x, buffer, max_digits);
      buffer.push_back('"');
      buffer.push_back(' ');
      buffer.insert(buffer.end(), y, y + 3);
      MathUtil::format_coord(-vert.y, buffer, max_digits);
      buffer.push_back('"');
    } else {
      constexpr auto cx = "cx=\"";
      constexpr auto cy = "cy=\"";
      buffer.insert(buffer.end(), cx, cx + 4);
      MathUtil::format_coord(vert.x, buffer, max_digits);
      buffer.push_back('"');
      buffer.push_back(' ');
      buffer.insert(buffer.end(), cy, cy + 4);
      MathUtil::format_coord(-vert.y, buffer, max_digits);
      buffer.push_back('"');
    }
  }

  static void FormatLineString(const sgl::geometry* geom,
                               std::vector<char>& buffer, int32_t max_digits,
                               bool rel, bool close) {
    D_ASSERT(geom->get_type() == sgl::geometry_type::LINESTRING);

    const auto vertex_count = geom->get_vertex_count();
    if (vertex_count == 0) {
      return;
    }

    sgl::vertex_xy last_vert = geom->get_vertex_xy(0);
    buffer.push_back('M');
    buffer.push_back(' ');
    MathUtil::format_coord(last_vert.x, -last_vert.y, buffer, max_digits);

    if (vertex_count == 1) {
      return;
    }

    buffer.push_back(' ');
    buffer.push_back(rel ? 'l' : 'L');

    if (rel) {
      last_vert = Round(last_vert, max_digits);
      for (uint32_t i = 1; i < vertex_count; i++) {
        if (i == vertex_count - 1 && close) {
          buffer.push_back(' ');
          buffer.push_back('z');
        } else {
          const auto vert = Round(geom->get_vertex_xy(i), max_digits);
          const auto delta = vert - last_vert;
          last_vert = vert;
          buffer.push_back(' ');
          MathUtil::format_coord(delta.x, -delta.y, buffer, max_digits);
        }
      }
    } else {
      for (uint32_t i = 1; i < vertex_count; i++) {
        if (i == vertex_count - 1 && close) {
          buffer.push_back(' ');
          buffer.push_back('Z');
        } else {
          const auto vert = geom->get_vertex_xy(i);
          buffer.push_back(' ');
          MathUtil::format_coord(vert.x, -vert.y, buffer, max_digits);
        }
      }
    }
  }

  static sgl::vertex_xy Round(sgl::vertex_xy vertex, int32_t max_digits) {
    static constexpr double SCALES[] = {1e0,  1e1,  1e2,  1e3, 1e4,  1e5,
                                        1e6,  1e7,  1e8,  1e9, 1e10, 1e11,
                                        1e12, 1e13, 1e14, 1e15};
    static constexpr double EXACT_INTEGERS = 9007199254740992;
    const auto scale = SCALES[max_digits];
    const auto scaled = vertex * scale;
    return std::max(std::abs(scaled.x), std::abs(scaled.y)) < EXACT_INTEGERS
             ? sgl::vertex_xy{std::round(scaled.x), std::round(scaled.y)} /
                 scale
             : vertex;
  }

  template<typename FORMAT>
  static void FormatParts(const sgl::geometry& geom, char separator,
                          std::vector<char>& buffer, FORMAT&& format_part) {
    const auto* last = geom.get_last_part();
    if (!last) {
      return;
    }
    const auto begin = buffer.size();
    const auto* part = last;
    do {
      part = part->get_next();
      if (sgl::ops::is_empty(*part)) {
        continue;
      }
      if (buffer.size() != begin) {
        buffer.push_back(separator);
      }
      format_part(part);
    } while (part != last);
  }

  static void FormatRecursive(const sgl::geometry* geom,
                              std::vector<char>& buffer, int32_t max_digits,
                              bool rel) {
    switch (geom->get_type()) {
      case sgl::geometry_type::POINT:
        FormatPoint(geom, buffer, max_digits, rel);
        break;
      case sgl::geometry_type::LINESTRING:
        FormatLineString(geom, buffer, max_digits, rel, false);
        break;
      case sgl::geometry_type::POLYGON:
        FormatParts(*geom, ' ', buffer, [&](const sgl::geometry* ring) {
          FormatLineString(ring, buffer, max_digits, rel, true);
        });
        break;
      case sgl::geometry_type::MULTI_POINT:
      case sgl::geometry_type::MULTI_LINESTRING:
      case sgl::geometry_type::MULTI_POLYGON:
      case sgl::geometry_type::GEOMETRY_COLLECTION: {
        const auto separator =
          geom->get_type() == sgl::geometry_type::MULTI_POINT           ? ','
          : geom->get_type() == sgl::geometry_type::GEOMETRY_COLLECTION ? ';'
                                                                        : ' ';
        FormatParts(*geom, separator, buffer, [&](const sgl::geometry* part) {
          FormatRecursive(part, buffer, max_digits, rel);
        });
      } break;
      default:
        D_ASSERT(false);
        break;
    }
  }

  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------

  template<typename REL>
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    std::vector<char> buffer;

    const auto columns = args.ColumnCount();
    const Vector absolute(Value::CreateValue<REL>(0), count_t(args.size()));
    const Vector all_digits(Value::INTEGER(15), count_t(args.size()));
    TernaryExecutor::Execute<string_t, REL, int32_t, string_t>(
      args.data[0], columns > 1 ? args.data[1] : absolute,
      columns > 2 ? args.data[2] : all_digits, result,
      [&](const string_t& blob, const REL rel, const int32_t max_digits) {
        // Clear buffer
        buffer.clear();

        // Deserialize geometry
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (max_digits < 0 || max_digits > 15) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_AsSVG: Precision must be between 0 and 15"));
        }

        FormatRecursive(&geom, buffer, max_digits, rel != 0);

        return StringVector::AddString(result, buffer.data(), buffer.size());
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
	    Convert the geometry into a SVG fragment or path

		The SVG fragment is returned as a string. The fragment is a path element that can be used in an SVG document.
		The second argument, false by default, specifies whether the path should be relative or absolute.
		The third argument, 15 by default, specifies the maximum number of digits to use for the coordinates.

		Points are formatted as cx/cy using absolute coordinates or x/y using relative coordinates.
	)";

  static constexpr auto EXAMPLE = R"(
		SELECT ST_AsSVG('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))'::GEOMETRY, false, 15);
		----
		M 0 0 L 0 -1 1 -1 1 0 Z
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_AsSVG", [](ScalarFunctionBuilder& func) {
        AddVariant<bool>(func, 1);
        AddVariant<bool>(func, 2, LogicalType::BOOLEAN);
        AddVariant<bool>(func, 3, LogicalType::BOOLEAN);
        AddVariant<int32_t>(func, 2, LogicalType::INTEGER);
        AddVariant<int32_t>(func, 3, LogicalType::INTEGER);

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("conversion");
      });
  }

 private:
  template<typename REL>
  static void AddVariant(ScalarFunctionBuilder& func, size_t parameters,
                         const LogicalType& relative = LogicalType::BOOLEAN) {
    func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
      variant.AddParameter("geom", LogicalType::GEOMETRY());
      if (parameters > 1) {
        variant.AddParameter("relative", relative);
      }
      if (parameters > 2) {
        variant.AddParameter("precision", LogicalType::INTEGER);
      }
      variant.SetReturnType(LogicalType::VARCHAR);

      variant.SetInit(GeometryLocalState::Init);
      variant.SetFunction(Execute<REL>);
      variant.CanThrowErrors();
    });
  }
};

//======================================================================================================================
// ST_Centroid
//======================================================================================================================

struct ST_Centroid {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        // Couldnt get the centroid, return an empty point.
        // NOTE: This is the PostGIS behavior, the docs are wrong.
        sgl::vertex_xy centroid = {};
        sgl::geometry point(sgl::geometry_type::POINT, false, false);
        point.set_vertex_array(&centroid,
                               sgl::ops::get_centroid(geom, centroid) ? 1 : 0);
        return GeometryLocalState::Serialize(result, point);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POINT_2D
  //------------------------------------------------------------------------------------------------------------------
  // Provided for completeness sake
  static void ExecutePoint(DataChunk& args, ExpressionState& state,
                           Vector& result) {
    result.Reference(args.data[0]);
  }

  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLineString(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    GenericExecutor::ExecuteUnary<LineStringType<2>, PointType>(
      args.data[0], result, args.size(), [](const LineStringType<2>& line) {
        sgl::line_centroid<sgl::vertex_xy> centroid;
        centroid.add_line(line);
        return centroid.is_empty() && line.size() != 0 ? line[0]
                                                       : centroid.get();
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, PointType>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        sgl::polygon_centroid<sgl::vertex_xy> centroid;
        centroid.add_polygon(polygon);
        if (!centroid.is_empty()) {
          return centroid.get();
        }
        sgl::line_centroid<sgl::vertex_xy> rings;
        sgl::point_centroid<sgl::vertex_xy> points;
        polygon.visit_rings([&](const auto& ring, bool) {
          rings.add_line(ring);
          points.add_point(ring);
        });
        return rings.is_empty() ? points.get() : rings.get();
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // BOX_2D/F
  //------------------------------------------------------------------------------------------------------------------
  template<typename T>
  static void ExecuteBox(DataChunk& args, ExpressionState& state,
                         Vector& result) {
    using BOX_TYPE = StructTypeQuaternary<T, T, T, T>;

    GenericExecutor::ExecuteUnary<BOX_TYPE, PointType>(
      args.data[0], result, args.size(), [](const BOX_TYPE& box) {
        return sgl::vertex_xy{(box.a_val + box.c_val) * 0.5,
                              (box.b_val + box.d_val) * 0.5};
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  // TODO: add example & desc
  static constexpr auto DESCRIPTION = "Returns the centroid of a geometry";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Centroid", [&](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.SetReturnType(GeoTypes::POINT_2D());
          variant.SetFunction(ExecutePoint);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(GeoTypes::POINT_2D());
          variant.SetFunction(ExecuteLineString);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(GeoTypes::POINT_2D());
          variant.SetFunction(ExecutePolygon);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2D());
          variant.SetReturnType(GeoTypes::POINT_2D());
          variant.SetFunction(ExecuteBox<double>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2DF());
          variant.SetReturnType(GeoTypes::POINT_2D());
          variant.SetFunction(ExecuteBox<float>);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Collect
//======================================================================================================================

struct ST_Collect {
  //------------------------------------------------------------------------------------------------------------------
  // Execution
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    auto& child_vec = ListVector::GetChild(args.data[0]);

    UnifiedVectorFormat input_vdata;
    child_vec.ToUnifiedFormat(input_vdata);

    UnaryExecutor::Execute<list_entry_t, string_t>(
      args.data[0], result, args.size(),
      [&](const list_entry_t& entry) -> std::optional<string_t> {
        const auto offset = entry.offset;
        const auto length = entry.length;

        if (length == 0) {
          return std::optional<string_t>();
        }

        // First figure out if we have Z or M
        bool has_z = false;
        bool has_m = false;
        idx_t valid_count = 0;

        // First pass, check if we have Z or M
        for (idx_t out_idx = offset; out_idx < offset + length; out_idx++) {
          const auto row_idx = input_vdata.sel->get_index(out_idx);
          if (!input_vdata.validity.RowIsValid(row_idx)) {
            continue;
          }
          valid_count++;

          auto& blob =
            UnifiedVectorFormat::GetData<string_t>(input_vdata)[row_idx];

          // TODO: Peek dont deserialize
          sgl::geometry geom;
          lstate.Deserialize(blob, geom);
          has_z = has_z || geom.has_z();
          has_m = has_m || geom.has_m();
        }

        if (valid_count == 0) {
          return std::optional<string_t>();
        }

        bool all_points = true;
        bool all_lines = true;
        bool all_polygons = true;

        sgl::geometry collection(sgl::geometry_type::INVALID, has_z, has_m);

        for (idx_t out_idx = offset; out_idx < offset + length; out_idx++) {
          const auto row_idx = input_vdata.sel->get_index(out_idx);
          if (!input_vdata.validity.RowIsValid(row_idx)) {
            continue;
          }

          auto& blob =
            UnifiedVectorFormat::GetData<string_t>(input_vdata)[row_idx];

          // Deserialize and allocate on heap
          const auto geom = lstate.DeserializeToHeap(blob);

          all_points =
            all_points && geom->get_type() == sgl::geometry_type::POINT;
          all_lines =
            all_lines && geom->get_type() == sgl::geometry_type::LINESTRING;
          all_polygons =
            all_polygons && geom->get_type() == sgl::geometry_type::POLYGON;

          // Force Z and M so that the dimensions match
          sgl::ops::force_zm(lstate.GetAllocator(), *geom, has_z, has_m, 0, 0);

          // Append to collection
          collection.append_part(geom);
        }

        // Figure out the type of the collection
        if (all_points) {
          collection.set_type(sgl::geometry_type::MULTI_POINT);
        } else if (all_lines) {
          collection.set_type(sgl::geometry_type::MULTI_LINESTRING);
        } else if (all_polygons) {
          collection.set_type(sgl::geometry_type::MULTI_POLYGON);
        } else {
          collection.set_type(sgl::geometry_type::GEOMETRY_COLLECTION);
        }

        return std::optional<string_t>(lstate.Serialize(result, collection));
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
	Collects a list of geometries into a collection geometry.
	- If all geometries are `POINT`'s, a `MULTIPOINT` is returned.
	- If all geometries are `LINESTRING`'s, a `MULTILINESTRING` is returned.
	- If all geometries are `POLYGON`'s, a `MULTIPOLYGON` is returned.
	- Otherwise if the input collection contains a mix of geometry types, a `GEOMETRYCOLLECTION` is returned.

	`NULL` geometries are ignored. An empty list, or a list of only `NULL`s, returns `NULL`.
	Empty geometries are kept.
	)";

  static constexpr auto EXAMPLE = R"(
	-- With all POINT's, a MULTIPOINT is returned
	SELECT ST_Collect([ST_Point(1, 2), ST_Point(3, 4)]);
	----
	MULTIPOINT (1 2, 3 4)

	-- With mixed geometry types, a GEOMETRYCOLLECTION is returned
	SELECT ST_Collect([ST_Point(1, 2), ST_GeomFromText('LINESTRING(3 4, 5 6)')]);
	----
	GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (3 4, 5 6))

	-- NULL is ignored, an empty geometry is not
	SELECT ST_Collect([ST_Point(1, 2), NULL, ST_GeomFromText('POINT EMPTY')]);
	----
	MULTIPOINT (1 2, EMPTY)

	-- Tip: You can use the `ST_Collect` function together with the `list()` aggregate function to collect multiple rows of geometries into a single geometry collection:

	CREATE TABLE points (geom GEOMETRY);

	INSERT INTO points VALUES (ST_Point(1, 2)), (ST_Point(3, 4));

	SELECT ST_Collect(list(geom)) FROM points;
	----
	MULTIPOINT (1 2, 3 4)
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Collect", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geoms",
                               LogicalType::LIST(LogicalType::GEOMETRY()));
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_CollectionExtract
//======================================================================================================================

struct ST_CollectionExtract {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (TYPED)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteTyped(DataChunk& args, ExpressionState& state,
                           Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    StringVector::AddHeapReference(result, args.data[0]);

    BinaryExecutor::Execute<string_t, int32_t, string_t>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& blob, int32_t requested_type) {
        if (requested_type < 1 || requested_type > 3) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("Invalid requested type parameter for collection extract, "
                    "must be 1 (POINT), 2 (LINESTRING) or 3 (POLYGON)"));
        }
        const auto single_type =
          static_cast<sgl::geometry_type>(requested_type);
        const auto multi_type = sgl::get_multi_type(single_type);

        sgl::geometry geom;
        lstate.Deserialize(blob, geom);
        if (geom.get_type() == single_type ||
            (geom.get_type() == multi_type &&
             !sgl::ops::has_empty_part(geom))) {
          return blob;
        }

        sgl::geometry output(geom.is_multi_geom() ? multi_type : single_type,
                             geom.has_z(), geom.has_m());
        if (geom.get_type() == multi_type ||
            geom.get_type() == sgl::geometry_type::GEOMETRY_COLLECTION) {
          sgl::ops::extract_parts(geom, single_type, output);
        }
        return lstate.Serialize(result, output);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (AUTO)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteAuto(DataChunk& args, ExpressionState& state,
                          Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    StringVector::AddHeapReference(result, args.data[0]);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& input) {
        // TODO: Peek without deserialize
        sgl::geometry geom;
        lstate.Deserialize(input, geom);

        if (geom.get_type() != sgl::geometry_type::GEOMETRY_COLLECTION) {
          return input;
        }
        if (geom.is_empty()) {
          return input;
        }

        // Find the highest dimension of the geometries in the collection
        const auto dim = sgl::ops::get_max_surface_dimension(geom, false);
        sgl::geometry output(sgl::geometry_type::GEOMETRY_COLLECTION,
                             geom.has_z(), geom.has_m());
        if (dim != -1) {
          sgl::ops::extract_parts(
            geom, static_cast<sgl::geometry_type>(dim + 1), output);
        }
        return lstate.Serialize(result, output);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Extracts geometries from a GeometryCollection into a typed multi geometry.

		If the input geometry is a GeometryCollection, the function will return a multi geometry, determined by the `type` parameter.
		- if `type` = 1, returns a MultiPoint containing all the Points in the collection
		- if `type` = 2, returns a MultiLineString containing all the LineStrings in the collection
		- if `type` = 3, returns a MultiPolygon containing all the Polygons in the collection

		If no `type` parameters is provided, the function will return a multi geometry matching the highest "surface dimension"
		of the contained geometries. E.g. if the collection contains only Points, a MultiPoint will be returned. But if the
		collection contains both Points and LineStrings, a MultiLineString will be returned. Similarly, if the collection
		contains Polygons, a MultiPolygon will be returned. Contained geometries of a lower surface dimension will be ignored.

		Empty geometries count for the dimension, but they are not part of the result.

		If the input geometry contains nested GeometryCollections, their geometries will be extracted recursively and included
		into the final multi geometry as well.

		If the input geometry is not a GeometryCollection, the function will return the input geometry as is.
	)";

  static constexpr auto EXAMPLE = R"(
		SELECT ST_CollectionExtract('MULTIPOINT(1 2, 3 4)'::GEOMETRY, 1);
		-- MULTIPOINT (1 2, 3 4)
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_CollectionExtract", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.AddParameter("type", LogicalType::INTEGER);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteTyped);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteAuto);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_Contains
//======================================================================================================================

struct ST_Contains {
  //------------------------------------------------------------------------------------------------------------------
  // POLYGON_2D -> POINT_2D
  //------------------------------------------------------------------------------------------------------------------
  static bool Contains(const PolygonType<2>& polygon, const PointType& point) {
    for (size_t ring = 0; ring < polygon.size(); ring++) {
      const auto expected = ring == 0 ? sgl::point_in_polygon_result::INTERIOR
                                      : sgl::point_in_polygon_result::EXTERIOR;
      if (sgl::locate_in_ring(point, polygon[ring]) != expected) {
        return false;
      }
    }
    return polygon.size() != 0;
  }

  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    GenericExecutor::ExecuteBinary<PolygonType<2>, PointType,
                                   PrimitiveType<bool>>(
      args.data[0], args.data[1], result, args.size(),
      [](const PolygonType<2>& polygon, const PointType& point) {
        return Contains(polygon, point);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------

  // TODO: Add example
  static constexpr auto DESCRIPTION = "";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Contains", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom1", GeoTypes::POLYGON_2D());
          variant.AddParameter("geom2", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("relation");
      });
  }
};

//======================================================================================================================
// ST_Dimension
//======================================================================================================================

struct ST_Dimension {
  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, int32_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        // The standard says that empty geometrycollections should return 0
        return std::max(0, sgl::ops::get_max_surface_dimension(geom, false));
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the "topological dimension" of a geometry.

		- For POINT and MULTIPOINT geometries, returns `0`
		- For LINESTRING and MULTILINESTRING, returns `1`
		- For POLYGON and MULTIPOLYGON, returns `2`
		- For GEOMETRYCOLLECTION, returns the maximum dimension of the contained geometries, or 0 if the collection is empty
	)";

  static constexpr auto EXAMPLE = R"(
	SELECT ST_Dimension('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))'::GEOMETRY);
	----
	2
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Dimension", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::INTEGER);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Distance
//======================================================================================================================

struct ST_Azimuth {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    BinaryExecutor::Execute<string_t, string_t, double>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& left,
          const string_t& right) -> std::optional<double> {
        sgl::geometry left_geom;
        sgl::geometry right_geom;

        lstate.Deserialize(left, left_geom);
        lstate.Deserialize(right, right_geom);

        if (left_geom.get_type() != sgl::geometry_type::POINT ||
            right_geom.get_type() != sgl::geometry_type::POINT) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("ST_Azimuth only accepts POINT geometries"));
        }

        if (left_geom.is_empty() || right_geom.is_empty()) {
          return std::nullopt;
        }

        const auto left_xy = left_geom.get_vertex_xy(0);
        const auto right_xy = right_geom.get_vertex_xy(0);

        return CalcAngle(left_xy, right_xy);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POINT_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePoint(DataChunk& args, ExpressionState& state,
                           Vector& result) {
    GenericExecutor::ExecuteBinary<PointType, PointType, PrimitiveType<double>>(
      args.data[0], args.data[1], result, args.size(),
      [](const PointType& origin, const PointType& target) {
        return CalcAngle(origin, target);
      });
  }

  static std::optional<double> CalcAngle(const sgl::vertex_xy& origin,
                                         const sgl::vertex_xy& target) {
    // If the points are the same, return NULL
    if (origin.x == target.x && origin.y == target.y) {
      return std::nullopt;
    }

    // atan2 returns angle from positive X axis, counter-clockwise while
    // we want angle from positive Y axis, clockwise.
    double azimuth = std::numbers::pi / 2.0 -
                     std::atan2(target.y - origin.y, target.x - origin.x);

    // ensure angle is positive
    if (azimuth < 0) {
      azimuth += 2.0 * std::numbers::pi;
    }

    return azimuth;
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the azimuth (a clockwise angle measured from north) of two points in radian.
	)";

  static constexpr auto EXAMPLE = R"(
		SELECT degrees(ST_Azimuth(ST_Point(0, 0), ST_Point(0, 1)));
		----
		90.0
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Azimuth", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("origin", LogicalType::GEOMETRY());
          variant.AddParameter("target", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("origin", GeoTypes::POINT_2D());
          variant.AddParameter("target", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetFunction(ExecutePoint);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

std::optional<double> GetDistance(const sgl::prepared_geometry& lhs,
                                  const sgl::prepared_geometry& rhs,
                                  GeometryLocalState& lstate) {
  double distance;
  if (!sgl::ops::get_euclidean_distance(lhs, rhs, lstate.GetIndexPairs(),
                                        distance)) {
    return std::nullopt;
  }
  return distance;
}

constexpr uint32_t kMinIndexedVertices = 40;

bool IndexLines(sgl::prepared_geometry& geom, uint32_t min_vertices,
                GeometryLocalState& lstate) {
  bool has_index = false;
  sgl::visit_parts<sgl::geometry>(geom, [&](sgl::geometry& part) {
    if (part.get_type() == sgl::geometry_type::LINESTRING &&
        part.get_vertex_count() >= min_vertices) {
      if (!part.is_prepared()) {
        static_cast<sgl::prepared_geometry&>(part).build(lstate.GetAllocator());
      }
      has_index = true;
    }
    return part.is_multi_part();
  });
  return has_index;
}

template<typename T, typename CALLBACK>
void ExecuteDistance(const Vector& lhs, const Vector& rhs, Vector& result,
                     idx_t count, GeometryLocalState& lstate,
                     CALLBACK&& callback) {
  const auto is_constant = [](const Vector& input) {
    return input.GetVectorType() == VectorType::CONSTANT_VECTOR &&
           !ConstantVector::IsNull(input);
  };
  const auto is_lhs_constant = is_constant(lhs);
  if (is_lhs_constant == is_constant(rhs)) {
    BinaryExecutor::Execute<string_t, string_t, T>(
      lhs, rhs, result, count,
      [&](const string_t& lhs_blob, const string_t& rhs_blob) {
        sgl::prepared_geometry lhs_geom;
        sgl::prepared_geometry rhs_geom;
        lstate.Deserialize(lhs_blob, lhs_geom);
        lstate.Deserialize(rhs_blob, rhs_geom);
        return callback(GetDistance(lhs_geom, rhs_geom, lstate));
      });
    return;
  }

  sgl::prepared_geometry constant;
  lstate.Deserialize(
    *ConstantVector::GetData<string_t>(is_lhs_constant ? lhs : rhs), constant);
  const auto has_index = IndexLines(constant, kMinIndexedVertices, lstate);
  UnaryExecutor::Execute<string_t, T>(
    is_lhs_constant ? rhs : lhs, result, count, [&](const string_t& blob) {
      sgl::prepared_geometry geom;
      lstate.Deserialize(blob, geom);
      if (has_index) {
        IndexLines(geom, 2, lstate);
      }
      return callback(GetDistance(constant, geom, lstate));
    });
}

//======================================================================================================================
// ST_Distance
//======================================================================================================================

struct ST_Distance {
  //------------------------------------------------------------------------------
  // POINT_2D/POINT_2D
  //------------------------------------------------------------------------------
  static void ExecutePointPoint(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    VertexReader<2> left;
    VertexReader<2> right;
    left.PrepareVector(args.data[0]);
    right.PrepareVector(args.data[1]);

    const auto count = args.size();
    const auto left_points = left.Get({0, count});
    const auto right_points = right.Get({0, count});
    auto* distances = FlatVector::GetDataMutable<double>(result);
    for (idx_t i = 0; i < count; i++) {
      distances[i] = sgl::vertex_distance(left_points[i], right_points[i]);
    }

    auto& validity = FlatVector::ValidityMutable(result);
    left.CombineValidity(validity, count);
    right.CombineValidity(validity, count);
  }

  //------------------------------------------------------------------------------
  // POINT_2D/LINESTRING_2D
  //------------------------------------------------------------------------------
  static std::optional<double> PointLineStringDistance(
    const PointType& point, const LineStringType<2>& line) {
    return line.size() == 0
             ? std::nullopt
             : std::optional(sgl::get_line_distance(point, line));
  }

  static void ExecutePointLineString(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
    GenericExecutor::ExecuteBinary<PointType, LineStringType<2>,
                                   PrimitiveType<double>>(
      args.data[0], args.data[1], result, args.size(),
      [](const PointType& point, const LineStringType<2>& line) {
        return PointLineStringDistance(point, line);
      });
  }

  static void ExecuteLineStringPoint(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
    GenericExecutor::ExecuteBinary<LineStringType<2>, PointType,
                                   PrimitiveType<double>>(
      args.data[0], args.data[1], result, args.size(),
      [](const LineStringType<2>& line, const PointType& point) {
        return PointLineStringDistance(point, line);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    ExecuteDistance<double>(args.data[0], args.data[1], result, args.size(),
                            GeometryLocalState::ResetAndGet(state),
                            std::identity());
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  // TODO: add example/description
  static constexpr auto DESCRIPTION =
    "Returns the planar distance between two geometries";
  static constexpr auto EXAMPLE = R"(
		SELECT ST_Distance('POINT (0 0)'::GEOMETRY, 'POINT (3 4)'::GEOMETRY);
		----
		5.0

		-- Z coordinates are ignored
		SELECT ST_Distance('POINT Z (0 0 0)'::GEOMETRY, 'POINT Z (3 4 5)'::GEOMETRY);
		----
		5.0
	)";

  static constexpr auto OPERATOR_DESCRIPTION =
    "Returns the planar distance between two geometries, as ST_Distance";
  static constexpr auto OPERATOR_EXAMPLE = R"(
		SELECT 'POINT (0 0)'::GEOMETRY <-> 'POINT (3 4)'::GEOMETRY;
		----
		5.0
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "<->", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom1", LogicalType::GEOMETRY());
          variant.AddParameter("geom2", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.SetDescription(OPERATOR_DESCRIPTION);
        func.SetExample(OPERATOR_EXAMPLE);
      });

    FunctionBuilder::RegisterScalar(
      loader, "ST_Distance", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point1", GeoTypes::POINT_2D());
          variant.AddParameter("point2", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetFunction(ExecutePointPoint);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetFunction(ExecutePointLineString);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetFunction(ExecuteLineStringPoint);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom1", LogicalType::GEOMETRY());
          variant.AddParameter("geom2", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_DistanceWithin
//======================================================================================================================

struct ST_DistanceWithin {
  //------------------------------------------------------------------------------------------------------------------
  // Bind
  //------------------------------------------------------------------------------------------------------------------
  class BindData final : public GeometryPredicateBindData {
   public:
    double distance = 0.0;
    bool is_constant = false;

    explicit BindData(double distance, bool is_constant)
      : distance(distance), is_constant(is_constant) {}

    std::unique_ptr<FunctionData> Copy() const override {
      auto copy = std::make_unique<BindData>(distance, is_constant);
      copy->has_const = has_const;
      copy->column_idx = column_idx;
      copy->const_extent = const_extent;
      return std::move(copy);
    }

    bool Equals(const FunctionData& other) const override {
      auto& other_data = downCast<BindData>(other);
      return is_constant == other_data.is_constant &&
             distance == other_data.distance &&
             GeometryPredicateBindData::Equals(other);
    }

    static void Serialize(Serializer& serializer,
                          const optional_ptr<FunctionData> bind_data_p,
                          const BoundScalarFunction& function) {
      const auto& bind_data = downCast<BindData>(*bind_data_p);
      serializer.WritePropertyWithDefault<bool>(100, "is_constant",
                                                bind_data.is_constant);
      serializer.WritePropertyWithDefault(101, "distance", bind_data.distance);
    }

    static std::unique_ptr<FunctionData> Deserialize(
      Deserializer& deserializer, BoundScalarFunction& function) {
      auto is_constant =
        deserializer.ReadPropertyWithDefault<bool>(100, "is_constant");
      auto distance =
        deserializer.ReadPropertyWithDefault<double>(101, "distance");
      return std::make_unique<BindData>(distance, is_constant);
    }
  };

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    auto& arguments = input.GetArguments();
    auto& context = input.GetClientContext();

    Value dist_expr;
    if (arguments.back()->IsFoldable() &&
        ExpressionExecutor::TryEvaluateFoldable(context, *arguments.back(),
                                                dist_expr)) {
      const auto dist_value = dist_expr.GetValue<double>();

      // the distance argument stays part of the expression tree - Execute reads
      // the folded value instead
      auto bind = std::make_unique<BindData>(dist_value, true);
      TryCaptureGeometryPredicateConstant(input, true, *bind);
      return std::move(bind);
    }

    return std::make_unique<BindData>(0.0, false);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Statistics pruning
  //------------------------------------------------------------------------------------------------------------------
  // ST_DWithin(col, const, d) can only be satisfied if the column zonemap
  // intersects the constant's bounding box grown by the (constant) target
  // distance. We can only prune when the distance was constant-folded.
  static FilterPropagateResult Prune(
    const FunctionStatisticsPruneInput& input) {
    if (!input.bind_data) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    const auto& bind_data = downCast<BindData>(*input.bind_data);
    if (!bind_data.is_constant) {
      // The distance is not known at plan time, so we cannot grow the
      // constant's bounding box.
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }

    GeometryPredicateOperands operands;
    if (!TryGetGeometryPredicateOperands(input, operands)) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    if (operands.const_extent.IsEmptyXY() || bind_data.distance < 0) {
      // Nothing is within any distance of an empty geometry, and no distance is
      // within a negative one.
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }

    // Grow the constant's bounding box by the target distance. Non-finite
    // (unknown or NaN) bounds are unaffected and degrade to no pruning in the
    // intersection check.
    auto& const_extent = operands.const_extent;
    const_extent.x_min -= bind_data.distance;
    const_extent.x_max += bind_data.distance;
    const_extent.y_min -= bind_data.distance;
    const_extent.y_max += bind_data.distance;
    return ExecuteGeometryPredicatePrune(
      GeometryZonemapCheck::COLUMN_INTERSECTS, const_extent,
      *operands.column_stats);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    const auto& bind_data = downCast<BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());

    const auto is_within = [](const std::optional<double>& distance,
                              double limit) {
      return distance && *distance <= limit;  // TODO: Null
    };

    // a constant distance is folded into the bind data by the bind - the
    // argument is still there, but the folded value is used instead. Plans
    // written before the argument was kept have no third argument at all
    if (bind_data.is_constant) {
      ExecuteDistance<bool>(args.data[0], args.data[1], result, args.size(),
                            lstate, [&](const std::optional<double>& distance) {
                              return is_within(distance, bind_data.distance);
                            });
      return;
    }

    TernaryExecutor::Execute<string_t, string_t, double, bool>(
      args.data[0], args.data[1], args.data[2], result,
      [&](const string_t& lhs_blob, const string_t& rhs_blob, double limit) {
        sgl::prepared_geometry lhs_geom;
        sgl::prepared_geometry rhs_geom;
        lstate.Deserialize(lhs_blob, lhs_geom);
        lstate.Deserialize(rhs_blob, rhs_geom);
        return is_within(GetDistance(lhs_geom, rhs_geom, lstate), limit);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_DWithin", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom1", LogicalType::GEOMETRY());
          variant.AddParameter("geom2", LogicalType::GEOMETRY());
          variant.AddParameter("distance", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
          variant.SetBind(GeoTypes::PropagateCRS<Bind>);
          variant.SetSerialize(BindData::Serialize);
          variant.SetDeserialize(BindData::Deserialize);
          variant.SetFilterPrune(Prune);
        });

        func.SetDescription(R"(
				Returns if two geometries are within a target distance of each-other
			)");

        func.SetCategory("relation");
      });
  }
};

//======================================================================================================================
// ST_Dump
//======================================================================================================================

struct ST_Dump {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    auto count = args.size();

    auto& geom_vec = args.data[0];
    UnifiedVectorFormat geom_format;
    geom_vec.ToUnifiedFormat(geom_format);

    idx_t total_geom_count = 0;
    idx_t total_path_count = 0;

    std::vector<std::tuple<const sgl::geometry*, std::vector<int32_t>>> items;
    std::vector<int32_t> path;

    for (idx_t out_row_idx = 0; out_row_idx < count; out_row_idx++) {
      auto in_row_idx = geom_format.sel->get_index(out_row_idx);

      if (!geom_format.validity.RowIsValid(in_row_idx)) {
        FlatVector::SetNull(result, out_row_idx, true);
        continue;
      }

      auto& blob =
        UnifiedVectorFormat::GetData<string_t>(geom_format)[in_row_idx];

      sgl::geometry geom;
      lstate.Deserialize(blob, geom);

      path.clear();
      items.clear();

      if (!sgl::ops::is_empty(geom)) {
        sgl::visit_parts(
          geom,
          [&](const sgl::geometry& part) {
            if (part.is_multi_geom()) {
              path.push_back(1);
              return true;
            }
            items.emplace_back(&part, path);
            return false;
          },
          [&](const sgl::geometry& part) {
            if (part.is_multi_geom()) {
              path.pop_back();
            }
            if (!path.empty()) {
              path.back()++;
            }
          });
      }

      // Push to the result vector
      auto result_entries = FlatVector::GetDataMutable<list_entry_t>(result);

      auto geom_offset = total_geom_count;
      auto geom_length = items.size();

      result_entries[out_row_idx].length = geom_length;
      result_entries[out_row_idx].offset = geom_offset;

      total_geom_count += geom_length;

      ListVector::Reserve(result, total_geom_count);
      ListVector::SetListSize(result, total_geom_count);

      auto& result_list = ListVector::GetChildMutable(result);
      auto& result_list_children = StructVector::GetEntries(result_list);
      auto& result_geom_vec = result_list_children[0];
      auto& result_path_vec = result_list_children[1];

      // The child geometries must share the same properties as the parent
      // geometry
      auto geom_data = FlatVector::GetDataMutable<string_t>(result_geom_vec);
      for (idx_t i = 0; i < geom_length; i++) {
        // Write the geometry
        auto item_blob = std::get<0>(items[i]);
        geom_data[geom_offset + i] =
          lstate.Serialize(result_geom_vec, *item_blob);

        // Now write the paths
        auto& path = std::get<1>(items[i]);
        auto path_offset = total_path_count;
        auto path_length = path.size();

        total_path_count += path_length;

        ListVector::Reserve(result_path_vec, total_path_count);
        ListVector::SetListSize(result_path_vec, total_path_count);

        auto path_entries =
          FlatVector::GetDataMutable<list_entry_t>(result_path_vec);

        path_entries[geom_offset + i].offset = path_offset;
        path_entries[geom_offset + i].length = path_length;

        auto& path_data_vec = ListVector::GetChildMutable(result_path_vec);
        auto path_data = FlatVector::GetDataMutable<int32_t>(path_data_vec);

        for (idx_t j = 0; j < path_length; j++) {
          path_data[path_offset + j] = path[j];
        }
      }
    }

    if (count == 1) {
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
	Dumps a geometry into a list of sub-geometries and their "path" in the original geometry.

	You can use the `unnest(res, recursive := true)` function to explode the resulting list of structs into multiple rows.
	)";

  static constexpr auto EXAMPLE = R"(
	SELECT ST_Dump('MULTIPOINT(1 2, 3 4)'::GEOMETRY);
	----
	[{'geom': 'POINT(1 2)', 'path': [0]}, {'geom': 'POINT(3 4)', 'path': [1]}]

	SELECT unnest(ST_Dump('MULTIPOINT(1 2, 3 4)'::GEOMETRY), recursive := true);
	-- ┌─────────────┬─────────┐
	-- │    geom     │  path   │
	-- │  geometry   │ int32[] │
	-- ├─────────────┼─────────┤
	-- │ POINT (1 2) │ [1]     │
	-- │ POINT (3 4) │ [2]     │
	-- └─────────────┴─────────┘
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Dump", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());

          variant.SetReturnType(LogicalType::LIST(LogicalType::STRUCT(
            {{"geom", LogicalType::GEOMETRY()},
             {"path", LogicalType::LIST(LogicalType::INTEGER)}})));

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_Expand
//======================================================================================================================

struct ST_Expand {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState&, Vector& result) {
    StringVector::AddHeapReference(result, args.data[0]);
    BinaryExecutor::Execute<string_t, double, string_t>(
      args.data[0], args.data[1], result,
      [&](const string_t& blob, double distance) {
        auto extent = GeometryExtent::Empty();
        Geometry::GetExtent(blob, extent, NanOrdinate::MISSING);
        if (extent.IsEmptyXY()) {
          return blob;
        }
        const auto vertex_type = GetVertexType(blob);
        if (vertex_type == VertexType::XY) {
          return GeometryLocalState::Serialize(
            result,
            sgl::box_polygon(extent.x_min - distance, extent.y_min - distance,
                             extent.x_max + distance, extent.y_max + distance));
        }
        const auto has_z = HasZ(vertex_type);
        const auto has_m = HasM(vertex_type);
        const auto axes = 2 + has_z + has_m;
        std::array low{extent.x_min - distance, extent.y_min - distance,
                       extent.z_min - distance, extent.m_min - distance};
        std::array high{extent.x_max + distance, extent.y_max + distance,
                        extent.z_max + distance, extent.m_max + distance};
        if (!has_z) {
          low[2] = low[3];
          high[2] = high[3];
        }
        std::array<double, 4 * 4 + 4> corners;
        auto* corner = corners.data();
        for (const auto [side, top] :
             {std::pair{&low, &low}, std::pair{&low, &high},
              std::pair{&high, &high}, std::pair{&high, &low},
              std::pair{&low, &low}}) {
          memcpy(corner, side->data(), sizeof(*side));
          corner[1] = (*top)[1];
          corner += axes;
        }
        sgl::geometry ring(sgl::geometry_type::LINESTRING, has_z, has_m);
        ring.set_vertex_array(corners.data(), 5);
        sgl::geometry box(sgl::geometry_type::POLYGON, has_z, has_m);
        box.append_part(&ring);
        return GeometryLocalState::Serialize(result, box);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
	    Expand the input geometry by the specified distance, returning a polygon.

	    `geom` is the input geometry.

	    `distance` is the target distance for the expansion, using the same units as the input geometry.
	    Z and M are expanded by it too. An empty geometry is returned as it is.

	    This is a planar operation and will not take into account the curvature of the earth.
	)";
  static constexpr auto EXAMPLE = R"(
		SELECT ST_AsText(ST_Expand(ST_GeomFromText('POINT(20 30)'), 0.1));
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Expand", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.AddParameter("distance", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Extent
//======================================================================================================================

struct ST_Extent {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState&, Vector& result) {
    using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;

    GenericExecutor::ExecuteUnary<PrimitiveType<string_t>, BOX_TYPE>(
      args.data[0], result, args.size(),
      [](const PrimitiveType<string_t>& blob) -> std::optional<BOX_TYPE> {
        auto extent = GeometryExtent::Empty();
        Geometry::GetExtent(blob.val, extent, NanOrdinate::MISSING);
        if (extent.IsEmptyXY()) {
          return std::nullopt;
        }
        return BOX_TYPE{extent.x_min, extent.y_min, extent.x_max, extent.y_max};
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the minimal bounding box enclosing the input geometry
	)";

  // TODO: Example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Extent", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(GeoTypes::BOX_2D());

          variant.SetFunction(Execute);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Extent_Approx
//======================================================================================================================

struct ST_Extent_Approx {
  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState&, Vector& result) {
    using BOX_TYPE = StructTypeQuaternary<float, float, float, float>;

    GenericExecutor::ExecuteUnary<PrimitiveType<string_t>, BOX_TYPE>(
      args.data[0], result, args.size(),
      [](const PrimitiveType<string_t>& blob) -> std::optional<BOX_TYPE> {
        Box2D<float> bbox;
        if (!Serde::TryGetBounds(blob.val, bbox, NanOrdinate::UNKNOWN)) {
          return std::nullopt;
        }
        return BOX_TYPE{bbox.min.x, bbox.min.y, bbox.max.x, bbox.max.y};
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  // TODO: Add docs

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Extent_Approx", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(GeoTypes::BOX_2DF());

          variant.SetFunction(Execute);
        });

        func.SetDescription(R"(
				Returns the approximate bounding box of a geometry, if available.

				This function is only really used internally, and returns the cached bounding box of the geometry if it exists.
				This function may be removed or renamed in the future.
			)");

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// &&
//======================================================================================================================
/*
struct Op_IntersectApprox {

    //------------------------------------------------------------------------------------------------------------------
    // Execute
    //------------------------------------------------------------------------------------------------------------------
    static void Execute(DataChunk &args, ExpressionState &state, Vector &result)
{

        const auto count = args.size();
        auto &box = args.data[0];
        auto &geom = args.data[1];

        auto result_data = FlatVector::GetDataMutable<bool>(result);

        // Convert box to unified format
        UnifiedVectorFormat box_vdata;
        box.ToUnifiedFormat(box_vdata);

        // Get the struct entries and convert them to unified format
        auto &bbox_vec = StructVector::GetEntries(box);
        UnifiedVectorFormat box_min_x_vdata, box_min_y_vdata, box_max_x_vdata,
box_max_y_vdata; bbox_vec[0].ToUnifiedFormat(box_min_x_vdata);
        bbox_vec[1].ToUnifiedFormat(box_min_y_vdata);
        bbox_vec[2].ToUnifiedFormat(box_max_x_vdata);
        bbox_vec[3].ToUnifiedFormat(box_max_y_vdata);

        const auto box_min_x_data =
UnifiedVectorFormat::GetData<double>(box_min_x_vdata); const auto box_min_y_data
= UnifiedVectorFormat::GetData<double>(box_min_y_vdata); const auto
box_max_x_data = UnifiedVectorFormat::GetData<double>(box_max_x_vdata); const
auto box_max_y_data = UnifiedVectorFormat::GetData<double>(box_max_y_vdata);

        // Convert geometry to unified format
        UnifiedVectorFormat input_geom_vdata;
        geom.ToUnifiedFormat(input_geom_vdata);
        const auto input_geom =
UnifiedVectorFormat::GetData<geometry_t>(input_geom_vdata);

        for (idx_t i = 0; i < count; i++) {
            // Get the actual indices for box and geometry
            const auto box_idx = box_vdata.sel->get_index(i);
            const auto geom_idx = input_geom_vdata.sel->get_index(i);

            // Check validity of both inputs
            if (!box_vdata.validity.RowIsValid(box_idx) ||
!input_geom_vdata.validity.RowIsValid(geom_idx)) { FlatVector::SetNull(result,
i, true); continue;
            }

            // Get box coordinate indices
            const auto box_min_x_idx = box_min_x_vdata.sel->get_index(i);
            const auto box_min_y_idx = box_min_y_vdata.sel->get_index(i);
            const auto box_max_x_idx = box_max_x_vdata.sel->get_index(i);
            const auto box_max_y_idx = box_max_y_vdata.sel->get_index(i);

            // Check validity of box coordinates
            if (!box_min_x_vdata.validity.RowIsValid(box_min_x_idx) ||
                !box_min_y_vdata.validity.RowIsValid(box_min_y_idx) ||
                !box_max_x_vdata.validity.RowIsValid(box_max_x_idx) ||
                !box_max_y_vdata.validity.RowIsValid(box_max_y_idx)) {
                FlatVector::SetNull(result, i, true);
                continue;
            }

            auto &geom_blob = input_geom[geom_idx];

            // Try to get the cached bounding box from the blob
            Box2D<float> geom_bbox;
            if (geom_blob.TryGetCachedBounds(geom_bbox)) {
                const auto box_min_x = box_min_x_data[box_min_x_idx];
                const auto box_min_y = box_min_y_data[box_min_y_idx];
                const auto box_max_x = box_max_x_data[box_max_x_idx];
                const auto box_max_y = box_max_y_data[box_max_y_idx];

                result_data[i] = (box_min_x <= geom_bbox.max.x &&
geom_bbox.min.x <= box_max_x) && (box_min_y <= geom_bbox.max.y &&
geom_bbox.min.y <= box_max_y); } else {
                // No bounding box, return null
                FlatVector::SetNull(result, i, true);
            }
        }

        if (box.GetVectorType() == VectorType::CONSTANT_VECTOR) {
            result.SetVectorType(VectorType::CONSTANT_VECTOR);
        }
    }

    //------------------------------------------------------------------------------------------------------------------
    // Register
    //------------------------------------------------------------------------------------------------------------------
    static void Register(BuiltinFunctions &loader) {
        FunctionBuilder::RegisterScalar(loader, "&&", [](ScalarFunctionBuilder
&func) { func.AddVariant([](ScalarFunctionVariantBuilder &variant) {
                variant.AddParameter("box", GeoTypes::BOX_2D());
                variant.AddParameter("geom", LogicalType::GEOMETRY());
                variant.SetReturnType(LogicalType::BOOLEAN);

                variant.SetFunction(Execute);
            });

            func.SetDescription(R"(
                Returns true if the bounding boxes intersects.

                Note that, this operation is not very accurate; `&&` compares
the cached bbox of the geometry using float precision. If you prefer accuracy,
please use some other function like `ST_Intersects()`.
            )");

            func.SetExample(R"(
                SELECT ST_MakeBox2D('POINT (0 0)'::GEOMETRY, 'POINT (2
2)'::GEOMETRY) && ST_POINT(1, 1);
                ----
                true

                SELECT ST_MakeBox2D('POINT (0 0)'::GEOMETRY, 'POINT (2
2)'::GEOMETRY) && ST_POINT(5, 5);
                ----
                false
            )");

            func.SetCategory("property");
        });
    }
};
*/
//======================================================================================================================
// ST_ExteriorRing
//======================================================================================================================

struct ST_ExteriorRing {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(),
      [&](const string_t& blob) -> std::optional<string_t> {
        // TODO: Peek dont deserialize
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (geom.get_type() != sgl::geometry_type::POLYGON) {
          return std::nullopt;
        }

        if (geom.is_empty()) {
          // Polygon empty -> return empty linestring
          sgl::geometry empty_linestring(sgl::geometry_type::LINESTRING,
                                         geom.has_z(), geom.has_m());
          return lstate.Serialize(result, empty_linestring);
        }

        const auto shell = geom.get_first_part();
        return lstate.Serialize(result, *shell);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, LineStringType<2>>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        return polygon.size() == 0 ? sgl::vertex_columns<2>{} : polygon[0];
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION =
    "Returns the exterior ring (shell) of a polygon geometry.";

  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_ExteriorRing", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(GeoTypes::LINESTRING_2D());

          variant.SetFunction(ExecutePolygon);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);
        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_FlipCoordinates
//======================================================================================================================

struct ST_Reverse {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  // Reversing is pure vertex reordering, so it runs on the serialized form.
  // Routing it through Boost would lose the result: the Boost model pins ring
  // orientation and normalises it on every deserialize, which undoes the
  // reversal of a polygon. Staying here also keeps Z and M, which the Boost
  // round-trip drops.
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        return Transform(lstate, result, blob, [&](sgl::geometry& geom) {
          sgl::ops::reverse_vertices(lstate.GetAllocator(), geom);
        });
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Reverse", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);

          variant.SetDescription(
            "Returns the geometry with the order of its vertices reversed");
          variant.SetExample(
            "SELECT ST_AsText(ST_Reverse('LINESTRING(0 0, 1 1)'::GEOMETRY));");
        });

        func.SetCategory("construction");
      });
  }
};

struct ST_FlipCoordinates {
  //------------------------------------------------------------------------------------------------------------------
  // POINT_2D / LINESTRING_2D / POLYGON_2D / BOX_2D
  //------------------------------------------------------------------------------------------------------------------
  static void Flip(const Vector& input, Vector& result, const idx_t count) {
    input.Flatten();
    FlatVector::SetValidity(result, FlatVector::Validity(input));

    if (input.GetType().id() == LogicalTypeId::LIST) {
      std::copy_n(FlatVector::GetData<list_entry_t>(input), count,
                  FlatVector::GetDataMutable<list_entry_t>(result));
      const auto child_count = ListVector::GetListSize(input);
      ListVector::Reserve(result, child_count);
      ListVector::SetListSize(result, child_count);
      Flip(ListVector::GetChild(input), ListVector::GetChildMutable(result),
           child_count);
      return;
    }

    const auto& axes = StructVector::GetEntries(input);
    auto& flipped_axes = StructVector::GetEntries(result);
    for (size_t axis = 0; axis < axes.size(); axis++) {
      flipped_axes[axis].Reference(axes[axis ^ 1]);
    }
  }

  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    Flip(args.data[0], result, args.size());
  }

  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        return Transform(lstate, result, blob, [&](sgl::geometry& geom) {
          sgl::ops::flip_vertices(lstate.GetAllocator(), geom);
        });
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Description
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns a new geometry with the coordinates of the input geometry "flipped" so that x = y and y = x
	)";

  // TODO: Add example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_FlipCoordinates", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.SetReturnType(GeoTypes::POINT_2D());

          variant.SetFunction(Execute);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(GeoTypes::LINESTRING_2D());

          variant.SetFunction(Execute);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(GeoTypes::POLYGON_2D());

          variant.SetFunction(Execute);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2D());
          variant.SetReturnType(GeoTypes::BOX_2D());

          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_Force 2D/3DZ/3DM/4D
//======================================================================================================================

template<typename IMPL>
struct ST_ForceBase {
  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    // TODO: This can be optimized to avoid de/serialization if the vertex type
    // already matches
    const auto force = [&](const string_t& blob, double z, double m) {
      return Transform(lstate, result, blob, [&](sgl::geometry& geom) {
        sgl::ops::force_zm(lstate.GetAllocator(), geom, IMPL::HAS_Z,
                           IMPL::HAS_M, z, m);
      });
    };

    if constexpr (IMPL::HAS_Z && IMPL::HAS_M) {
      TernaryExecutor::Execute<string_t, double, double, string_t>(
        args.data[0], args.data[1], args.data[2], result, force);
    } else if constexpr (IMPL::HAS_Z || IMPL::HAS_M) {
      BinaryExecutor::Execute<string_t, double, string_t>(
        args.data[0], args.data[1], result, args.size(),
        [&](const string_t& blob, double value) {
          return force(blob, value, value);
        });
    } else {
      UnaryExecutor::Execute<string_t, string_t>(
        args.data[0], result, args.size(),
        [&](const string_t& blob) { return force(blob, 0, 0); });
    }
  }

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, IMPL::NAME, [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());

          if constexpr (IMPL::HAS_Z) {
            variant.AddParameter("z", LogicalType::DOUBLE);
          }
          if constexpr (IMPL::HAS_M) {
            variant.AddParameter("m", LogicalType::DOUBLE);
          }

          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.SetDescription(IMPL::DESCRIPTION);
        func.SetExample(IMPL::EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

struct ST_Force2D : ST_ForceBase<ST_Force2D> {
  static auto constexpr NAME = "ST_Force2D";
  static auto constexpr HAS_Z = false;
  static auto constexpr HAS_M = false;
  static auto constexpr EXAMPLE = "";
  static auto constexpr DESCRIPTION = R"(
		Forces the vertices of a geometry to have X and Y components

		This function will drop any Z and M values from the input geometry, if present. If the input geometry is already 2D, it will be returned as is.
		)";
};

struct ST_Force3DZ : ST_ForceBase<ST_Force3DZ> {
  static auto constexpr NAME = "ST_Force3DZ";
  static auto constexpr HAS_Z = true;
  static auto constexpr HAS_M = false;
  static auto constexpr EXAMPLE = "";
  static auto constexpr DESCRIPTION = R"(
		Forces the vertices of a geometry to have X, Y and Z components

		The following cases apply:
		- If the input geometry has a M component but no Z component, the M component will be replaced with the new Z value.
		- If the input geometry has a Z component but no M component, it will be returned as is.
		- If the input geometry has both a Z component and a M component, the M component will be removed.
		- Otherwise, if the input geometry has neither a Z or M component, the new Z value will be added to the vertices of the input geometry.
		)";
};

struct ST_Force3DM : ST_ForceBase<ST_Force3DM> {
  static auto constexpr NAME = "ST_Force3DM";
  static auto constexpr HAS_Z = false;
  static auto constexpr HAS_M = true;
  static auto constexpr EXAMPLE = "";
  static auto constexpr DESCRIPTION = R"(
		Forces the vertices of a geometry to have X, Y and M components

		The following cases apply:
		- If the input geometry has a Z component but no M component, the Z component will be replaced with the new M value.
		- If the input geometry has a M component but no Z component, it will be returned as is.
		- If the input geometry has both a Z component and a M component, the Z component will be removed.
		- Otherwise, if the input geometry has neither a Z or M component, the new M value will be added to the vertices of the input geometry.
		)";
};

struct ST_Force4D : ST_ForceBase<ST_Force4D> {
  static auto constexpr NAME = "ST_Force4D";
  static auto constexpr HAS_Z = true;
  static auto constexpr HAS_M = true;
  static auto constexpr EXAMPLE = "";
  static auto constexpr DESCRIPTION = R"(
		Forces the vertices of a geometry to have X, Y, Z and M components

		The following cases apply:
		- If the input geometry has a Z component but no M component, the new M value will be added to the vertices of the input geometry.
		- If the input geometry has a M component but no Z component, the new Z value will be added to the vertices of the input geometry.
		- If the input geometry has both a Z component and a M component, the geometry will be returned as is.
		- Otherwise, if the input geometry has neither a Z or M component, the new Z and M values will be added to the vertices of the input geometry.
		)";
};

//======================================================================================================================
// ST_GeometryType
//======================================================================================================================

struct ST_GeometryType {
  //------------------------------------------------------------------------------------------------------------------
  // Binding
  //------------------------------------------------------------------------------------------------------------------
  // This function is a bit botched, but we cant change it without breaking
  // backwards compatability therefore, we use these constants for the geometry
  // type values, instead of the normal type enum

  static constexpr uint8_t GetLegacyType(GeometryType type) {
    constexpr uint8_t UNKNOWN = 7;
    return type == GeometryType::INVALID ? UNKNOWN
                                         : static_cast<uint8_t>(type) - 1;
  }

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    // Create an enum type for all geometry types
    // Ensure that these are in the same order as the LegacyGeometryType enum
    static constexpr std::string_view KINDS[] = {"POINT",
                                                 "LINESTRING",
                                                 "POLYGON",
                                                 "MULTIPOINT",
                                                 "MULTILINESTRING",
                                                 "MULTIPOLYGON",
                                                 "GEOMETRYCOLLECTION",
                                                 "UNKNOWN"};
    static const auto type =
      GeoTypes::ENUM(irs::pg::kSdbGeometryKind, "GEOMETRY_TYPE", KINDS);
    input.GetBoundFunction().SetReturnType(type);
    return nullptr;
  }

  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState&,
                              Vector& result) {
    UnaryExecutor::Execute<string_t, uint8_t>(
      args.data[0], result, args.size(), [](const string_t& blob) {
        return GetLegacyType(Geometry::GetType(blob).first);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
	Returns a 'GEOMETRY_TYPE' enum identifying the input geometry type. Possible enum return types are: `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, and `GEOMETRYCOLLECTION`.
	)";

  static constexpr auto EXAMPLE = R"(
	SELECT DISTINCT ST_GeometryType(ST_GeomFromText('POINT(1 1)'));
	----
	POINT
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_GeometryType", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalTypeId::ANY);

          variant.SetBind(Bind);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalTypeId::ANY);

          variant.SetBind(Bind);
          variant.SetFunction(
            ExecuteConstant<PointType, GetLegacyType(GeometryType::POINT)>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalTypeId::ANY);

          variant.SetBind(Bind);
          variant.SetFunction(
            ExecuteConstant<LineStringType<2>,
                            GetLegacyType(GeometryType::LINESTRING)>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(LogicalTypeId::ANY);

          variant.SetBind(Bind);
          variant.SetFunction(
            ExecuteConstant<PolygonType<2>,
                            GetLegacyType(GeometryType::POLYGON)>);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_GeomFromHEXWKB
//======================================================================================================================

struct ST_GeomFromHEXWKB {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState&, Vector& result) {
    auto& heap = StringVector::GetStringHeap(result);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& hex) {
        string_t geom;
        std::string error;
        if (!Geometry::TryFromHexBinary(hex, geom, heap, MixedDimensions::FILL,
                                        error)) [[unlikely]] {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                          ERR_MSG(error));
        }
        return geom;
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  // TODO: Add docs
  static constexpr auto DESCRIPTION = R"(
		Deserialize a GEOMETRY from a HEX(E)WKB encoded string

		`WKB` and `EWKB` are not told apart, so `ST_GeomFromHEXWKB` and `ST_GeomFromHEXEWKB` are just aliases of each other.
	)";

  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    // Our WKB reader also parses EWKB, even though it will just ignore SRID's.
    // so we'll just add an alias for now. In the future, once we actually
    // handle EWKB and store SRID's, these functions should differentiate
    // between the two formats.

    for (const auto& alias : {"ST_GeomFromHEXWKB", "ST_GeomFromHEXEWKB"}) {
      FunctionBuilder::RegisterScalar(
        loader, alias, [](ScalarFunctionBuilder& func) {
          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("hexwkb", LogicalType::VARCHAR);
            variant.SetReturnType(LogicalType::GEOMETRY());

            variant.SetFunction(Execute);
            variant.CanThrowErrors();
          });

          func.SetDescription(DESCRIPTION);
          func.SetExample(EXAMPLE);

          func.SetCategory("construction");
        });
    }
  }
};

//======================================================================================================================
// ST_GeomFromText
//======================================================================================================================

struct ST_GeomFromText {
  //------------------------------------------------------------------------------------------------------------------
  // Binding
  //------------------------------------------------------------------------------------------------------------------
  // TODO: Remove this, this doesnt make any sense here. Invalid geometries
  // should be handled by TRY_CAST
  //
  struct BindData final : public FunctionData {
    explicit BindData(bool ignore_invalid) : ignore_invalid(ignore_invalid) {}

    std::unique_ptr<FunctionData> Copy() const override {
      return std::make_unique<BindData>(ignore_invalid);
    }
    bool Equals(const FunctionData& other_p) const override { return true; }

    bool ignore_invalid = false;
  };

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    const bool ignore_invalid = input.GetArguments().size() > 1 &&
                                BooleanValue::Get(input.GetNonNullConstant(1));
    return std::make_unique<BindData>(ignore_invalid);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    const auto ignore_invalid =
      downCast<BindData>(
        *downCast<BoundFunctionExpression>(state.expr).BindInfo())
        .ignore_invalid;
    auto& heap = StringVector::GetStringHeap(result);

    std::string error;
    const auto parse = [&](const string_t& wkt) -> std::optional<string_t> {
      string_t geom;
      if (Geometry::TryFromWKT(wkt, geom, heap, error)) [[likely]] {
        return geom;
      }
      if (!ignore_invalid) {
        ThrowInputError(error, ERRCODE_INVALID_TEXT_REPRESENTATION);
      }
      return std::nullopt;
    };
    UnaryExecutor::Execute<string_t, string_t>(args.data[0], result,
                                               args.size(), parse);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DOCUMENTATION = R"(
		Deserialize a GEOMETRY from a WKT encoded string
	)";

  // TODO: add example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_GeomFromText", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("wkt", LogicalType::VARCHAR);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(Bind);
          variant.SetFunction(Execute);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("wkt", LogicalType::VARCHAR);
          variant.AddParameter("ignore_invalid", LogicalType::BOOLEAN);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(Bind);
          variant.SetFunction(Execute);
          variant.CanThrowErrors();
        });

        func.SetDescription(DOCUMENTATION);
        func.SetExample(EXAMPLE);

        func.SetCategory("conversion");
      });
  }
};

//======================================================================================================================
// ST_GeomFromWKB
//======================================================================================================================

struct ST_GeomFromWKB {
  class Normalizer {
   public:
    string_t Normalize(const string_t& wkb) {
      string_t blob;
      if (!Geometry::TryNormalizeBinary(
            wkb, blob, heap, MixedDimensions::REJECT, error)) [[unlikely]] {
        ThrowError();
      }
      return blob;
    }

   private:
    [[noreturn]] IRS_NO_INLINE void ThrowError() const {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                      ERR_MSG("Could not parse WKB input: ", error));
    }

    StringHeap heap;
    std::string error;
  };

  //------------------------------------------------------------------------------------------------------------------
  // POINT_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePoint(DataChunk& args, ExpressionState&, Vector& result) {
    Normalizer normalizer;
    GenericExecutor::ExecuteUnary<PrimitiveType<string_t>, PointType>(
      args.data[0], result, args.size(),
      [&](const PrimitiveType<string_t>& wkb) {
        const auto point = ReadPoint(normalizer.Normalize(wkb.val),
                                     "ST_Point2DFromWKB: WKB is not a POINT");
        if (!point) [[unlikely]] {
          ThrowInputError("ST_Point2DFromWKB: WKB is an empty POINT");
        }
        return *point;
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D / POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  template<typename RESULT_TYPE, typename CONVERT>
  static void Execute2D(DataChunk& args, ExpressionState& state, Vector& result,
                        const sgl::geometry_type type, const char* type_error,
                        CONVERT&& convert) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    Normalizer normalizer;

    GenericExecutor::ExecuteUnary<PrimitiveType<string_t>, RESULT_TYPE>(
      args.data[0], result, args.size(),
      [&](const PrimitiveType<string_t>& wkb) {
        sgl::geometry geom;
        lstate.Deserialize(normalizer.Normalize(wkb.val), geom);
        if (geom.get_type() != type) [[unlikely]] {
          ThrowInputError(type_error);
        }
        return convert(geom);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLineString(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    Execute2D<LineStringType<2>>(
      args, state, result, sgl::geometry_type::LINESTRING,
      "ST_LineString2DFromWKB: WKB is not a LINESTRING",
      [](const sgl::geometry& geom) {
        return sgl::vertex_rows<sgl::vertex_xy>(geom);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    Execute2D<PolygonType<2>>(args, state, result, sgl::geometry_type::POLYGON,
                              "ST_Polygon2DFromWKB: WKB is not a POLYGON",
                              [](const sgl::geometry& geom) {
                                return sgl::polygon_rows<sgl::vertex_xy>(geom);
                              });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  // TODO

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Point2DFromWKB", [](ScalarFunctionBuilder& builder) {
        builder.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("blob", LogicalType::BLOB);
          variant.SetReturnType(GeoTypes::POINT_2D());

          variant.SetFunction(ExecutePoint);
          variant.CanThrowErrors();
        });

        builder.SetDescription(
          "Deserialize a POINT_2D from a WKB encoded blob");
        builder.SetExample("");
        builder.SetCategory("conversion");
      });

    FunctionBuilder::RegisterScalar(
      loader, "ST_LineString2DFromWKB", [](ScalarFunctionBuilder& builder) {
        builder.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("blob", LogicalType::BLOB);
          variant.SetReturnType(GeoTypes::LINESTRING_2D());

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteLineString);
          variant.CanThrowErrors();
        });

        builder.SetDescription(
          "Deserialize a LINESTRING_2D from a WKB encoded blob");
        builder.SetExample("");
        builder.SetCategory("conversion");
      });

    FunctionBuilder::RegisterScalar(
      loader, "ST_Polygon2DFromWKB", [](ScalarFunctionBuilder& builder) {
        builder.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("blob", LogicalType::BLOB);
          variant.SetReturnType(GeoTypes::POLYGON_2D());

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecutePolygon);
          variant.CanThrowErrors();
        });

        builder.SetDescription(
          "Deserialize a POLYGON_2D from a WKB encoded blob");
        builder.SetExample("");
        builder.SetCategory("conversion");
      });
  }
};

//======================================================================================================================
// ST_HasZ / ST_HasM / ST_ZMFlag
//======================================================================================================================

template<typename IMPL>
struct VertexTypeFunctionBase {
  static void Execute(DataChunk& args, ExpressionState&, Vector& result) {
    UnaryExecutor::Execute<string_t, typename IMPL::RESULT>(
      args.data[0], result, args.size(), [](const string_t& blob) {
        return IMPL::Get(Geometry::GetType(blob).second);
      });
  }

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, IMPL::NAME, [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(IMPL::GetReturnType());

          variant.SetFunction(Execute);
        });

        func.SetDescription(IMPL::DESCRIPTION);
        func.SetExample(IMPL::EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_HasZ
//======================================================================================================================

struct ST_HasZ : VertexTypeFunctionBase<ST_HasZ> {
  static constexpr auto NAME = "ST_HasZ";
  using RESULT = bool;

  static LogicalType GetReturnType() { return LogicalType::BOOLEAN; }

  static RESULT Get(VertexType type) { return HasZ(type); }

  static constexpr auto DESCRIPTION =
    "Check if the input geometry has Z values.";

  static constexpr auto EXAMPLE = R"(
	-- HasZ for a 2D geometry
	SELECT ST_HasZ(ST_GeomFromText('POINT(1 1)'));
	----
	false

	-- HasZ for a 3DZ geometry
	SELECT ST_HasZ(ST_GeomFromText('POINT Z(1 1 1)'));
	----
	true

	-- HasZ for a 3DM geometry
	SELECT ST_HasZ(ST_GeomFromText('POINT M(1 1 1)'));
	----
	false

	-- HasZ for a 4D geometry
	SELECT ST_HasZ(ST_GeomFromText('POINT ZM(1 1 1 1)'));
	----
	true
	)";
};

//======================================================================================================================
// ST_HasM
//======================================================================================================================

struct ST_HasM : VertexTypeFunctionBase<ST_HasM> {
  static constexpr auto NAME = "ST_HasM";
  using RESULT = bool;

  static LogicalType GetReturnType() { return LogicalType::BOOLEAN; }

  static RESULT Get(VertexType type) { return HasM(type); }

  static constexpr auto DESCRIPTION =
    "Check if the input geometry has M values.";

  static constexpr auto EXAMPLE = R"(
	-- HasM for a 2D geometry
	SELECT ST_HasM(ST_GeomFromText('POINT(1 1)'));
	----
	false

	-- HasM for a 3DZ geometry
	SELECT ST_HasM(ST_GeomFromText('POINT Z(1 1 1)'));
	----
	false

	-- HasM for a 3DM geometry
	SELECT ST_HasM(ST_GeomFromText('POINT M(1 1 1)'));
	----
	true

	-- HasM for a 4D geometry
	SELECT ST_HasM(ST_GeomFromText('POINT ZM(1 1 1 1)'));
	----
	true
	)";
};

//======================================================================================================================
// ST_ZMFlag
//======================================================================================================================

struct ST_ZMFlag : VertexTypeFunctionBase<ST_ZMFlag> {
  static constexpr auto NAME = "ST_ZMFlag";
  using RESULT = uint8_t;

  static LogicalType GetReturnType() { return LogicalType::UTINYINT; }

  static RESULT Get(VertexType type) { return 2 * HasZ(type) + HasM(type); }

  static constexpr auto DESCRIPTION = R"(
	Returns a flag indicating the presence of Z and M values in the input geometry.
	0 = No Z or M values
	1 = M values only
	2 = Z values only
	3 = Z and M values
	)";

  static constexpr auto EXAMPLE = R"(
	-- ZMFlag for a 2D geometry
	SELECT ST_ZMFlag(ST_GeomFromText('POINT(1 1)'));
	----
	0

	-- ZMFlag for a 3DZ geometry
	SELECT ST_ZMFlag(ST_GeomFromText('POINT Z(1 1 1)'));
	----
	2

	-- ZMFlag for a 3DM geometry
	SELECT ST_ZMFlag(ST_GeomFromText('POINT M(1 1 1)'));
	----
	1

	-- ZMFlag for a 4D geometry
	SELECT ST_ZMFlag(ST_GeomFromText('POINT ZM(1 1 1 1)'));
	----
	3
	)";
};

//======================================================================================================================
// ST_LineInterpolatePoint
//======================================================================================================================

struct ST_LineInterpolatePoint {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    BinaryExecutor::Execute<string_t, double, string_t>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& blob, const double fraction) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (geom.get_type() != sgl::geometry_type::LINESTRING) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_LineInterpolatePoint: input is not a LINESTRING"));
        }

        return Interpolate(result, geom, fraction);
      });
  }

  static string_t Interpolate(Vector& result, const sgl::geometry& line,
                              double fraction) {
    sgl::vertex_xyzm vertex = {};
    const auto has_vertex =
      sgl::linestring::interpolate(line, fraction, vertex);
    return SerializePoint(result, line, has_vertex ? &vertex : nullptr);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns a point interpolated along a line at a fraction of total 2D length.
	)";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_LineInterpolatePoint", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("fraction", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("referencing");
      });
  }
};

//======================================================================================================================
// ST_LineInterpolatePoints
//======================================================================================================================

struct ST_LineInterpolatePoints {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    TernaryExecutor::Execute<string_t, double, bool, string_t>(
      args.data[0], args.data[1], args.data[2], result,
      [&](const string_t& blob, const double fraction, const bool repeat) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (geom.get_type() != sgl::geometry_type::LINESTRING) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_LineInterpolatePoints: input is not a LINESTRING"));
        }

        // equivalent to ST_LineInterpolatePoint
        if (!repeat || fraction > 0.5) {
          return ST_LineInterpolatePoint::Interpolate(result, geom, fraction);
        }

        const auto point_size =
          sizeof(uint8_t) + sizeof(uint32_t) + geom.get_vertex_width();
        sgl::geometry mpoint;
        if (!sgl::linestring::interpolate_points(
              lstate.GetAllocator(), geom, fraction,
              string_t::MAX_STRING_SIZE / point_size - 1, mpoint)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_LineInterpolatePoints: a fraction of ", fraction,
                    " asks for more points than a geometry can hold"));
        }
        return GeometryLocalState::Serialize(result, mpoint);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns a multi-point interpolated along a line at a fraction of total 2D length.

		if repeat is false, the result is a single point, (and equivalent to ST_LineInterpolatePoint),
		otherwise, the result is a multi-point with points repeated at the fraction interval.
	)";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_LineInterpolatePoints", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("fraction", LogicalType::DOUBLE);
          variant.AddParameter("repeat", LogicalType::BOOLEAN);
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetFunction(ExecuteGeometry);
          variant.SetInit(GeometryLocalState::Init);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("referencing");
      });
  }
};

//======================================================================================================================
// ST_LineLocatePoint
//======================================================================================================================

struct ST_LineLocatePoint {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    BinaryExecutor::Execute<string_t, string_t, double>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& line_blob, const string_t& point_blob) {
        sgl::geometry line;
        lstate.Deserialize(line_blob, line);

        if (line.get_type() != sgl::geometry_type::LINESTRING) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_LineLocatePoint: input is not a LINESTRING"));
        }
        if (line.is_empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_LineLocatePoint: input LINESTRING is empty"));
        }

        sgl::geometry point;
        lstate.Deserialize(point_blob, point);

        if (point.get_type() != sgl::geometry_type::POINT) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_LineLocatePoint: input point is not a POINT"));
        }

        if (point.is_empty()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("ST_LineLocatePoint: input point is empty"));
        }

        return sgl::linestring::line_locate_point(line, point);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the location on a line closest to a point as a fraction of the total 2D length of the line.
	)";
  static constexpr auto EXAMPLE = R"()";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_LineLocatePoint", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("point", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("referencing");
      });
  }
};

//======================================================================================================================
// ST_LineSubstring
//======================================================================================================================

struct ST_LineSubstring {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    auto& alloc = lstate.GetAllocator();

    TernaryExecutor::Execute<string_t, double, double, string_t>(
      args.data[0], args.data[1], args.data[2], result,
      [&](const string_t& blob, const double start_fraction,
          const double end_fraction) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (geom.get_type() != sgl::geometry_type::LINESTRING) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_LineSubstring: input is not a LINESTRING"));
        }

        sgl::geometry sline;
        sgl::linestring::substring(alloc, geom, start_fraction, end_fraction,
                                   sline);
        return lstate.Serialize(result, sline);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns a substring of a line between two fractions of total 2D length.
	)";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_LineSubstring", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("start_fraction", LogicalType::DOUBLE);
          variant.AddParameter("end_fraction", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetFunction(ExecuteGeometry);
          variant.SetInit(GeometryLocalState::Init);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("referencing");
      });
  }
};

template<size_t COUNT>
std::unique_ptr<FunctionData> BindDefaultOffset(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.size() < COUNT) {
    arguments.push_back(
      std::make_unique<BoundConstantExpression>(Value::DOUBLE(0.0)));
    input.GetBoundFunction().GetArguments().emplace_back(LogicalType::DOUBLE);
  }
  return nullptr;
}

//======================================================================================================================
// ST_LocateAlong
//======================================================================================================================

struct ST_LocateAlong {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static string_t Locate(GeometryLocalState& lstate, Vector& result,
                         const string_t& blob, double measure, double offset) {
    // Reset after each execution, because this can be quite memory hungry
    lstate.GetArena().Reset();

    sgl::geometry geom;
    lstate.Deserialize(blob, geom);

    if (!geom.has_m()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_LocateAlong: input geometry does not have M dimension"));
    }

    sgl::geometry points(sgl::geometry_type::MULTI_POINT, geom.has_z(),
                         geom.has_m());
    sgl::ops::locate_along(lstate.GetAllocator(), geom, measure, offset,
                           points);
    return SerializeParts(result, points);
  }

  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    TernaryExecutor::Execute<string_t, double, double, string_t>(
      args.data[0], args.data[1], args.data[2], result,
      [&](const string_t& blob, const double measure, const double offset) {
        return Locate(lstate, result, blob, measure, offset);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns a point or multi-point, containing the point(s) at the geometry with the given measure

		For a LINESTRING, or MULTILINESTRING, the location is determined by interpolating between M values
		For a POINT and MULTIPOINT, the point is returned if the measure matches the M value of the vertex, otherwise an empty geometry is returned
		For a POLYGON, only the exterior ring is considered, and treated as a LINESTRING

		If offset is provided, the resulting point(s) is offset by the given amount to the left of the line direction, or to the right if it is negative.
	)";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_LocateAlong", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("measure", LogicalType::DOUBLE);
          variant.AddParameter("offset", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS<BindDefaultOffset<3>>);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("measure", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS<BindDefaultOffset<3>>);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("referencing");
      });
  }
};

//======================================================================================================================
// ST_LocateBetween
//======================================================================================================================

struct ST_LocateBetween {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    VariadicExecutor::Execute<string_t, string_t, double, double, double>(
      args, result,
      [&](const string_t& blob, const double lower, const double upper,
          const double offset) {
        if (lower == upper) {
          return ST_LocateAlong::Locate(lstate, result, blob, lower, offset);
        }
        // Reset after each execution, because this can be quite memory hungry
        lstate.GetArena().Reset();

        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (!geom.has_m()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG(
              "ST_LocateBetween: input geometry does not have M dimension"));
        }

        sgl::geometry parts(sgl::geometry_type::INVALID, geom.has_z(),
                            geom.has_m());
        sgl::ops::locate_between(lstate.GetAllocator(), geom,
                                 std::min(lower, upper), std::max(lower, upper),
                                 offset, parts);
        return SerializeParts(result, parts);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns a geometry created by filtering and interpolating vertices within a range of "M" values

		Creates a geometry, containing the parts formed by vertices that have an "M" value within the "start_measure" and "end_measure" range
		Several lines are returned as a MULTILINESTRING, lines and points as a GEOMETRYCOLLECTION

		For LINESTRING or MULTILINESTRING, if a line segment would cross either the upper or lower bound, a vertex is added by interpolating the coordinates at the "intersection"
		For a POINT and MULTIPOINT, the point is added to the collection if its vertex has an "M" value within the range, otherwise it is skipped
		For a POLYGON, only the exterior ring is considered, and treated like a LINESTRING

		If offset is provided, the resulting vertices are offset by the given amount to the left of the line direction, or to the right if it is negative.
	)";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_LocateBetween", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("start_measure", LogicalType::DOUBLE);
          variant.AddParameter("end_measure", LogicalType::DOUBLE);
          variant.AddParameter("offset", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS<BindDefaultOffset<4>>);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("start_measure", LogicalType::DOUBLE);
          variant.AddParameter("end_measure", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS<BindDefaultOffset<4>>);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);
        func.SetCategory("referencing");
      });
  }
};

//======================================================================================================================
// ST_Distance_Sphere
//======================================================================================================================

struct ST_Distance_Sphere {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static double GetDistance(const AxisOrder& order, const sgl::vertex_xy& lhs,
                            const sgl::vertex_xy& rhs) {
    const auto lhs_position = order.ToLatLon(lhs);
    const auto rhs_position = order.ToLatLon(rhs);
    return sgl::math::haversine_distance(lhs_position.x, lhs_position.y,
                                         rhs_position.x, rhs_position.y);
  }

  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    const auto& order = AxisOrder::Get(state);

    BinaryExecutor::Execute<string_t, string_t, double>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& l_blob, const string_t& r_blob) {
        sgl::geometry lhs;
        sgl::geometry rhs;

        lstate.Deserialize(l_blob, lhs);
        lstate.Deserialize(r_blob, rhs);

        if (lhs.get_type() != sgl::geometry_type::POINT ||
            rhs.get_type() != sgl::geometry_type::POINT) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_Distance_Sphere only accepts POINT geometries"));
        }

        if (lhs.is_empty() || rhs.is_empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_Distance_Sphere does not accept empty geometries"));
        }

        return GetDistance(order, lhs.get_vertex_xy(0), rhs.get_vertex_xy(0));
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POINT_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePoint(DataChunk& args, ExpressionState& state,
                           Vector& result) {
    const auto& order = AxisOrder::Get(state);

    GenericExecutor::ExecuteBinary<PointType, PointType, PrimitiveType<double>>(
      args.data[0], args.data[1], result, args.size(),
      [&](const PointType& lhs, const PointType& rhs) {
        return GetDistance(order, lhs, rhs);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the haversine (great circle) distance between two geometries.

	    - Only supports POINT geometries.
	    - Returns the distance in meters.
	    - The input is expected to be in WGS84 (EPSG:4326) coordinates, using a [latitude, longitude] axis order.
	)";

  // TODO: Example
  static constexpr auto EXAMPLE = R"()";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Distance_Sphere", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom1", LogicalType::GEOMETRY());
          variant.AddParameter("geom2", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetBind(GeoTypes::PropagateCRS<AxisOrder::Bind>);
          variant.SetFunction(ExecuteGeometry);

          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point1", GeoTypes::POINT_2D());
          variant.AddParameter("point2", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetBind(AxisOrder::Bind);
          variant.SetFunction(ExecutePoint);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Hilbert
//======================================================================================================================
struct ST_Hilbert {
  template<typename T>
  static uint16_t GetCell(const T value, const T min, const T max) {
    constexpr T last_cell = std::numeric_limits<uint16_t>::max();
    const auto cell = (value - min) * sgl::math::hilbert_scale(min, max);
    return static_cast<uint16_t>(std::min(std::max(T(0), cell), last_cell));
  }

  template<typename T>
  static uint32_t Encode(const T x, const T y,
                         const StructTypeQuaternary<T, T, T, T>& bounds) {
    return sgl::math::hilbert_encode(GetCell(x, bounds.a_val, bounds.c_val),
                                     GetCell(y, bounds.b_val, bounds.d_val));
  }

  template<typename T>
  static T GetCenter(const T min, const T max) {
    const auto center = min + (max - min) / 2;
    return std::isfinite(center) ? center : std::midpoint(min, max);
  }

  static float GetFiniteCenter(const float min, const float max) {
    if (min > max) {
      return std::numeric_limits<float>::quiet_NaN();
    }
    constexpr auto limit = std::numeric_limits<float>::max();
    return GetCenter(std::clamp(min, -limit, limit),
                     std::clamp(max, -limit, limit));
  }

  //------------------------------------------------------------------------------------------------------------------
  // BOX_2D / BOX_2F
  //------------------------------------------------------------------------------------------------------------------
  template<typename T>
  static void ExecuteBox(DataChunk& args, ExpressionState& state,
                         Vector& result) {
    using BOX_TYPE = StructTypeQuaternary<T, T, T, T>;

    GenericExecutor::ExecuteBinary<BOX_TYPE, BOX_TYPE, PrimitiveType<uint32_t>>(
      args.data[0], args.data[1], result, args.size(),
      [](const BOX_TYPE& box, const BOX_TYPE& bounds) {
        return Encode(GetCenter(box.a_val, box.c_val),
                      GetCenter(box.b_val, box.d_val), bounds);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // LON/LAT
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLonlat(DataChunk& args, ExpressionState& state,
                            Vector& result) {
    using DOUBLE_TYPE = PrimitiveType<double>;
    using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;

    GenericExecutor::ExecuteTernary<DOUBLE_TYPE, DOUBLE_TYPE, BOX_TYPE,
                                    PrimitiveType<uint32_t>>(
      args.data[0], args.data[1], args.data[2], result, args.size(),
      [](const DOUBLE_TYPE& x, const DOUBLE_TYPE& y, const BOX_TYPE& bounds) {
        return Encode(x.val, y.val, bounds);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    UnaryExecutor::Execute<string_t, uint32_t>(
      args.data[0], result, args.size(),
      [&](const string_t& geom) -> std::optional<uint32_t> {
        // TODO: This is shit, dont rely on cached bounds
        Box2D<float> bounds;
        if (!Serde::TryGetBounds(geom, bounds, NanOrdinate::MISSING)) {
          return std::nullopt;
        }

        const auto dx = GetFiniteCenter(bounds.min.x, bounds.max.x);
        const auto dy = GetFiniteCenter(bounds.min.y, bounds.max.y);

        return sgl::math::hilbert_encode(sgl::math::hilbert_cell(dx),
                                         sgl::math::hilbert_cell(dy));
      });
  }

  static void ExecuteGeometryWithBounds(DataChunk& args, ExpressionState& state,
                                        Vector& result) {
    using GEOM_TYPE = PrimitiveType<string_t>;
    using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;

    GenericExecutor::ExecuteBinary<GEOM_TYPE, BOX_TYPE,
                                   PrimitiveType<uint32_t>>(
      args.data[0], args.data[1], result, args.size(),
      [](const GEOM_TYPE& geom, const BOX_TYPE& bounds) {
        auto extent = GeometryExtent::Empty();
        if (Geometry::GetExtent(geom.val, extent, NanOrdinate::MISSING) == 0) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG(
              "ST_Hilbert(geom, bounds) does not support empty geometries"));
        }
        return Encode(GetCenter(extent.x_min, extent.x_max),
                      GetCenter(extent.y_min, extent.y_max), bounds);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Encodes the X and Y values as the hilbert curve index for a curve covering the given bounding box.
		If a geometry is provided, the center of the approximate bounding box is used as the point to encode.
		If no bounding box is provided, the hilbert curve index is mapped to the full range of a single-precision float.
		For the BOX_2D and BOX_2DF variants, the center of the box is used as the point to encode.
	)";

  // TODO: example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    // TODO: All of these needs examples and docs

    FunctionBuilder::RegisterScalar(
      loader, "ST_Hilbert", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("x", LogicalType::DOUBLE);
          variant.AddParameter("y", LogicalType::DOUBLE);
          variant.AddParameter("bounds", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::UINTEGER);

          variant.SetFunction(ExecuteLonlat);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.AddParameter("bounds", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::UINTEGER);

          variant.SetFunction(ExecuteGeometryWithBounds);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::UINTEGER);

          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2D());
          variant.AddParameter("bounds", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::UINTEGER);

          variant.SetFunction(ExecuteBox<double>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2DF());
          variant.AddParameter("bounds", GeoTypes::BOX_2DF());
          variant.SetReturnType(LogicalType::UINTEGER);

          variant.SetFunction(ExecuteBox<float>);
        });

        func.SetCategory("property");

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);
      });
  }
};

//======================================================================================================================
// ST_InteriorRingN
//======================================================================================================================

struct ST_InteriorRingN {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    BinaryExecutor::Execute<string_t, int64_t, string_t>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& blob, const int64_t& n) -> std::optional<string_t> {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        // ---- validate geometry ----
        if (geom.get_type() != sgl::geometry_type::POLYGON) {
          return std::nullopt;
        }

        if (geom.is_empty()) {
          // empty polygon -> NULL because ring index must be always out of
          // bounds then
          return std::nullopt;
        }

        if (n < 1) {
          // invalid index -> NULL
          return std::nullopt;
        }

        const idx_t num_parts = geom.get_part_count();  // includes shell
        // parts: 0 = exterior, 1..n = interior rings
        const idx_t num_interior = num_parts > 0 ? num_parts - 1 : 0;

        if (static_cast<idx_t>(n) > num_interior) {
          // ring doesn't exist -> NULL
          return std::nullopt;
        }

        // interior ring N = part N (because part 0 = shell)
        const auto* ring = geom.get_first_part();
        for (idx_t i = 0; i < (idx_t)n; i++) {
          ring = ring->get_next();
        }

        D_ASSERT(ring);
        return lstate.Serialize(result, *ring);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    GenericExecutor::ExecuteBinary<PolygonType<2>, PrimitiveType<int64_t>,
                                   LineStringType<2>>(
      args.data[0], args.data[1], result, args.size(),
      [](const PolygonType<2>& polygon, const PrimitiveType<int64_t>& n)
        -> std::optional<sgl::vertex_columns<2>> {
        if (n.val < 1 || static_cast<size_t>(n.val) >= polygon.size()) {
          return std::nullopt;
        }
        return polygon[n.val];
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION =
    "Returns the N-th interior ring (hole) of a POLYGON as a LINESTRING. "
    "Indexing "
    "is 1-based  (n = 1 returns the first interior ring). "
    "Returns NULL if the polygon is empty or has fewer than N interior rings.";

  static constexpr auto EXAMPLE = R"(
		SELECT ST_AsText(ST_InteriorRingN(ST_GeomFromText('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2))'), 1));
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_InteriorRingN", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.AddParameter("n", LogicalType::BIGINT);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.AddParameter("n", LogicalType::BIGINT);
          variant.SetReturnType(GeoTypes::LINESTRING_2D());

          variant.SetFunction(ExecutePolygon);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_InterpolatePoint
//======================================================================================================================

struct ST_InterpolatePoint {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    BinaryExecutor::Execute<string_t, string_t, double>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& line_blob, const string_t& point_blob) {
        sgl::geometry line_geom;
        sgl::geometry point_geom;

        lstate.Deserialize(line_blob, line_geom);
        lstate.Deserialize(point_blob, point_geom);

        if (line_geom.get_type() != sgl::geometry_type::LINESTRING) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_InterpolatePoint: input is not a LINESTRING"));
        }
        if (point_geom.get_type() != sgl::geometry_type::POINT) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("ST_InterpolatePoint: input is not a POINT"));
        }
        if (!line_geom.has_m()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG(
              "ST_InterpolatePoint: input LINESTRING must have M values"));
        }
        if (line_geom.is_empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_InterpolatePoint: input LINESTRING must not be empty"));
        }
        if (point_geom.is_empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_InterpolatePoint: input POINT must not be empty"));
        }

        double result = 0.0;
        if (!sgl::linestring::interpolate_point(line_geom, point_geom,
                                                result)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("ST_InterpolatePoint: unknown error"));
        }
        return result;
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Computes the closest point on a LINESTRING to a given POINT and returns the interpolated M value of that point.

		First argument must be a linestring and must have a M dimension. The second argument must be a point.
		Neither argument can be empty.
	)";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_InterpolatePoint", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", LogicalType::GEOMETRY());
          variant.AddParameter("point", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetBind(GeoTypes::PropagateCRS);
          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
          variant.CanThrowErrors();
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("referencing");
      });
  }
};

//======================================================================================================================
// ST_Intersects
//======================================================================================================================

struct ST_Intersects {
  //------------------------------------------------------------------------------------------------------------------
  // BOX_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteBox(DataChunk& args, ExpressionState& state,
                         Vector& result) {
    using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;
    using BOOL_TYPE = PrimitiveType<bool>;

    GenericExecutor::ExecuteBinary<BOX_TYPE, BOX_TYPE, BOOL_TYPE>(
      args.data[0], args.data[1], result, args.size(),
      [&](BOX_TYPE& left, BOX_TYPE& right) {
        return !(left.a_val > right.c_val || left.c_val < right.a_val ||
                 left.b_val > right.d_val || left.d_val < right.b_val);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  // TODO: Add docs
  static constexpr auto DESCRIPTION = "";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Intersects", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box1", GeoTypes::BOX_2D());
          variant.AddParameter("box2", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetFunction(ExecuteBox);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("relation");
      });
  }
};

//======================================================================================================================
// ST_IsClosed
//======================================================================================================================

struct ST_IsClosed {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, bool>(args.data[0], result, args.size(),
                                           [&](const string_t& blob) {
                                             sgl::geometry geom;
                                             lstate.Deserialize(blob, geom);
                                             return sgl::ops::is_closed(geom);
                                           });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns true when the start and the end of every line and ring are the same point.

		Z has to be the same too, M not. A point is closed, and a geometry with an empty part isn't.
	)";
  // TODO: add example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_IsClosed", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_IsEmpty
//======================================================================================================================

struct ST_IsEmpty {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, bool>(args.data[0], result, args.size(),
                                           [&](const string_t& blob) {
                                             sgl::geometry geom;
                                             lstate.Deserialize(blob, geom);

                                             return sgl::ops::is_empty(geom);
                                           });
  }

  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLineString(DataChunk& args, ExpressionState&,
                                Vector& result) {
    GenericExecutor::ExecuteUnary<LineStringType<2>, PrimitiveType<bool>>(
      args.data[0], result, args.size(),
      [](const LineStringType<2>& line) { return line.size() == 0; });
  }

  //------------------------------------------------------------------------------------------------------------------
  // POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState&,
                             Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, PrimitiveType<bool>>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        return absl::c_all_of(polygon.rings, [](const list_entry_t& ring) {
          return ring.length == 0;
        });
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns true if the geometry is "empty".
	)";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_IsEmpty", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetFunction(ExecuteLineString);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetFunction(ExecutePolygon);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Length
//======================================================================================================================

struct ST_Length {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, double>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        return sgl::ops::get_length(geom);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLinestring(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    GenericExecutor::ExecuteUnary<LineStringType<2>, PrimitiveType<double>>(
      args.data[0], result, args.size(),
      [](const LineStringType<2>& line) { return sgl::get_line_length(line); });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the length of the input line geometry
	)";

  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Length", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetFunction(ExecuteLinestring);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_MakeEnvelope
//======================================================================================================================

struct ST_MakeEnvelope {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState&, Vector& result) {
    VariadicExecutor::Execute<string_t, double, double, double, double>(
      args, result,
      [&](const double min_x, const double min_y, const double max_x,
          const double max_y) {
        return GeometryLocalState::Serialize(
          result, sgl::box_polygon(min_x, min_y, max_x, max_y));
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Create a rectangular polygon from min/max coordinates
	)";
  static constexpr auto EXAMPLE = "";  // todo: example

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_MakeEnvelope", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("min_x", LogicalType::DOUBLE);
          variant.AddParameter("min_y", LogicalType::DOUBLE);
          variant.AddParameter("max_x", LogicalType::DOUBLE);
          variant.AddParameter("max_y", LogicalType::DOUBLE);
          variant.SetReturnType(LogicalType::GEOMETRY());

          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_MakeLine
//======================================================================================================================

struct ST_MakeLine {
  class LineBuilder {
   public:
    LineBuilder(GeometryLocalState& lstate, Vector& result)
      : lstate(lstate),
        result(result),
        line(sgl::geometry_type::LINESTRING, false, false) {}

    template<bool TAKES_ANY, typename VISIT>
    std::optional<string_t> Make(VISIT&& visit_blobs) {
      SetAxes(false, false);
      auto is_line = false;
      auto is_complete = false;
      while (!is_complete) {
        size = 0;
        is_complete = visit_blobs([&](const string_t& blob) {
          sgl::geometry geom;
          lstate.Deserialize(blob, geom);
          const auto type = geom.get_type();
          if (type != sgl::geometry_type::POINT &&
              type != sgl::geometry_type::LINESTRING) {
            if constexpr (!TAKES_ANY) {
              ThrowInputError(
                "ST_MakeLine only accepts POINT and LINESTRING geometries");
            }
            if (type != sgl::geometry_type::MULTI_POINT) {
              return true;
            }
          }
          is_line = true;
          if (geom.get_vertex_type() != line.get_vertex_type() &&
              !AlignAxes(geom)) [[unlikely]] {
            return false;
          }
          if (type == sgl::geometry_type::POINT) {
            AppendPoint(geom);
          } else {
            AppendVertices(geom);
          }
          return true;
        });
      }
      if (!is_line) {
        return std::nullopt;
      }
      line.set_vertex_array(rows.data(),
                            UnsafeNumericCast<uint32_t>(size / width));
      return GeometryLocalState::Serialize(result, line);
    }

   private:
    void SetAxes(bool has_z, bool has_m) {
      line.set_z(has_z);
      line.set_m(has_m);
      width = line.get_vertex_width();
    }

    bool AlignAxes(sgl::geometry& geom) {
      const auto has_z = line.has_z() || geom.has_z();
      const auto has_m = line.has_m() || geom.has_m();
      if (has_z != line.has_z() || has_m != line.has_m()) {
        SetAxes(has_z, has_m);
        if (size != 0) {
          return false;
        }
      }
      if (geom.get_vertex_type() != line.get_vertex_type()) {
        sgl::ops::force_zm(lstate.GetAllocator(), geom, has_z, has_m, 0, 0);
      }
      return true;
    }

    void AppendPoint(const sgl::geometry& point) {
      if (point.is_empty()) {
        return;
      }
      auto* to = Extend(width);
      const auto* from = point.get_vertex_array();
      memcpy(to, from, sizeof(sgl::vertex_xy));
      for (auto i = sizeof(sgl::vertex_xy); i < width; i += sizeof(double)) {
        memcpy(to + i, from + i, sizeof(double));
      }
    }

    void AppendVertices(const sgl::geometry& geom) {
      if (geom.is_empty()) {
        return;
      }
      if (geom.is_multi_part()) {
        sgl::visit_vertex_arrays(
          geom, [&](const sgl::geometry& point) { AppendPoint(point); });
        return;
      }
      const auto* from = geom.get_vertex_array();
      const auto joins =
        size != 0 && memcmp(rows.data() + size - width, from, width) == 0;
      const auto bytes = (geom.get_vertex_count() - joins) * width;
      memcpy(Extend(bytes), from + joins * width, bytes);
    }

    char* Extend(size_t bytes) {
      if (rows.size() < size + bytes) [[unlikely]] {
        rows.resize(2 * (size + bytes));
      }
      return rows.data() + std::exchange(size, size + bytes);
    }

    GeometryLocalState& lstate;
    Vector& result;
    irs::ScratchVector<char> rows;
    size_t size = 0;
    size_t width = 0;
    sgl::geometry line;
  };

  //------------------------------------------------------------------------------------------------------------------
  // Execute (LIST)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteList(DataChunk& args, ExpressionState& state,
                          Vector& result) {
    UnifiedVectorFormat format;
    ListVector::GetChild(args.data[0]).ToUnifiedFormat(format);
    const auto* blobs = UnifiedVectorFormat::GetData<string_t>(format);

    LineBuilder builder(GeometryLocalState::ResetAndGet(state), result);
    UnaryExecutor::Execute<list_entry_t, string_t>(
      args.data[0], result, args.size(), [&](const list_entry_t& entry) {
        return builder.Make<true>([&](auto&& append) {
          for (idx_t i = entry.offset; i < entry.offset + entry.length; i++) {
            const auto mapped_idx = format.sel->get_index(i);
            if (format.validity.RowIsValid(mapped_idx) &&
                !append(blobs[mapped_idx])) {
              return false;
            }
          }
          return true;
        });
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY, GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteBinary(DataChunk& args, ExpressionState& state,
                            Vector& result) {
    LineBuilder builder(GeometryLocalState::ResetAndGet(state), result);
    BinaryExecutor::Execute<string_t, string_t, string_t>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& start, const string_t& end) {
        return builder.Make<false>(
          [&](auto&& append) { return append(start) && append(end); });
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION_LIST = R"(
		Create a LINESTRING from the points of a list of POINT, MULTIPOINT and LINESTRING geometries, in their order

		Other geometries in the list are ignored. A list without any POINT, MULTIPOINT or LINESTRING gives NULL.
	)";
  static constexpr auto EXAMPLE_LIST = R"(
		SELECT ST_MakeLine([ST_Point(0, 0), ST_Point(1, 1)]);
		----
		LINESTRING(0 0, 1 1)
	)";

  static constexpr auto DESCRIPTION_BINARY = R"(
		Create a LINESTRING from the points of two POINT or LINESTRING geometries
	)";
  static constexpr auto EXAMPLE_BINARY = R"(
		SELECT ST_MakeLine(ST_Point(0, 0), ST_Point(1, 1));
		----
		LINESTRING(0 0, 1 1)
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_MakeLine", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geoms",
                               LogicalType::LIST(LogicalType::GEOMETRY()));
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteList);
          variant.CanThrowErrors();

          variant.SetDescription(DESCRIPTION_LIST);
          variant.SetExample(EXAMPLE_LIST);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("start", LogicalType::GEOMETRY());
          variant.AddParameter("end", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteBinary);
          variant.CanThrowErrors();

          variant.SetDescription(DESCRIPTION_BINARY);
          variant.SetExample(EXAMPLE_BINARY);
        });

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_MakePolygon
//======================================================================================================================

struct ST_MakePolygon {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (LINESTRING)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteFromShell(DataChunk& args, ExpressionState& state,
                               Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry shell;
        lstate.Deserialize(blob, shell);
        CheckShell(shell);

        sgl::geometry polygon(sgl::geometry_type::POLYGON, shell.has_z(),
                              shell.has_m());
        polygon.append_part(&shell);

        return lstate.Serialize(result, polygon);
      });
  }

  static void CheckShell(const sgl::geometry& shell) {
    if (shell.get_type() != sgl::geometry_type::LINESTRING) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_MakePolygon only accepts LINESTRING geometries"));
    }
    if (shell.get_vertex_count() < 4) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_MakePolygon shell requires at least 4 vertices"));
    }
    if (!sgl::linestring::is_closed_xy(shell)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_MakePolygon shell must be closed (first and "
                              "last vertex must be equal)"));
    }
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (LINESTRING, LIST)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteFromRings(DataChunk& args, ExpressionState& state,
                               Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    auto& child_vec = ListVector::GetChild(args.data[1]);

    UnifiedVectorFormat child_format;
    child_vec.ToUnifiedFormat(child_format);

    BinaryExecutor::Execute<string_t, list_entry_t, string_t>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& blob, const list_entry_t& hole_list) {
        // First, setup shell

        sgl::geometry shell;
        lstate.Deserialize(blob, shell);

        CheckShell(shell);
        // TODO: Support Z and M
        if (shell.has_z() || shell.has_m()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_MakePolygon from list does not support Z or M values"));
        }

        // Make a polygon!
        sgl::geometry polygon(sgl::geometry_type::POLYGON, false, false);

        // Append the shell
        polygon.append_part(&shell);

        // Now setup the rings
        const auto holes_offset = hole_list.offset;
        const auto holes_length = hole_list.length;

        for (idx_t hole_idx = 0; hole_idx < holes_length; hole_idx++) {
          const auto mapped_idx =
            child_format.sel->get_index(holes_offset + hole_idx);
          if (!child_format.validity.RowIsValid(mapped_idx)) {
            continue;
          }

          const auto& hole_blob =
            UnifiedVectorFormat::GetData<string_t>(child_format)[mapped_idx];

          // Allocate a new hole and deserialize into the memory
          auto hole = lstate.DeserializeToHeap(hole_blob);

          if (hole->get_type() != sgl::geometry_type::LINESTRING) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("ST_MakePolygon hole #", hole_idx + 1,
                                    " is not a LINESTRING geometry"));
          }
          if (hole->has_z() || hole->has_m()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("ST_MakePolygon hole #", hole_idx + 1,
                                    " has Z or M values"));
          }
          if (hole->get_vertex_count() < 4) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                            ERR_MSG("ST_MakePolygon hole #", hole_idx + 1,
                                    " requires at least 4 vertices"));
          }
          if (!sgl::linestring::is_closed_xy(*hole)) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
              ERR_MSG("ST_MakePolygon hole #", hole_idx + 1,
                      " must be closed (first and last vertex must be equal)"));
          }

          // Add the hole to the polygon
          polygon.append_part(hole);
        }

        // Now serialize the polygon
        return lstate.Serialize(result, polygon);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_MakePolygon", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("shell", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteFromShell);
          variant.CanThrowErrors();

          // TODO: Set example & docs
          variant.SetDescription("Create a POLYGON from a LINESTRING shell");
          variant.SetExample(
            "SELECT ST_MakePolygon(ST_LineString([ST_Point(0, 0), ST_Point(1, "
            "0), ST_Point(1, "
            "1), ST_Point(0, 0)]));");
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("shell", LogicalType::GEOMETRY());
          variant.AddParameter("holes",
                               LogicalType::LIST(LogicalType::GEOMETRY()));
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteFromRings);
          variant.CanThrowErrors();

          // TODO: Set example & docs
          variant.SetDescription(
            "Create a POLYGON from a LINESTRING shell and a list of LINESTRING "
            "holes");
          variant.SetExample(
            "SELECT ST_MakePolygon(ST_LineString([ST_Point(0, 0), ST_Point(1, "
            "0), ST_Point(1, "
            "1), ST_Point(0, 0)]), [ST_LineString([ST_Point(0.25, 0.25), "
            "ST_Point(0.75, 0.25), "
            "ST_Point(0.75, 0.75), ST_Point(0.25, 0.25)])]);");
        });

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_MakeBox2D
//======================================================================================================================

struct ST_MakeBox2D {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY, GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteBinary(DataChunk& args, ExpressionState&, Vector& result) {
    using GEOM_TYPE = PrimitiveType<string_t>;
    using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;
    constexpr auto kTypeError = "ST_MakeBox2D only accepts POINT geometries";

    GenericExecutor::ExecuteBinary<GEOM_TYPE, GEOM_TYPE, BOX_TYPE>(
      args.data[0], args.data[1], result, args.size(),
      [](const GEOM_TYPE& lhs,
         const GEOM_TYPE& rhs) -> std::optional<BOX_TYPE> {
        const auto a = ReadPoint(lhs.val, kTypeError);
        const auto b = ReadPoint(rhs.val, kTypeError);
        if (!a || !b) {
          return std::nullopt;
        }
        return BOX_TYPE{std::fmin(a->x, b->x), std::fmin(a->y, b->y),
                        std::fmax(a->x, b->x), std::fmax(a->y, b->y)};
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION_BINARY = R"(
		Create a BOX2D from two POINT geometries
	)";
  static constexpr auto EXAMPLE_BINARY = R"(
		SELECT ST_MakeBox2D(ST_Point(0, 0), ST_Point(1, 1));
		----
		BOX(0 0, 1 1)
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_MakeBox2D", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point1", LogicalType::GEOMETRY());
          variant.AddParameter("point2", LogicalType::GEOMETRY());
          variant.SetReturnType(GeoTypes::BOX_2D());

          variant.SetFunction(ExecuteBinary);
          variant.CanThrowErrors();

          variant.SetDescription(DESCRIPTION_BINARY);
          variant.SetExample(EXAMPLE_BINARY);
        });

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_Multi
//======================================================================================================================

struct ST_Multi {
  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);
    StringVector::AddHeapReference(result, args.data[0]);
    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);
        if (geom.is_multi_geom()) {
          return blob;
        }

        sgl::geometry multi(sgl::get_multi_type(geom.get_type()), geom.has_z(),
                            geom.has_m());
        if (!sgl::ops::is_empty(geom)) {
          multi.append_part(&geom);
        }
        return lstate.Serialize(result, multi);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Turns a single geometry into a multi geometry.

		If the geometry is already a multi geometry, it is returned as is.
	)";

  static constexpr auto EXAMPLE = R"(
		SELECT ST_Multi(ST_GeomFromText('POINT(1 2)'));
		----
		MULTIPOINT (1 2)

		SELECT ST_Multi(ST_GeomFromText('LINESTRING(1 1, 2 2)'));
		----
		MULTILINESTRING ((1 1, 2 2))

		SELECT ST_Multi(ST_GeomFromText('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))'));
		----
		MULTIPOLYGON (((0 0, 0 1, 1 1, 1 0, 0 0)))
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Multi", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_NGeometries / ST_NumGeometries
//======================================================================================================================

struct ST_NGeometries {
  //------------------------------------------------------------------------------------------------------------------
  // Execute
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, int32_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);
        const auto parts = geom.is_multi_geom()
                             ? static_cast<int32_t>(geom.get_part_count())
                             : 1;
        return sgl::ops::is_empty(geom) ? 0 : parts;
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the number of component geometries in a collection geometry.
	    If the input geometry is not a collection, this function returns 1. An empty geometry has 0, also a collection of empty geometries only.
	)";

  // TODO: add example
  static constexpr auto EXAMPLE = R"(

	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    // TODO: Maybe make a macro for the aliases
    for (auto& alias : {"ST_NumGeometries", "ST_NGeometries"}) {
      FunctionBuilder::RegisterScalar(
        loader, alias, [](ScalarFunctionBuilder& func) {
          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("geom", LogicalType::GEOMETRY());
            variant.SetReturnType(LogicalType::INTEGER);

            variant.SetInit(GeometryLocalState::Init);
            variant.SetFunction(Execute);
          });

          func.SetDescription(DESCRIPTION);
          func.SetExample(EXAMPLE);

          func.SetCategory("property");
        });
    }
  }
};

//======================================================================================================================
// ST_NumInteriorRings / ST_NInteriorRings
//======================================================================================================================

struct ST_NInteriorRings {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, int32_t>(
      args.data[0], result, args.size(),
      [&](const string_t& blob) -> std::optional<int32_t> {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (geom.get_type() != sgl::geometry_type::POLYGON) {
          return std::nullopt;
        }

        const auto n_rings = static_cast<int32_t>(geom.get_part_count());
        return n_rings == 0 ? 0 : n_rings - 1;
      });
  }

  //------------------------------------------------------------------------------
  // Execute (POLYGON_2D)
  //------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, PrimitiveType<int32_t>>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        const auto rings = static_cast<int32_t>(polygon.size());
        return rings == 0 ? rings : rings - 1;  // -1 for the exterior ring
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the number of interior rings of a polygon
	)";

  // TODO: add example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    // TODO: maybe make a macro for the aliases
    for (auto& alias : {"ST_NumInteriorRings", "ST_NInteriorRings"}) {
      FunctionBuilder::RegisterScalar(
        loader, alias, [](ScalarFunctionBuilder& func) {
          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("geom", LogicalType::GEOMETRY());
            variant.SetReturnType(LogicalType::INTEGER);

            variant.SetInit(GeometryLocalState::Init);
            variant.SetFunction(Execute);
          });

          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
            variant.SetReturnType(LogicalType::INTEGER);

            variant.SetFunction(ExecutePolygon);
          });

          func.SetDescription(DESCRIPTION);
          func.SetExample(EXAMPLE);

          func.SetCategory("property");
        });
    }
  }
};

//======================================================================================================================
// ST_NPoints
//======================================================================================================================

struct ST_NPoints {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (LINESTRING_2D)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLineString(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    GenericExecutor::ExecuteUnary<LineStringType<2>, PrimitiveType<idx_t>>(
      args.data[0], result, args.size(),
      [](const LineStringType<2>& line) { return line.size(); });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (POLYGON_2D)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, PrimitiveType<idx_t>>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        idx_t count = 0;
        for (const auto& ring : polygon.rings) {
          count += ring.length;
        }
        return count;
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, uint32_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);
        return sgl::ops::get_total_vertex_count(geom);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the number of vertices within a geometry
	)";

  // TODO: add example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_NPoints", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::UINTEGER);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", GeoTypes::POINT_2D());
          variant.SetReturnType(LogicalType::UBIGINT);
          variant.SetFunction(ExecuteConstant<PointType, idx_t(1)>);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalType::UBIGINT);
          variant.SetFunction(ExecuteLineString);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(LogicalType::UBIGINT);
          variant.SetFunction(ExecutePolygon);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::UBIGINT);
          variant.SetFunction(
            ExecuteConstant<
              StructTypeQuaternary<double, double, double, double>, idx_t(5)>);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_NumPoints
//======================================================================================================================

struct ST_NumPoints {
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, uint32_t>(
      args.data[0], result, args.size(),
      [&](const string_t& blob) -> std::optional<uint32_t> {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);
        if (geom.get_type() != sgl::geometry_type::LINESTRING) {
          return std::nullopt;
        }
        return geom.get_vertex_count();
      });
  }

  static constexpr auto DESCRIPTION = R"(
		Returns the number of vertices of a LINESTRING, and NULL for any other geometry
	)";

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_NumPoints", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::UINTEGER);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(LogicalType::UBIGINT);
          variant.SetFunction(ST_NPoints::ExecuteLineString);
        });

        func.SetDescription(DESCRIPTION);
        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Perimeter
//======================================================================================================================

struct ST_Perimeter {
  //------------------------------------------------------------------------------
  // Execute (POLYGON_2D)
  //------------------------------------------------------------------------------
  static void ExecutePolygon(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, PrimitiveType<double>>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        return sgl::get_polygon_perimeter(polygon);
      });
  }

  //------------------------------------------------------------------------------
  // Execute (BOX_2D)
  //------------------------------------------------------------------------------
  static void ExecuteBox(DataChunk& args, ExpressionState& state,
                         Vector& result) {
    using BOX_TYPE = StructTypeQuaternary<double, double, double, double>;
    using PERIMETER_TYPE = PrimitiveType<double>;

    GenericExecutor::ExecuteUnary<BOX_TYPE, PERIMETER_TYPE>(
      args.data[0], result, args.size(), [&](BOX_TYPE& box) {
        auto minx = box.a_val;
        auto miny = box.b_val;
        auto maxx = box.c_val;
        auto maxy = box.d_val;
        return 2 * (maxx - minx + maxy - miny);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, double>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);
        return sgl::ops::get_perimeter(geom);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the length of the perimeter of the geometry
	)";

  // TODO: Add example
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Perimeter", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetFunction(ExecutePolygon);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("box", GeoTypes::BOX_2D());
          variant.SetReturnType(LogicalType::DOUBLE);
          variant.SetFunction(ExecuteBox);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_Point
//======================================================================================================================

struct ST_Point {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (POINT_2D / POINT_3D / POINT_4D)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecutePoint(DataChunk& args, ExpressionState&, Vector& result) {
    auto& children = StructVector::GetEntries(result);
    for (idx_t i = 0; i < args.data.size(); i++) {
      args.data[i].Flatten();
      children[i].Reference(args.data[i]);
    }
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  template<std::same_as<double>... Ordinates>
  static void ExecuteGeometry(DataChunk& args, ExpressionState&,
                              Vector& result) {
    VariadicExecutor::Execute<string_t, Ordinates...>(
      args, result, [&](const Ordinates... ordinates) {
        const std::array vertex{ordinates...};
        sgl::geometry point(sgl::geometry_type::POINT, vertex.size() > 2,
                            vertex.size() > 3);
        point.set_vertex_array(vertex.data(), 1);
        return GeometryLocalState::Serialize(result, point);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Creates a GEOMETRY point
	)";

  static constexpr auto DESCRIPTION_MAKE_POINT = R"(
		Creates a GEOMETRY point from two, three (with Z) or four (with Z and M) floating point numbers.

		For geodetic coordinate systems, x is typically the longitude value and y is the latitude value.
	)";

  // TODO: example
  static constexpr auto EXAMPLE = "";

  // TODO: example
  static constexpr auto EXAMPLE_MAKE_POINT = R"(
	SELECT ST_AsText(ST_MakePoint(143.3, -24.2));
	----
	POINT (143.3 -24.2)
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(loader, "ST_Point",
                                    [](ScalarFunctionBuilder& func) {
                                      AddGeometryVariant<double, double>(func);

                                      func.SetDescription(DESCRIPTION);
                                      func.SetExample(EXAMPLE);

                                      func.SetCategory("construction");
                                    });
    FunctionBuilder::RegisterScalar(
      loader, "ST_MakePoint", [](ScalarFunctionBuilder& func) {
        AddGeometryVariant<double, double>(func);
        AddGeometryVariant<double, double, double>(func);
        AddGeometryVariant<double, double, double, double>(func);

        func.SetDescription(DESCRIPTION_MAKE_POINT);
        func.SetExample(EXAMPLE_MAKE_POINT);

        func.SetCategory("construction");
      });

    RegisterPoint(loader, "ST_Point2D", GeoTypes::POINT_2D(),
                  "Creates a POINT_2D");
    RegisterPoint(loader, "ST_Point3D", GeoTypes::POINT_3D(),
                  "Creates a POINT_3D");
    RegisterPoint(loader, "ST_Point4D", GeoTypes::POINT_4D(),
                  "Creates a POINT_4D");
  }

 private:
  template<typename... Ordinates>
  static void AddGeometryVariant(ScalarFunctionBuilder& func) {
    func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
      static constexpr const char* AXES[] = {"x", "y", "z", "m"};
      for (size_t i = 0; i < sizeof...(Ordinates); i++) {
        variant.AddParameter(AXES[i], LogicalType::DOUBLE);
      }
      variant.SetReturnType(LogicalType::GEOMETRY());
      variant.SetFunction(ExecuteGeometry<Ordinates...>);
    });
  }

  static void RegisterPoint(BuiltinFunctions& loader, const char* name,
                            const LogicalType& type, const char* description) {
    FunctionBuilder::RegisterScalar(
      loader, name, [&](ScalarFunctionBuilder& func) {
        func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
          for (const auto& [axis, axis_type] :
               StructType::GetChildTypes(type)) {
            variant.AddParameter(axis.c_str(), axis_type);
          }
          variant.SetReturnType(type);
          variant.SetFunction(ExecutePoint);
        });

        func.SetDescription(description);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_PointN
//======================================================================================================================

struct ST_PointN {
  static std::optional<int64_t> FindVertex(const int64_t index,
                                           const int64_t count) {
    if (index == 0 || std::abs(index) > count) {
      return std::nullopt;
    }
    return index < 0 ? count + index : index - 1;
  }

  static std::optional<string_t> GetPoint(GeometryLocalState& lstate,
                                          Vector& result, const string_t& blob,
                                          int32_t index) {
    // TODO: peek type without deserializing
    sgl::geometry geom;
    lstate.Deserialize(blob, geom);
    if (geom.get_type() != sgl::geometry_type::LINESTRING) {
      return std::nullopt;
    }
    const auto vertex = FindVertex(index, geom.get_vertex_count());
    if (!vertex) {
      return std::nullopt;
    }
    return SerializePoint(
      result, geom,
      geom.get_vertex_array() + *vertex * geom.get_vertex_width());
  }

  static std::optional<sgl::vertex_xy> GetPoint(const LineStringType<2>& line,
                                                int32_t index) {
    const auto vertex = FindVertex(index, line.size());
    return vertex ? std::optional(line[*vertex]) : std::nullopt;
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    BinaryExecutor::Execute<string_t, int32_t, string_t>(
      args.data[0], args.data[1], result, args.size(),
      [&](const string_t& blob, const int32_t index) {
        return GetPoint(lstate, result, blob, index);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (LINESTRING_2D)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLineString(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    GenericExecutor::ExecuteBinary<LineStringType<2>, PrimitiveType<int32_t>,
                                   PointType>(
      args.data[0], args.data[1], result, args.size(),
      [](const LineStringType<2>& line, const PrimitiveType<int32_t>& index) {
        return GetPoint(line, index.val);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Returns the n'th vertex from the input geometry as a point geometry
	)";

  // TODO: add example
  static constexpr auto EXAMPLe = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_PointN", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.AddParameter("index", LogicalType::INTEGER);
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("linestring", GeoTypes::LINESTRING_2D());
          variant.AddParameter("index", LogicalType::INTEGER);
          variant.SetReturnType(GeoTypes::POINT_2D());
          variant.SetFunction(ExecuteLineString);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLe);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_Points
//======================================================================================================================

struct ST_Points {
  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        // Deserialize the geometry
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        // Collect all vertices into a multipoint
        sgl::geometry mpoint;
        sgl::ops::collect_vertices(lstate.GetAllocator(), geom, mpoint);

        // Serialize the multipoint
        return lstate.Serialize(result, mpoint);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Collects all the vertices in the geometry into a MULTIPOINT
	)";

  static constexpr auto EXAMPLE = R"(
		SELECT ST_Points('LINESTRING(1 1, 2 2)'::GEOMETRY);
		----
		MULTIPOINT (1 1, 2 2)

		SELECT ST_Points('MULTIPOLYGON Z EMPTY'::GEOMETRY);
		----
		MULTIPOINT Z EMPTY
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_Points", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

//======================================================================================================================
// ST_QuadKey
//======================================================================================================================

struct ST_QuadKey {
  //------------------------------------------------------------------------------------------------------------------
  // Helpers
  //------------------------------------------------------------------------------------------------------------------
  static string_t GetQuadKey(Vector& result, double lon, double lat,
                             int32_t level) {
    if (level < 1 || level > 23) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_QuadKey: Level must be between 1 and 23"));
    }

    lat = std::max(-85.05112878, std::min(85.05112878, lat));
    lon = std::max(-180.0, std::min(180.0, lon));

    const auto lat_rad = lat * std::numbers::pi / 180.0;
    const auto x = static_cast<int32_t>((lon + 180.0) / 360.0 * (1 << level));
    const auto y = static_cast<int32_t>(
      (1.0 - std::log(std::tan(lat_rad) + 1.0 / std::cos(lat_rad)) /
               std::numbers::pi) /
      2.0 * (1 << level));

    char buffer[23];
    for (int i = level; i > 0; --i) {
      char digit = '0';
      const int32_t mask = 1 << (i - 1);
      if ((x & mask) != 0) {
        digit += 1;
      }
      if ((y & mask) != 0) {
        digit += 2;
      }
      buffer[level - i] = digit;
    }
    return StringVector::AddString(result, buffer, level);
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (GEOMETRY)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    auto& point_in = args.data[0];
    auto& level_in = args.data[1];

    BinaryExecutor::Execute<string_t, int32_t, string_t>(
      point_in, level_in, result, args.size(),
      [&](const string_t& blob, const int32_t level) {
        sgl::geometry point;
        lstate.Deserialize(blob, point);

        if (point.get_type() != sgl::geometry_type::POINT) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_QuadKey: Only POINT geometries are supported"));
        }

        if (point.is_empty()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_QuadKey: Empty geometries are not supported"));
        }

        const auto vertex = point.get_vertex_xy(0);
        return GetQuadKey(result, vertex.x, vertex.y, level);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Execute (LON/LAT)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLonLat(DataChunk& args, ExpressionState& state,
                            Vector& result) {
    TernaryExecutor::Execute<double, double, int32_t, string_t>(
      args.data[0], args.data[1], args.data[2], result,
      [&](const double lon, const double lat, const int32_t level) {
        return GetQuadKey(result, lon, lat, level);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Compute the [quadkey](https://learn.microsoft.com/en-us/bingmaps/articles/bing-maps-tile-system) for a given lon/lat point at a given level.
		Note that the parameter order is __longitude__, __latitude__.

		`level` has to be between 1 and 23, inclusive.

		The input coordinates will be clamped to the lon/lat bounds of the earth (longitude between -180 and 180, latitude between -85.05112878 and 85.05112878).

		The geometry overload throws an error if the input geometry is not a `POINT`
	)";

  static constexpr auto EXAMPLE = R"(
		SELECT ST_QuadKey(ST_Point(11.08, 49.45), 10);
		----
		1333203202
	)";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_QuadKey", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("longitude", LogicalType::DOUBLE);
          variant.AddParameter("latitude", LogicalType::DOUBLE);
          variant.AddParameter("level", LogicalType::INTEGER);
          variant.SetReturnType(LogicalType::VARCHAR);
          variant.SetFunction(ExecuteLonLat);
          variant.CanThrowErrors();
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("point", LogicalType::GEOMETRY());
          variant.AddParameter("level", LogicalType::INTEGER);
          variant.SetReturnType(LogicalType::VARCHAR);
          variant.SetFunction(ExecuteGeometry);
          variant.SetInit(GeometryLocalState::Init);
          variant.CanThrowErrors();
        });

        func.SetCategory("property");

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);
      });
  }
};

//======================================================================================================================
// ST_RemoveRepeatedPoints
//======================================================================================================================

struct ST_RemoveRepeatedPoints {
  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D
  //------------------------------------------------------------------------------------------------------------------
  template<typename IS_DISTINCT>
  struct DistinctVertices {
    sgl::vertex_columns<2> line;
    IS_DISTINCT is_distinct;

    size_t size() const { return line.size(); }

    size_t copy_to(const std::array<double*, 2>& target) const {
      if (size() < 3) {
        return line.copy_to(target);
      }
      size_t count = 0;
      const auto append = [&](const sgl::vertex_xy& vertex) {
        target[0][count] = vertex.x;
        target[1][count] = vertex.y;
        count++;
      };
      auto last = line[0];
      append(last);
      for (size_t i = 1; i < size(); i++) {
        const auto next = line[i];
        if (is_distinct(last, next)) {
          append(next);
          last = next;
        }
      }
      count = std::max<size_t>(count - 1, 1);
      append(line[size() - 1]);
      return count;
    }
  };

  static void ExecuteLineString(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    GenericExecutor::ExecuteUnary<LineStringType<2>, LineStringType<2>>(
      args.data[0], result, args.size(), [](const LineStringType<2>& line) {
        return DistinctVertices{
          line, [](const sgl::vertex_xy& last, const sgl::vertex_xy& next) {
            return next.x != last.x || next.y != last.y;
          }};
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D (With Tolerance)
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLineStringWithTolerance(DataChunk& args,
                                             ExpressionState& state,
                                             Vector& result) {
    GenericExecutor::ExecuteBinary<LineStringType<2>, PrimitiveType<double>,
                                   LineStringType<2>>(
      args.data[0], args.data[1], result, args.size(),
      [](const LineStringType<2>& line,
         const PrimitiveType<double>& tolerance) {
        const auto tolerance_sq = tolerance.val * tolerance.val;
        return DistinctVertices{
          line, [=](const sgl::vertex_xy& last, const sgl::vertex_xy& next) {
            return (next - last).norm_sq() > tolerance_sq;
          }};
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  static constexpr auto DESCRIPTION = R"(
		Remove repeated points from a LINESTRING.
	)";

  // TODO: example
  static constexpr auto EXAMPLE = R"()";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, "ST_RemoveRepeatedPoints", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(GeoTypes::LINESTRING_2D());

          variant.SetFunction(ExecuteLineString);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", GeoTypes::LINESTRING_2D());
          variant.AddParameter("tolerance", LogicalType::DOUBLE);
          variant.SetReturnType(GeoTypes::LINESTRING_2D());

          variant.SetFunction(ExecuteLineStringWithTolerance);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("construction");
      });
  }
};

template<typename IMPL>
struct LineEndFunctionBase {
  //------------------------------------------------------------------------------------------------------------------
  // GEOMETRY
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteGeometry(DataChunk& args, ExpressionState& state,
                              Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result, args.size(), [&](const string_t& blob) {
        return IMPL::GetPoint(lstate, result, blob);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // LINESTRING_2D
  //------------------------------------------------------------------------------------------------------------------
  static void ExecuteLineString(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    GenericExecutor::ExecuteUnary<LineStringType<2>, PointType>(
      args.data[0], result, args.size(), [](const LineStringType<2>& line) {
        return ST_PointN::GetPoint(line, IMPL::INDEX);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, IMPL::NAME, [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::GEOMETRY());
          variant.SetBind(GeoTypes::PropagateCRS);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(ExecuteGeometry);
        });

        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("line", GeoTypes::LINESTRING_2D());
          variant.SetReturnType(GeoTypes::POINT_2D());

          variant.SetFunction(ExecuteLineString);
        });

        func.SetDescription(IMPL::DESCRIPTION);

        func.SetCategory("property");
      });
  }
};

//======================================================================================================================
// ST_StartPoint
//======================================================================================================================

struct ST_StartPoint : LineEndFunctionBase<ST_StartPoint> {
  static constexpr auto NAME = "ST_StartPoint";
  static constexpr int32_t INDEX = 1;

  static constexpr auto DESCRIPTION = R"(
		Returns the first point of a geometry: of a line, of the shell of a polygon, or of the first part of a multi geometry or a collection.
	)";

  static std::optional<string_t> GetPoint(GeometryLocalState& lstate,
                                          Vector& result,
                                          const string_t& blob) {
    sgl::geometry geom;
    lstate.Deserialize(blob, geom);
    const auto* part = &geom;
    while (part->is_multi_part() && !part->is_empty()) {
      part = part->get_first_part();
    }
    if (part->is_empty()) {
      return std::nullopt;
    }
    return SerializePoint(result, *part, part->get_vertex_array());
  }
};

//======================================================================================================================
// ST_EndPoint
//======================================================================================================================

struct ST_EndPoint : LineEndFunctionBase<ST_EndPoint> {
  static constexpr auto NAME = "ST_EndPoint";
  static constexpr int32_t INDEX = -1;

  static constexpr auto DESCRIPTION = R"(
		Returns the end point of a LINESTRING.
	)";

  static std::optional<string_t> GetPoint(GeometryLocalState& lstate,
                                          Vector& result,
                                          const string_t& blob) {
    return ST_PointN::GetPoint(lstate, result, blob, INDEX);
  }
};

//======================================================================================================================
// ST_Within
//======================================================================================================================

struct ST_Within {
  //------------------------------------------------------------------------------------------------------------------
  // POINT_2D -> POLYGON_2D
  //------------------------------------------------------------------------------------------------------------------
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    GenericExecutor::ExecuteBinary<PointType, PolygonType<2>,
                                   PrimitiveType<bool>>(
      args.data[0], args.data[1], result, args.size(),
      [](const PointType& point, const PolygonType<2>& polygon) {
        return ST_Contains::Contains(polygon, point);
      });
  }

  //------------------------------------------------------------------------------------------------------------------
  // Documentation
  //------------------------------------------------------------------------------------------------------------------
  // TODO: add example
  static constexpr auto DESCRIPTION = "";
  static constexpr auto EXAMPLE = "";

  //------------------------------------------------------------------------------------------------------------------
  // Register
  //------------------------------------------------------------------------------------------------------------------
  static void Register(BuiltinFunctions& loader) {
    // ST_Within is the inverse of ST_Contains
    FunctionBuilder::RegisterScalar(
      loader, "ST_Within", [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom1", GeoTypes::POINT_2D());
          variant.AddParameter("geom2", GeoTypes::POLYGON_2D());
          variant.SetReturnType(LogicalType::BOOLEAN);

          variant.SetFunction(Execute);
        });

        func.SetDescription(DESCRIPTION);
        func.SetExample(EXAMPLE);

        func.SetCategory("relation");
      });
  }
};

enum class VertexOrdinate {
  X,
  Y,
  Z,
  M,
};

template<size_t FIELD>
void ReferenceField(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reference(StructVector::GetEntries(args.data[0])[FIELD]);
}

template<typename OP>
struct PointAccessFunctionBase {
  static size_t GetOrdinateOffset(const sgl::geometry& geom) {
    switch (OP::ORDINATE) {
      case VertexOrdinate::X:
        return 0;
      case VertexOrdinate::Y:
        return 1;
      case VertexOrdinate::Z:
        return 2;
      case VertexOrdinate::M:
        return geom.has_z() ? 3 : 2;
      default:
        return 0;
    }
  }

  static void Execute(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& lstate = GeometryLocalState::ResetAndGet(state);

    UnaryExecutor::Execute<string_t, double>(
      args.data[0], result, args.size(),
      [&](const string_t& blob) -> std::optional<double> {
        sgl::geometry geom;
        lstate.Deserialize(blob, geom);

        if (geom.get_type() != sgl::geometry_type::POINT) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG(OP::NAME, " only supports POINT geometries"));
        }

        if (geom.is_empty()) {
          return std::nullopt;
        }

        if (OP::ORDINATE == VertexOrdinate::Z && !geom.has_z()) {
          return std::nullopt;
        }

        if (OP::ORDINATE == VertexOrdinate::M && !geom.has_m()) {
          return std::nullopt;
        }

        const auto vertex_data = geom.get_vertex_array();
        const auto offset = GetOrdinateOffset(geom);

        double res = 0.0;
        memcpy(&res, vertex_data + offset * sizeof(double), sizeof(double));
        return res;
      });
  }

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, OP::NAME, [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetInit(GeometryLocalState::Init);
          variant.SetFunction(Execute);
          variant.CanThrowErrors();

          variant.SetDescription(OP::DESCRIPTION);
          variant.SetExample(OP::EXAMPLE);
        });
        func.SetCategory("property");
      });

    if constexpr (OP::ORDINATE == VertexOrdinate::X ||
                  OP::ORDINATE == VertexOrdinate::Y) {
      FunctionBuilder::RegisterScalar(
        loader, OP::NAME, [](ScalarFunctionBuilder& func) {
          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("point", GeoTypes::POINT_2D());
            variant.SetReturnType(LogicalType::DOUBLE);

            variant.SetFunction(
              ReferenceField<static_cast<size_t>(OP::ORDINATE)>);

            variant.SetDescription(OP::DESCRIPTION);
            variant.SetExample(OP::EXAMPLE);
          });
          func.SetCategory("property");
        });
    }
  }
};

template<typename OP>
struct VertexAggFunctionBase {
  static std::optional<double> GetBound(const double min, const double max) {
    if (!(min <= max)) {
      return std::nullopt;
    }
    return OP::IS_MIN ? min : max;
  }

  static void Execute(DataChunk& args, ExpressionState&, Vector& result) {
    UnaryExecutor::Execute<string_t, double>(
      args.data[0], result, args.size(), [](const string_t& blob) {
        auto extent = GeometryExtent::Empty();
        const auto vertices =
          Geometry::GetExtent(blob, extent, NanOrdinate::MISSING);
        switch (OP::ORDINATE) {
          case VertexOrdinate::X:
            return GetBound(extent.x_min, extent.x_max);
          case VertexOrdinate::Y:
            return GetBound(extent.y_min, extent.y_max);
          case VertexOrdinate::Z:
            return vertices != 0 && !HasZ(GetVertexType(blob))
                     ? std::optional(0.0)
                     : GetBound(extent.z_min, extent.z_max);
          case VertexOrdinate::M:
            return GetBound(extent.m_min, extent.m_max);
        }
      });
  }

  static std::optional<double> Aggregate(
    const sgl::vertex_columns<2>& vertices) {
    const absl::Span<const double> ordinates(
      vertices.axes[static_cast<size_t>(OP::ORDINATE)], vertices.size());
    constexpr auto kEmpty =
      OP::IS_MIN ? GeometryExtent::EMPTY_MIN : GeometryExtent::EMPTY_MAX;
    auto bound = kEmpty;
    for (const auto ordinate : ordinates) {
      bound =
        OP::IS_MIN ? std::min(bound, ordinate) : std::max(bound, ordinate);
    }
    if (bound == kEmpty && absl::c_all_of(ordinates, [](const double ordinate) {
          return std::isnan(ordinate);
        })) {
      return std::nullopt;
    }
    return bound;
  }

  static void ExecuteLineString(DataChunk& args, ExpressionState&,
                                Vector& result) {
    GenericExecutor::ExecuteUnary<LineStringType<2>, PrimitiveType<double>>(
      args.data[0], result, args.size(),
      [](const LineStringType<2>& line) { return Aggregate(line); });
  }

  static void ExecutePolygon(DataChunk& args, ExpressionState&,
                             Vector& result) {
    GenericExecutor::ExecuteUnary<PolygonType<2>, PrimitiveType<double>>(
      args.data[0], result, args.size(), [](const PolygonType<2>& polygon) {
        // We only have to check the outer shell
        return polygon.size() == 0 ? std::nullopt : Aggregate(polygon[0]);
      });
  }

  static void Register(BuiltinFunctions& loader) {
    FunctionBuilder::RegisterScalar(
      loader, OP::NAME, [](ScalarFunctionBuilder& func) {
        func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
          variant.AddParameter("geom", LogicalType::GEOMETRY());
          variant.SetReturnType(LogicalType::DOUBLE);

          variant.SetFunction(Execute);
        });

        // These are only defined for X/Y variants
        if constexpr (OP::ORDINATE == VertexOrdinate::X ||
                      OP::ORDINATE == VertexOrdinate::Y) {
          static constexpr auto AXIS = static_cast<size_t>(OP::ORDINATE);

          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("point", GeoTypes::POINT_2D());
            variant.SetReturnType(LogicalType::DOUBLE);

            variant.SetFunction(ReferenceField<AXIS>);
          });

          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("line", GeoTypes::LINESTRING_2D());
            variant.SetReturnType(LogicalType::DOUBLE);

            variant.SetFunction(ExecuteLineString);
          });

          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("polygon", GeoTypes::POLYGON_2D());
            variant.SetReturnType(LogicalType::DOUBLE);

            variant.SetFunction(ExecutePolygon);
          });

          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("box", GeoTypes::BOX_2D());
            variant.SetReturnType(LogicalType::DOUBLE);

            variant.SetFunction(ReferenceField<(OP::IS_MIN ? 0 : 2) + AXIS>);
          });

          func.AddVariant([](ScalarFunctionVariantBuilder& variant) {
            variant.AddParameter("box", GeoTypes::BOX_2DF());
            variant.SetReturnType(LogicalType::FLOAT);

            variant.SetFunction(ReferenceField<(OP::IS_MIN ? 0 : 2) + AXIS>);
          });
        }

        func.SetDescription(OP::DESCRIPTION);
        func.SetExample(OP::EXAMPLE);

        func.SetCategory("property");
      });
  }
};

struct ST_X : PointAccessFunctionBase<ST_X> {
  static constexpr auto NAME = "ST_X";
  static constexpr auto DESCRIPTION =
    "Returns the X coordinate of a point geometry";
  static constexpr auto EXAMPLE = "SELECT ST_X(ST_Point(1, 2))";
  static constexpr auto ORDINATE = VertexOrdinate::X;
};

struct ST_XMax : VertexAggFunctionBase<ST_XMax> {
  static auto constexpr NAME = "ST_XMax";
  static auto constexpr DESCRIPTION =
    "Returns the maximum X coordinate of a geometry";
  static auto constexpr EXAMPLE = "SELECT ST_XMax(ST_Point(1, 2))";
  static auto constexpr ORDINATE = VertexOrdinate::X;
  static auto constexpr IS_MIN = false;
};

struct ST_XMin : VertexAggFunctionBase<ST_XMin> {
  static constexpr auto NAME = "ST_XMin";
  static constexpr auto DESCRIPTION =
    "Returns the minimum X coordinate of a geometry";
  static constexpr auto EXAMPLE = "SELECT ST_XMin(ST_Point(1, 2))";
  static constexpr auto ORDINATE = VertexOrdinate::X;
  static constexpr auto IS_MIN = true;
};

struct ST_Y : PointAccessFunctionBase<ST_Y> {
  static constexpr auto NAME = "ST_Y";
  static constexpr auto DESCRIPTION =
    "Returns the Y coordinate of a point geometry";
  static constexpr auto EXAMPLE = "SELECT ST_Y(ST_Point(1, 2))";
  static constexpr auto ORDINATE = VertexOrdinate::Y;
};

struct ST_YMax : VertexAggFunctionBase<ST_YMax> {
  static constexpr auto NAME = "ST_YMax";
  static constexpr auto DESCRIPTION =
    "Returns the maximum Y coordinate of a geometry";
  static constexpr auto EXAMPLE = "SELECT ST_YMax(ST_Point(1, 2))";
  static constexpr auto ORDINATE = VertexOrdinate::Y;
  static constexpr auto IS_MIN = false;
};

struct ST_YMin : VertexAggFunctionBase<ST_YMin> {
  static constexpr auto NAME = "ST_YMin";
  static constexpr auto DESCRIPTION =
    "Returns the minimum Y coordinate of a geometry";
  static constexpr auto EXAMPLE = "SELECT ST_YMin(ST_Point(1, 2))";
  static constexpr auto ORDINATE = VertexOrdinate::Y;
  static constexpr auto IS_MIN = true;
};

struct ST_Z : PointAccessFunctionBase<ST_Z> {
  static constexpr auto NAME = "ST_Z";
  static constexpr auto DESCRIPTION =
    "Returns the Z coordinate of a point geometry";
  static constexpr auto EXAMPLE = "SELECT ST_Z(ST_Point(1, 2, 3))";
  static constexpr auto ORDINATE = VertexOrdinate::Z;
};

struct ST_ZMax : VertexAggFunctionBase<ST_ZMax> {
  static auto constexpr NAME = "ST_ZMax";
  static auto constexpr DESCRIPTION =
    "Returns the maximum Z coordinate of a geometry";
  static auto constexpr EXAMPLE = "SELECT ST_ZMax(ST_Point(1, 2, 3))";
  static auto constexpr ORDINATE = VertexOrdinate::Z;
  static auto constexpr IS_MIN = false;
};

struct ST_ZMin : VertexAggFunctionBase<ST_ZMin> {
  static constexpr auto NAME = "ST_ZMin";
  static constexpr auto DESCRIPTION =
    "Returns the minimum Z coordinate of a geometry";
  static constexpr auto EXAMPLE = "SELECT ST_ZMin(ST_Point(1, 2, 3))";
  static constexpr auto ORDINATE = VertexOrdinate::Z;
  static constexpr auto IS_MIN = true;
};

struct ST_M : PointAccessFunctionBase<ST_M> {
  static constexpr auto NAME = "ST_M";
  static constexpr auto DESCRIPTION =
    "Returns the M coordinate of a point geometry";
  static constexpr auto EXAMPLE = "SELECT ST_M(ST_Point(1, 2, 3, 4))";
  static constexpr auto ORDINATE = VertexOrdinate::M;
};

struct ST_MMax : VertexAggFunctionBase<ST_MMax> {
  static constexpr auto NAME = "ST_MMax";
  static constexpr auto DESCRIPTION =
    "Returns the maximum M coordinate of a geometry";
  static constexpr auto EXAMPLE = "SELECT ST_MMax(ST_Point(1, 2, 3, 4))";
  static constexpr auto ORDINATE = VertexOrdinate::M;
  static constexpr auto IS_MIN = false;
};

struct ST_MMin : VertexAggFunctionBase<ST_MMin> {
  static constexpr auto NAME = "ST_MMin";
  static constexpr auto DESCRIPTION =
    "Returns the minimum M coordinate of a geometry";
  static constexpr auto EXAMPLE = "SELECT ST_MMin(ST_Point(1, 2, 3, 4))";
  static constexpr auto ORDINATE = VertexOrdinate::M;
  static constexpr auto IS_MIN = true;
};

}  // namespace

// Helper to access the constant distance from the bind data
bool ST_DWithinHelper::TryGetConstDistance(
  const std::unique_ptr<FunctionData>& bind_data, double& result) {
  if (bind_data) {
    const auto& data = downCast<ST_DistanceWithin::BindData>(*bind_data);
    if (data.is_constant) {
      result = data.distance;
      return true;
    }
  }
  return false;
}

// ######################################################################################################################
//  Register
// ######################################################################################################################

void RegisterSpatialScalarFunctions(BuiltinFunctions& loader) {
  ST_Affine::Register(loader);
  ST_Area::Register(loader);
  ST_AsText::Register(loader);
  // ST_AsWKB::Register(loader);
  ST_AsHEXWKB::Register(loader);
  ST_AsSVG::Register(loader);
  ST_Azimuth::Register(loader);
  ST_Centroid::Register(loader);
  ST_Collect::Register(loader);
  ST_CollectionExtract::Register(loader);
  ST_Contains::Register(loader);
  ST_Dimension::Register(loader);
  ST_Distance::Register(loader);
  ST_DistanceWithin::Register(loader);
  ST_Dump::Register(loader);
  ST_EndPoint::Register(loader);
  ST_Expand::Register(loader);
  ST_Extent::Register(loader);
  ST_Extent_Approx::Register(loader);
  // Op_IntersectApprox::Register(loader);
  ST_ExteriorRing::Register(loader);
  ST_FlipCoordinates::Register(loader);
  ST_Reverse::Register(loader);
  ST_Force2D::Register(loader);
  ST_Force3DZ::Register(loader);
  ST_Force3DM::Register(loader);
  ST_Force4D::Register(loader);
  ST_GeometryType::Register(loader);
  ST_GeomFromHEXWKB::Register(loader);
  ST_GeomFromText::Register(loader);
  ST_GeomFromWKB::Register(loader);
  ST_HasZ::Register(loader);
  ST_HasM::Register(loader);
  ST_LineInterpolatePoint::Register(loader);
  ST_LineInterpolatePoints::Register(loader);
  ST_LineLocatePoint::Register(loader);
  ST_LineSubstring::Register(loader);
  ST_LocateAlong::Register(loader);
  ST_LocateBetween::Register(loader);
  ST_ZMFlag::Register(loader);
  ST_Distance_Sphere::Register(loader);
  ST_Hilbert::Register(loader);
  ST_InteriorRingN::Register(loader);
  ST_InterpolatePoint::Register(loader);
  ST_Intersects::Register(loader);
  ST_IsClosed::Register(loader);
  ST_IsEmpty::Register(loader);
  ST_Length::Register(loader);
  ST_MakeEnvelope::Register(loader);
  ST_MakeLine::Register(loader);
  ST_MakePolygon::Register(loader);
  ST_MakeBox2D::Register(loader);
  ST_Multi::Register(loader);
  ST_NGeometries::Register(loader);
  ST_NInteriorRings::Register(loader);
  ST_NPoints::Register(loader);
  ST_NumPoints::Register(loader);
  ST_Perimeter::Register(loader);
  ST_Point::Register(loader);
  ST_PointN::Register(loader);
  ST_Points::Register(loader);
  ST_QuadKey::Register(loader);
  ST_RemoveRepeatedPoints::Register(loader);
  ST_StartPoint::Register(loader);
  ST_Within::Register(loader);
  ST_X::Register(loader);
  ST_XMax::Register(loader);
  ST_XMin::Register(loader);
  ST_Y::Register(loader);
  ST_YMax::Register(loader);
  ST_YMin::Register(loader);
  ST_Z::Register(loader);
  ST_ZMax::Register(loader);
  ST_ZMin::Register(loader);
  ST_M::Register(loader);
  ST_MMax::Register(loader);
  ST_MMin::Register(loader);
}

}  // namespace duckdb
