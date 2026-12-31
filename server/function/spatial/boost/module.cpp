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

#include "server/function/spatial/boost/module.hpp"

#include <absl/container/inlined_vector.h>

#include <optional>
#include <type_traits>
#include <utility>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/spatial/boost/geometry.hpp"
#include "server/function/spatial/boost/ops.hpp"
#include "server/function/spatial/boost/serde.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/util/function_builder.hpp"
#include "server/function/spatial/util/geometry_predicate_stats.hpp"

//======================================================================================================================
// This module replaces the GEOS one. GEOS is LGPL-2.1; Boost.Geometry is
// BSL-1.0 and already vendored.
//
// Twenty-one functions the GEOS module used to register are NOT registered
// here. Anyone reaching for one of them should find the reason in this list
// rather than in a "function does not exist" error.
//
// No Boost.Geometry equivalent, and each is a substantial algorithm in its own
// right:
//
//   ST_MakeValid                GEOS builds it on OverlayNG. bg::correct only
//   fixes ring orientation and closure,
//                               which is a different and much weaker operation.
//   ST_Node                     Needs a noder: segment intersection plus
//   snap-rounding. ST_Polygonize               Needs noding, then ring
//   formation and hole assignment. ST_BuildArea                Sits on top of
//   Polygonize. ST_LineMerge                Graph merge over linework.
//   Self-contained, just unwritten. ST_SimplifyPreserveTopology Douglas-Peucker
//   plus a validity check per candidate removal. ST_ConcaveHull Delaunay based;
//   Boost.Geometry has no triangulation. ST_ReducePrecision Snap-rounding
//   without collapsing topology. ST_MaximumInscribedCircle   Branch-and-bound
//   over a distance field. ST_VoronoiDiagram           Boost.Polygon has a
//   Voronoi builder, but on integer coordinates, so it needs
//                               scaling, snapping and clipping to an envelope.
//   ST_MinimumRotatedRectangle  Rotating calipers over bg::convex_hull. Small;
//   just unwritten.
//
// GEOS 3.12's coverage API, which has no counterpart anywhere else:
//
//   ST_CoverageClean, ST_CoverageInvalidEdges(_Agg), ST_CoverageSimplify(_Agg),
//   ST_CoverageUnion(_Agg)
//
// Needs a robust polygon clipper rather than a geometry engine:
//
//   ST_AsMVTGeom                Clipping to a tile box must emit valid
//   polygons. Mapbox wagyu (BSL-1.0) is the
//                               intended route -- it is what ClickHouse uses
//                               for the same job. ST_AsMVT itself is
//                               unaffected: it lives in the MVT module and
//                               never used GEOS.
//
// Dropped as redundant rather than unimplementable:
//
//   ST_Distance_GEOS, ST_DWithin_GEOS   The sgl module already implements
//   ST_Distance and ST_DWithin over GEOMETRY.
//                                       Keeping a _GEOS-suffixed alias for a
//                                       build with no GEOS in it would lie.
//======================================================================================================================

namespace duckdb {
namespace {

BoostGeometry Deserialize(const string_t& blob) {
  return BoostSerde::Deserialize(blob.GetData(), blob.GetSize());
}

template<BoostGeometry (*Parse)(const string_t&)>
class LastParsed {
 public:
  const BoostGeometry& operator()(const string_t& blob) {
    const auto* data = blob.IsInlined() ? nullptr : blob.GetData();
    if (!data || data != _data) {
      _geom = Parse(blob);
      _data = data;
    }
    return _geom;
  }

 private:
  const char* _data = nullptr;
  BoostGeometry _geom;
};

template<BoostPredicate PRED>
void ExecutePredicate(DataChunk& args, ExpressionState& state, Vector& result) {
  LastParsed<Deserialize> lhs;
  LastParsed<Deserialize> rhs;
  BinaryExecutor::Execute<string_t, string_t, bool>(
    args.data[0], args.data[1], result, args.size(),
    [&](const string_t& lhs_blob, const string_t& rhs_blob) {
      const auto& lhs_geom = lhs(lhs_blob);
      return EvalPredicate(PRED, lhs_geom, rhs(rhs_blob));
    });
}

template<BoostPredicate PRED>
constexpr bool IsSymmetricPredicate() {
  return PRED == BoostPredicate::INTERSECTS ||
         PRED == BoostPredicate::DISJOINT || PRED == BoostPredicate::TOUCHES ||
         PRED == BoostPredicate::CROSSES || PRED == BoostPredicate::OVERLAPS ||
         PRED == BoostPredicate::EQUALS;
}

template<BoostPredicate PRED>
std::unique_ptr<FunctionData> BindPredicate(BindScalarFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return BindGeometryPredicateOperands<IsSymmetricPredicate<PRED>()>(input);
}

template<BoostPredicate PRED, GeometryPredicateBBox... PRUNE>
void RegisterPredicate(BuiltinFunctions& loader, const char* name,
                       const char* description) {
  FunctionBuilder::RegisterScalar(
    loader, name, [&](ScalarFunctionBuilder& func) {
      func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
        variant.AddParameter("geom1", LogicalType::GEOMETRY());
        variant.AddParameter("geom2", LogicalType::GEOMETRY());
        variant.SetReturnType(LogicalType::BOOLEAN);

        variant.SetBind(BindPredicate<PRED>);
        variant.SetFunction(ExecutePredicate<PRED>);
        (variant.SetFilterPrune(GeometryPredicatePruneCallback<PRUNE>), ...);
        variant.CanThrowErrors();
      });

      func.SetDescription(description);
      func.SetCategory("relation");
    });
}

string_t Serialize(Vector& result, const BoostGeometry& geom) {
  const auto size = BoostSerde::GetRequiredSize(geom);
  auto blob = StringVector::EmptyString(result, size);
  BoostSerde::Serialize(geom, blob.GetDataWriteable(), size);
  blob.Finalize();
  return blob;
}

void RequireValidAreas(const BoostGeometry& geom) {
  for (const auto& part : geom.Parts()) {
    boost::variant2::visit(
      [](const auto& g) {
        using G = std::decay_t<decltype(g)>;
        if constexpr (std::is_same_v<G, BoostPolygon> ||
                      std::is_same_v<G, BoostMultiPolygon>) {
          if (!bg::is_empty(g) && !bg::is_valid(g)) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
              ERR_MSG("Input polygon is not valid (ST_IsValid returns false)"));
          }
        }
      },
      part);
  }
}

BoostGeometry DeserializeOverlayInput(const string_t& blob) {
  auto geom = Deserialize(blob);
  RequireValidAreas(geom);
  return geom;
}

template<BoostOverlay OP>
void ExecuteOverlay(DataChunk& args, ExpressionState& state, Vector& result) {
  LastParsed<DeserializeOverlayInput> lhs;
  LastParsed<DeserializeOverlayInput> rhs;
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const string_t& lhs_blob, const string_t& rhs_blob) {
      const auto& lhs_geom = lhs(lhs_blob);
      return Serialize(result, Overlay(OP, lhs_geom, rhs(rhs_blob)));
    });
}

enum class OnEmpty : uint8_t {
  Input,
  EmptyPoint,
  EmptyPolygon,
};

template<OnEmpty Answer, typename Func>
string_t SerializeAnswer(Vector& result, const string_t& blob, Func&& func) {
  const auto geom = Deserialize(blob);
  if (!geom.IsEmpty()) {
    return Serialize(result, func(geom));
  }
  if constexpr (Answer == OnEmpty::Input) {
    return Serialize(result, geom);
  } else if constexpr (Answer == OnEmpty::EmptyPoint) {
    return Serialize(result, BoostGeometry(EmptyPart<BoostPoint>()));
  } else {
    return Serialize(result, BoostGeometry(EmptyPart<BoostPolygon>()));
  }
}

template<BoostGeometry (*FUNC)(const BoostGeometry&, const BoostGeometry&)>
void ExecuteBinaryGeometryEmptyAsNull(DataChunk& args, ExpressionState& state,
                                      Vector& result) {
  LastParsed<Deserialize> lhs;
  LastParsed<Deserialize> rhs;
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const string_t& lhs_blob,
        const string_t& rhs_blob) -> std::optional<string_t> {
      const auto& lhs_geom = lhs(lhs_blob);
      const auto& rhs_geom = rhs(rhs_blob);
      if (lhs_geom.IsEmpty() || rhs_geom.IsEmpty()) {
        return {};
      }
      return Serialize(result, FUNC(lhs_geom, rhs_geom));
    });
}

template<BoostGeometry (*FUNC)(const BoostGeometry&)>
void ExecuteUnaryGeometryCollectionAsNull(DataChunk& args,
                                          ExpressionState& state,
                                          Vector& result) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, args.size(),
    [&](const string_t& blob) -> std::optional<string_t> {
      const auto geom = Deserialize(blob);
      if (geom.IsCollection()) {
        return {};
      }
      return Serialize(result, FUNC(geom));
    });
}

template<BoostGeometry (*Func)(const BoostGeometry&), OnEmpty Answer>
void ExecuteUnaryGeometry(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, args.size(), [&](const string_t& blob) {
      return SerializeAnswer<Answer>(result, blob, Func);
    });
}

template<bool (*Func)(const BoostGeometry&), bool AnswerForEmpty>
void ExecuteUnaryBool(DataChunk& args, ExpressionState& state, Vector& result) {
  UnaryExecutor::Execute<string_t, bool>(
    args.data[0], result, args.size(), [&](const string_t& blob) {
      const auto geom = Deserialize(blob);
      return geom.IsEmpty() ? AnswerForEmpty : Func(geom);
    });
}

void ExecuteBuffer(DataChunk& args, ExpressionState& state, Vector& result) {
  BinaryExecutor::Execute<string_t, double, string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const string_t& blob, const double distance) {
      return SerializeAnswer<OnEmpty::EmptyPolygon>(
        result, blob,
        [&](const BoostGeometry& geom) { return Buffer(geom, distance, 8); });
    });
}

void ExecuteBufferSegments(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  TernaryExecutor::Execute<string_t, double, int32_t, string_t>(
    args.data[0], args.data[1], args.data[2], result,
    [&](const string_t& blob, const double distance, const int32_t segments) {
      return SerializeAnswer<OnEmpty::EmptyPolygon>(
        result, blob, [&](const BoostGeometry& geom) {
          return Buffer(geom, distance, segments);
        });
    });
}

void ExecuteSimplify(DataChunk& args, ExpressionState& state, Vector& result) {
  BinaryExecutor::Execute<string_t, double, string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const string_t& blob, const double tolerance) {
      return SerializeAnswer<OnEmpty::Input>(
        result, blob,
        [&](const BoostGeometry& geom) { return Simplify(geom, tolerance); });
    });
}

void RegisterBinaryGeometry(BuiltinFunctions& loader, const char* name,
                            const scalar_function_t fn,
                            const char* description) {
  FunctionBuilder::RegisterScalar(
    loader, name, [&](ScalarFunctionBuilder& func) {
      func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
        variant.AddParameter("geom1", LogicalType::GEOMETRY());
        variant.AddParameter("geom2", LogicalType::GEOMETRY());
        variant.SetReturnType(LogicalType::GEOMETRY());
        variant.SetBind(GeoTypes::PropagateCRS);
        variant.SetFunction(fn);
        variant.CanThrowErrors();
      });
      func.SetDescription(description);
      func.SetCategory("construction");
    });
}

void RegisterUnaryGeometry(BuiltinFunctions& loader, const char* name,
                           const scalar_function_t fn,
                           const char* description) {
  FunctionBuilder::RegisterScalar(
    loader, name, [&](ScalarFunctionBuilder& func) {
      func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
        variant.AddParameter("geom", LogicalType::GEOMETRY());
        variant.SetReturnType(LogicalType::GEOMETRY());
        variant.SetBind(GeoTypes::PropagateCRS);
        variant.SetFunction(fn);
        variant.CanThrowErrors();
      });
      func.SetDescription(description);
      func.SetCategory("construction");
    });
}

template<BoostOverlay Op, bool Balanced>
struct BoostUnaryAggFunction {
  using Levels = absl::InlinedVector<std::optional<BoostGeometry>, 1>;
  struct State {
    std::conditional_t<Balanced, Levels, BoostGeometry>* geom;
  };

  static void Initialize(State& state) { state.geom = nullptr; }

  static void Add(State& state, auto&& value, size_t level = 0) {
    if constexpr (Balanced) {
      if (!state.geom) {
        state.geom = new Levels;
      }
      auto& levels = *state.geom;
      if (level >= levels.size()) {
        levels.resize(level + 1);
      }
      auto& slot = levels[level];
      if (slot) {
        auto merged = Overlay(Op, *slot, value);
        slot.reset();
        Add(state, std::move(merged), level + 1);
      } else {
        slot.emplace(std::forward<decltype(value)>(value));
      }
    } else if (state.geom) {
      *state.geom = Overlay(Op, *state.geom, value);
    } else {
      state.geom = new BoostGeometry(std::forward<decltype(value)>(value));
    }
  }

  template<typename S, typename>
  static void Combine(const S& source, S& target, AggregateInputData& input) {
    if (!source.geom) {
      return;
    }
    const auto add = [&](BoostGeometry& geom, size_t level) {
      if (input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE &&
          !input.combine_multiplicities) {
        Add(target, std::move(geom), level);
      } else {
        Add(target, geom, level);
      }
    };
    if constexpr (Balanced) {
      auto& levels = *source.geom;
      for (size_t i = 0; i < levels.size(); ++i) {
        if (levels[i]) {
          add(*levels[i], i);
        }
      }
    } else {
      add(*source.geom, 0);
    }
  }

  template<typename Input, typename S, typename>
  static void Operation(S& state, const Input& input, AggregateUnaryInput&) {
    Add(state, DeserializeOverlayInput(input));
  }

  template<typename Input, typename S, typename Aggregate>
  static void ConstantOperation(S& state, const Input& input,
                                AggregateUnaryInput& data, idx_t) {
    Operation<Input, S, Aggregate>(state, input, data);
  }

  template<typename T, typename S>
  static void Finalize(S& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.geom) {
      finalize_data.ReturnNull();
    } else if constexpr (Balanced) {
      const BoostGeometry* result = nullptr;
      std::optional<BoostGeometry> merged;
      for (const auto& part : *state.geom) {
        if (part) {
          result =
            result ? &merged.emplace(Overlay(Op, *part, *result)) : &*part;
        }
      }
      target = Serialize(finalize_data.result, *result);
    } else {
      target = Serialize(finalize_data.result, *state.geom);
    }
  }

  template<typename S>
  static void Destroy(S& state, AggregateInputData&) {
    delete state.geom;
    state.geom = nullptr;
  }

  static bool IgnoreNull() { return true; }
};

template<BoostOverlay Op, bool Balanced = false>
void RegisterGeometryAggregate(BuiltinFunctions& loader, const char* name,
                               const char* description) {
  using Agg = BoostUnaryAggFunction<Op, Balanced>;
  auto agg = AggregateFunction::UnaryAggregate<typename Agg::State, string_t,
                                               string_t, Agg>(
    LogicalType::GEOMETRY(), LogicalType::GEOMETRY());
  agg.SetBindCallback(GeoTypes::PropagateCRS);

  FunctionBuilder::RegisterAggregate(loader, name,
                                     [&](AggregateFunctionBuilder& func) {
                                       func.SetFunction(agg);
                                       func.CanThrowErrors();
                                       func.SetDescription(description);
                                       func.SetCategory("construction");
                                     });
}

void RegisterUnaryBool(BuiltinFunctions& loader, const char* name,
                       const scalar_function_t fn, const char* description) {
  FunctionBuilder::RegisterScalar(
    loader, name, [&](ScalarFunctionBuilder& func) {
      func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
        variant.AddParameter("geom", LogicalType::GEOMETRY());
        variant.SetReturnType(LogicalType::BOOLEAN);
        variant.SetFunction(fn);
        variant.CanThrowErrors();
      });
      func.SetDescription(description);
      func.SetCategory("property");
    });
}

}  // namespace

void RegisterBoostModule(BuiltinFunctions& loader) {
  using PR = BoostPredicate;
  using BB = GeometryPredicateBBox;

  RegisterPredicate<PR::INTERSECTS, BB::INTERSECTS>(
    loader, "ST_Intersects",
    "Returns true if the geometries share any portion of space");
  RegisterPredicate<PR::DISJOINT>(
    loader, "ST_Disjoint",
    "Returns true if the geometries share no portion of space");
  RegisterPredicate<PR::CONTAINS, BB::ARG0_COVERS_ARG1>(
    loader, "ST_Contains",
    "Returns true if the first geometry contains the second geometry");
  RegisterPredicate<PR::WITHIN, BB::ARG1_COVERS_ARG0>(
    loader, "ST_Within",
    "Returns true if the first geometry is within the second geometry");
  RegisterPredicate<PR::COVERS, BB::ARG0_COVERS_ARG1>(
    loader, "ST_Covers",
    "Returns true if every point of the second geometry lies in the first "
    "geometry");
  RegisterPredicate<PR::COVERED_BY, BB::ARG1_COVERS_ARG0>(
    loader, "ST_CoveredBy",
    "Returns true if every point of the first geometry lies in the second "
    "geometry");
  RegisterPredicate<PR::TOUCHES, BB::INTERSECTS>(
    loader, "ST_Touches",
    "Returns true if the geometries meet only along their boundaries");
  RegisterPredicate<PR::CROSSES, BB::INTERSECTS>(
    loader, "ST_Crosses", "Returns true if the geometries cross each other");
  RegisterPredicate<PR::OVERLAPS, BB::INTERSECTS>(
    loader, "ST_Overlaps",
    "Returns true if the geometries share interior space without either "
    "containing the other");
  RegisterPredicate<PR::EQUALS, BB::EQUALS>(
    loader, "ST_Equals", "Returns true if the geometries cover the same space");
  RegisterPredicate<PR::CONTAINS_PROPERLY, BB::ARG0_COVERS_ARG1>(
    loader, "ST_ContainsProperly",
    "Returns true if the second geometry lies in the interior of the first "
    "geometry, touching no part of its "
    "boundary");
  RegisterPredicate<PR::WITHIN_PROPERLY, BB::ARG1_COVERS_ARG0>(
    loader, "ST_WithinProperly",
    "Returns true if the first geometry lies in the interior of the second "
    "geometry, touching no part of its "
    "boundary");

  RegisterBinaryGeometry(loader, "ST_Intersection",
                         ExecuteOverlay<BoostOverlay::INTERSECTION>,
                         "Returns the shared portion of the two geometries");
  RegisterBinaryGeometry(loader, "ST_Union",
                         ExecuteOverlay<BoostOverlay::UNION>,
                         "Returns the combined area of the two geometries");
  RegisterBinaryGeometry(
    loader, "ST_Difference", ExecuteOverlay<BoostOverlay::DIFFERENCE>,
    "Returns the part of the first geometry that the second does not cover");
  RegisterBinaryGeometry(
    loader, "ST_SymDifference", ExecuteOverlay<BoostOverlay::SYM_DIFFERENCE>,
    "Returns the parts of both geometries that the other does not cover");
  RegisterBinaryGeometry(
    loader, "ST_ClosestPoint", ExecuteBinaryGeometryEmptyAsNull<ClosestPoint>,
    "Returns the point on the first geometry closest to the second");
  RegisterBinaryGeometry(
    loader, "ST_ShortestLine", ExecuteBinaryGeometryEmptyAsNull<ShortestLine>,
    "Returns the shortest line between the two geometries");

  RegisterUnaryGeometry(
    loader, "ST_ConvexHull", ExecuteUnaryGeometry<ConvexHull, OnEmpty::Input>,
    "Returns the smallest convex polygon enclosing the geometry");
  RegisterUnaryGeometry(loader, "ST_Envelope",
                        ExecuteUnaryGeometry<Envelope, OnEmpty::Input>,
                        "Returns the bounding rectangle of the geometry");
  RegisterUnaryGeometry(
    loader, "ST_PointOnSurface",
    ExecuteUnaryGeometry<PointOnSurface, OnEmpty::EmptyPoint>,
    "Returns a point guaranteed to lie on the geometry");
  RegisterUnaryGeometry(loader, "ST_Boundary",
                        ExecuteUnaryGeometryCollectionAsNull<Boundary>,
                        "Returns the boundary of the geometry");
  RegisterUnaryGeometry(
    loader, "ST_Normalize", ExecuteUnaryGeometry<Normalize, OnEmpty::Input>,
    "Returns the geometry with its rings in canonical orientation");
  RegisterUnaryGeometry(
    loader, "ST_RemoveRepeatedPoints",
    ExecuteUnaryGeometry<RemoveRepeatedPoints, OnEmpty::Input>,
    "Returns the geometry with consecutive duplicate vertices removed");

  RegisterUnaryBool(loader, "ST_IsValid", ExecuteUnaryBool<IsValid, true>,
                    "Returns true if the geometry is well formed");
  RegisterUnaryBool(loader, "ST_IsSimple", ExecuteUnaryBool<IsSimple, true>,
                    "Returns true if the geometry does not intersect itself");
  RegisterUnaryBool(
    loader, "ST_IsRing", ExecuteUnaryBool<IsRing, false>,
    "Returns true if the geometry is a closed and simple linestring");

  FunctionBuilder::RegisterScalar(
    loader, "ST_Buffer", [&](ScalarFunctionBuilder& func) {
      func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
        variant.AddParameter("geom", LogicalType::GEOMETRY());
        variant.AddParameter("distance", LogicalType::DOUBLE);
        variant.SetReturnType(LogicalType::GEOMETRY());
        variant.SetBind(GeoTypes::PropagateCRS);
        variant.SetFunction(ExecuteBuffer);
        variant.CanThrowErrors();
      });
      func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
        variant.AddParameter("geom", LogicalType::GEOMETRY());
        variant.AddParameter("distance", LogicalType::DOUBLE);
        variant.AddParameter("num_triangles", LogicalType::INTEGER);
        variant.SetReturnType(LogicalType::GEOMETRY());
        variant.SetBind(GeoTypes::PropagateCRS);
        variant.SetFunction(ExecuteBufferSegments);
        variant.CanThrowErrors();
      });
      func.SetDescription(
        "Returns a geometry covering everything within the given distance of "
        "the input");
      func.SetCategory("construction");
    });

  FunctionBuilder::RegisterScalar(
    loader, "ST_Simplify", [&](ScalarFunctionBuilder& func) {
      func.AddVariant([&](ScalarFunctionVariantBuilder& variant) {
        variant.AddParameter("geom", LogicalType::GEOMETRY());
        variant.AddParameter("tolerance", LogicalType::DOUBLE);
        variant.SetReturnType(LogicalType::GEOMETRY());
        variant.SetBind(GeoTypes::PropagateCRS);
        variant.SetFunction(ExecuteSimplify);
        variant.CanThrowErrors();
      });
      func.SetDescription(
        "Returns a simplified version of the geometry, keeping vertices beyond "
        "the tolerance");
      func.SetCategory("construction");
    });

  RegisterGeometryAggregate<BoostOverlay::UNION, true>(
    loader, "ST_Union_Agg", "Computes the union of a set of input geometries");
  RegisterGeometryAggregate<BoostOverlay::UNION>(
    loader, "ST_MemUnion_Agg",
    "Computes the union of a set of input geometries, merging them one at a "
    "time rather than all at once");
  RegisterGeometryAggregate<BoostOverlay::INTERSECTION>(
    loader, "ST_Intersection_Agg",
    "Computes the intersection of a set of input geometries");
}

}  // namespace duckdb
