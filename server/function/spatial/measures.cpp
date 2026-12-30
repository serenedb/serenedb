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

#include "iresearch/utils/geo/measures.hpp"

#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Measure;

template<Measure M>
void OnPlane(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::MeasureOnPlane(M, args.data[0], args.size(), result);
}

template<Measure M>
void InSpace(DataChunk& args, ExpressionState&, Vector& result) {
  irs::geo::MeasureInSpace(M, args.data[0], args.size(), result);
}

template<Measure M>
void OnGlobe(DataChunk& args, ExpressionState& state, Vector& result) {
  irs::geo::MeasureOnGlobe(M, GlobeData::Get(state).OfSpheroid(),
                           ArgumentsOf(args), args.size(), result);
}

ScalarFunction OfGeometry(scalar_function_t execute, VertexType axes) {
  return ReadsOnly(
    GeometryAxes::Of(axes),
    NeverFailing(MakeGeoFunction(
      std::array<GeoParameter, 1>{{{"geom", LogicalType::GEOMETRY()}}},
      LogicalType::DOUBLE, execute)));
}

template<Measure M>
ScalarFunction OnPlaneOnly() {
  return OfGeometry(OnPlane<M>, VertexType::XY);
}

template<Measure M>
ScalarFunctionSet OfBoth() {
  ScalarFunctionSet set;
  set.AddFunction(OnPlaneOnly<M>());
  set.AddFunction(ReadsOnly(
    kPlaneAxes, NeverFailing(MakeGeoFunction(
                  std::array<GeoParameter, 2>{
                    {{"geog", LogicalType::GEOGRAPHY()}, UseSpheroid()}},
                  LogicalType::DOUBLE, OnGlobe<M>, GlobeData::Bind))));
  return set;
}

}  // namespace

ScalarFunctionSet StAreaFun::GetFunctions() { return OfBoth<Measure::Area>(); }

ScalarFunctionSet StLengthFun::GetFunctions() {
  return OfBoth<Measure::Length>();
}

ScalarFunctionSet StPerimeterFun::GetFunctions() {
  return OfBoth<Measure::Perimeter>();
}

ScalarFunction StLength2dFun::GetFunction() {
  return OnPlaneOnly<Measure::Length>();
}

ScalarFunction StPerimeter2dFun::GetFunction() {
  return OnPlaneOnly<Measure::Perimeter>();
}

ScalarFunction St3dlengthFun::GetFunction() {
  return OfGeometry(InSpace<Measure::Length>, VertexType::XYZ);
}

ScalarFunction St3dperimeterFun::GetFunction() {
  return OfGeometry(InSpace<Measure::Perimeter>, VertexType::XYZ);
}

}  // namespace duckdb
