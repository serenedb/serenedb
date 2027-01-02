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

template<Measure M>
ScalarFunction OnPlaneOnly() {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::DOUBLE, OnPlane<M>,
                         {.never_fails = true});
}

template<Measure M>
ScalarFunctionSet OfBoth() {
  return Overloads({
    OnPlaneOnly<M>(),
    MakeGeoFunction(kPlaneAxes, {Geog(), UseSpheroid()}, LogicalType::DOUBLE,
                    OnGlobe<M>, {.bind = GlobeData::Bind, .never_fails = true}),
  });
}

template<Measure M>
ScalarFunction InSpaceOnly() {
  return MakeGeoFunction(kSpaceAxes, {Geom()}, LogicalType::DOUBLE, InSpace<M>,
                         {.never_fails = true});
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
  return InSpaceOnly<Measure::Length>();
}

ScalarFunction St3dperimeterFun::GetFunction() {
  return InSpaceOnly<Measure::Perimeter>();
}

}  // namespace duckdb
