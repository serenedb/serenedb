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

#include <array>
#include <optional>
#include <string>

#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;

void TypeOfTypmod(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<string_t, int32_t>(
    ArgumentsOf(args), args.size(), result, [&](int32_t typmod) {
      const auto shape = GeoType::ShapeOfTypmod(typmod);
      return StringVector::AddString(result, GeoType::ShapeName(shape));
    });
}

void SridOfTypmod(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<int32_t, int32_t>(
    ArgumentsOf(args), args.size(), result, [](int32_t typmod) {
      return static_cast<int32_t>(GeoType::SridOfTypmod(typmod));
    });
}

void DimensionsOfTypmod(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<int32_t, int32_t>(ArgumentsOf(args), args.size(), result,
                             [](int32_t typmod) -> std::optional<int32_t> {
                               if (typmod < 0) {
                                 return std::nullopt;
                               }
                               return static_cast<int32_t>(GetDimensions(
                                 GeoType::ShapeOfTypmod(typmod).vertex));
                             });
}

ScalarFunction OfTypmod(LogicalType result, scalar_function_t execute) {
  return MakeGeoFunction(kNoAxes, {Integer("typmod")}, std::move(result),
                         execute);
}

}  // namespace

ScalarFunction PostgisTypmodTypeFun::GetFunction() {
  return OfTypmod(LogicalType::VARCHAR, TypeOfTypmod);
}

ScalarFunction PostgisTypmodSridFun::GetFunction() {
  return OfTypmod(LogicalType::INTEGER, SridOfTypmod);
}

ScalarFunction PostgisTypmodDimsFun::GetFunction() {
  return OfTypmod(LogicalType::INTEGER, DimensionsOfTypmod);
}

}  // namespace duckdb
