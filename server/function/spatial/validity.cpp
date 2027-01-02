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

#include "iresearch/utils/geo/validity.hpp"

#include <absl/strings/str_format.h>

#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::Flaw;
using irs::geo::FlawAt;
using irs::geo::GeometryRow;
using irs::geo::ShapeWriter;
using irs::geo::Validity;

constexpr bool AllowsInverted(int32_t flags) noexcept {
  return (flags & 1) != 0;
}

void IsValid(DataChunk& args, ExpressionState&, Vector& result) {
  Validity validity;
  Evaluate<bool, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t flags) {
      return validity.IsValid(row, AllowsInverted(flags));
    });
}

void IsValidReason(DataChunk& args, ExpressionState&, Vector& result) {
  Validity validity;
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t flags) {
      const auto flaw = validity.FindFlaw(row, AllowsInverted(flags));
      return heap.AddString(
        flaw ? absl::StrFormat("%s[%.15g %.15g]",
                               magic_enum::enum_name(flaw->flaw), flaw->at.x,
                               flaw->at.y)
             : std::string{"Valid Geometry"});
    });
}

void IsValidDetail(DataChunk& args, ExpressionState&, Vector& result) {
  using Detail = irs::geo::Fields<bool, string_t, string_t>;
  ShapeWriter writer{
    StringVector::GetStringHeap(StructVector::GetEntries(result)[2])};
  Validity validity;
  Evaluate<Detail, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t flags) -> Detail {
      const auto flaw = validity.FindFlaw(row, AllowsInverted(flags));
      if (!flaw) {
        return {{true, std::nullopt, std::nullopt}};
      }
      return {{false, string_t{magic_enum::enum_name(flaw->flaw)},
               writer.Point(flaw->at)}};
    });
}

void IsSimple(DataChunk& args, ExpressionState&, Vector& result) {
  Validity validity;
  Evaluate<bool, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row) { return validity.IsSimple(row); });
}

class FirstLine {
 public:
  void Begin(GeometryShape, uint32_t) noexcept {}
  void Part(const irs::geo::Vertices& vertices) noexcept {
    is_empty = vertices.size() == 0 || vertices.IsEmpty(0);
    is_closed = !is_empty && vertices.X(0) == vertices.X(vertices.size() - 1) &&
                vertices.Y(0) == vertices.Y(vertices.size() - 1);
  }
  void End() noexcept {}

  bool is_empty = true;
  bool is_closed = false;
};

void IsRing(DataChunk& args, ExpressionState&, Vector& result) {
  Validity validity;
  Evaluate<bool, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [&](const GeometryRow& row) {
      FirstLine line;
      row.Read(line);
      if (row.Shape().type != GeometryType::LINESTRING && !line.is_empty) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_IsRing takes only lines"));
      }
      return line.is_closed && validity.IsSimple(row);
    });
}

}  // namespace

ScalarFunction StIsvalidFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom(), Integer("flags", 0)},
                         LogicalType::BOOLEAN, IsValid);
}

ScalarFunction StIsvalidreasonFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom(), Integer("flags", 0)},
                         LogicalType::VARCHAR, IsValidReason);
}

ScalarFunction StIsvaliddetailFun::GetFunction() {
  return MakeGeoFunction(
    kPlaneAxes, {Geom(), Integer("flags", 0)},
    LogicalType::STRUCT({{"valid", LogicalType::BOOLEAN},
                         {"reason", LogicalType::VARCHAR},
                         {"location", LogicalType::GEOMETRY()}}),
    IsValidDetail);
}

ScalarFunction StIssimpleFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::BOOLEAN, IsSimple);
}

ScalarFunction StIsringFun::GetFunction() {
  return MakeGeoFunction(kPlaneAxes, {Geom()}, LogicalType::BOOLEAN, IsRing);
}

}  // namespace duckdb
