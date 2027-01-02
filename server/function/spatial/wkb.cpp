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

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>

#include <cstring>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/options.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::ShapeWriter;
using enum GeometryType;

class BigEndian {
 public:
  explicit BigEndian(char* wkb) noexcept : _at{wkb} {}

  void Shape() {
    StackDepth::Check();
    *_at++ = 0;
    const WKBTypeCode code{Swap()};
    if (code.has_srid) {
      Swap();
    }
    const auto width = GetDimensions(code.GetVertexType());
    switch (code.GetType()) {
      case POINT:
        Numbers(width);
        break;
      case LINESTRING:
        Numbers(uint64_t{width} * Swap());
        break;
      case POLYGON:
        for (auto rings = Swap(); rings != 0; --rings) {
          Numbers(uint64_t{width} * Swap());
        }
        break;
      default:
        for (auto parts = Swap(); parts != 0; --parts) {
          Shape();
        }
    }
  }

 private:
  uint32_t Swap() noexcept {
    const auto value = absl::little_endian::Load32(_at);
    absl::big_endian::Store32(_at, value);
    _at += sizeof(value);
    return value;
  }

  void Numbers(uint64_t count) noexcept {
    for (; count != 0; --count) {
      absl::big_endian::Store64(_at, absl::little_endian::Load64(_at));
      _at += sizeof(uint64_t);
    }
  }

  char* _at;
};

template<typename Write>
void WriteWkb(DataChunk& args, Vector& result, std::string_view function,
              Write&& write) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  auto is_big_endian = OncePerValue<string_t>([&](const string_t& order) {
    return OneOf<bool>(function, "byte_order", order.AsView(),
                       {{"NDR", false}, {"XDR", true}});
  });
  Evaluate<string_t, GeometryRow, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, const string_t& order) {
      const auto blob = row.Blob();
      if (!blob) {
        row.Read(writer);
      }
      const auto written =
        write(blob ? *blob : string_t{writer.View()}, is_big_endian(order));
      writer.Clear();
      return written;
    });
}

void AsWkb(DataChunk& args, ExpressionState&, Vector& result) {
  const auto& order = args.data[1];
  if (order.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      !ConstantVector::IsNull(order) &&
      absl::EqualsIgnoreCase(ConstantVector::GetData<string_t>(order)->AsView(),
                             "NDR")) {
    result.Reinterpret(args.data[0]);
    return;
  }
  auto& heap = StringVector::GetStringHeap(result);
  WriteWkb(args, result, "ST_AsBinary",
           [&](const string_t& wkb, bool big_endian) {
             auto copy = heap.CopyBlob(wkb);
             if (big_endian) {
               BigEndian{copy.GetDataWriteable()}.Shape();
               copy.Finalize();
             }
             return copy;
           });
}

void AsEwkb(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  const auto srid = GeoType::GetSrid(args.data[0].GetType());
  WriteWkb(
    args, result, "ST_AsEWKB", [&](const string_t& wkb, bool big_endian) {
      auto extended = heap.EmptyString(Geometry::ExtendedSize(wkb, srid));
      Geometry::WriteExtended(wkb, srid, extended.GetDataWriteable());
      if (big_endian) {
        BigEndian{extended.GetDataWriteable()}.Shape();
      }
      extended.Finalize();
      return extended;
    });
}

void AsHexEwkb(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  const auto srid = GeoType::GetSrid(args.data[0].GetType());
  irs::ScratchVector<char> extended;
  WriteWkb(args, result, "ST_AsHEXEWKB",
           [&](const string_t& wkb, bool big_endian) {
             extended.resize(Geometry::ExtendedSize(wkb, srid));
             Geometry::WriteExtended(wkb, srid, extended.data());
             if (big_endian) {
               BigEndian{extended.data()}.Shape();
             }
             auto hex = heap.EmptyString(2 * extended.size());
             absl::BytesToHexStringInternal<true>(
               reinterpret_cast<const unsigned char*>(extended.data()),
               hex.GetDataWriteable(), extended.size());
             hex.Finalize();
             return hex;
           });
}

template<GeometryType Wanted>
void FromWkb(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const string_t& wkb) -> std::optional<string_t> {
      string_t geometry;
      Geometry::FromBinary(wkb, geometry, heap, /*strict=*/true);
      if (Wanted != INVALID && Geometry::GetType(geometry).first != Wanted) {
        return std::nullopt;
      }
      return geometry;
    });
}

void GeographyFromWkb(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, string_t>(
    ArgumentsOf(args), args.size(), result, [&](const string_t& wkb) {
      RequireLonLat(wkb);
      string_t geometry;
      Geometry::FromBinary(wkb, geometry, heap, /*strict=*/true);
      return irs::geo::OntoGlobe(geometry, heap);
    });
}

std::unique_ptr<BaseStatistics> StatisticsOfWkb(
  ClientContext&, FunctionStatisticsInput& input) {
  constexpr auto kHeader = WKBTypeCode::HEADER_SIZE;
  const auto& blobs = input.child_stats[0];
  auto result = GeometryStats::CreateUnknown(input.expr.GetReturnType());
  result.CopyValidity(blobs);
  if (!StringStats::HasMinMax(blobs)) {
    return result.ToUnique();
  }
  const auto min = StringStats::Min(blobs);
  const auto max = StringStats::Max(blobs);
  if (min.size() < kHeader || max.size() < kHeader ||
      memcmp(min.data(), max.data(), kHeader) != 0) {
    return result.ToUnique();
  }
  const WKBTypeCode code{min[0] == 1
                           ? absl::little_endian::Load32(min.data() + 1)
                           : absl::big_endian::Load32(min.data() + 1)};
  if (!code.HasValidType() || !code.HasValidVertexType()) {
    return result.ToUnique();
  }
  const auto type = code.GetType();
  const auto vertex = code.GetVertexType();
  const auto body =
    type == POINT ? GetDimensions(vertex) * sizeof(double) : sizeof(uint32_t);
  const auto shortest = StringStats::MinStringLength(blobs);
  if (!shortest.IsValid() || shortest.GetIndex() < kHeader + body) {
    return result.ToUnique();
  }
  auto& types = GeometryStats::GetTypes(result);
  types = GeometryTypeSet::Empty();
  types.Add(type, vertex);
  return result.ToUnique();
}

void Srid(DataChunk& args, ExpressionState&, Vector& result) {
  const auto srid = GeoType::GetSrid(args.data[0].GetType());
  Evaluate<int32_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow&) { return static_cast<int32_t>(srid); });
}

void SetSrid(DataChunk& args, ExpressionState&, Vector& result) {
  result.Reinterpret(args.data[0]);
}

ScalarFunctionSet WithByteOrder(const LogicalType& result,
                                scalar_function_t execute) {
  return ForEachGeoType([&](const LogicalType& type) {
    return MakeGeoFunction(
      kAllAxes, {{"geom", type}, Text("byte_order", "NDR")}, result, execute);
  });
}

template<GeometryType Wanted>
ScalarFunction ShapeOfWkb(std::vector<GeoParameter> parameters,
                          bind_scalar_function_t bind) {
  return MakeGeoFunction(
    kNoAxes, std::move(parameters), LogicalType::GEOMETRY(), FromWkb<Wanted>,
    {.bind = bind,
     .statistics = Wanted == INVALID ? StatisticsOfWkb : nullptr});
}

template<GeometryType Wanted>
ScalarFunctionSet ShapeOfWkb() {
  const GeoParameter wkb{"wkb", LogicalType::BLOB};
  return Overloads({
    ShapeOfWkb<Wanted>({wkb}, BindSridOfInput),
    ShapeOfWkb<Wanted>({wkb, Integer("srid")}, BindSrid),
  });
}

}  // namespace

ScalarFunctionSet StAswkbFun::GetFunctions() {
  return WithByteOrder(LogicalType::BLOB, AsWkb);
}

ScalarFunctionSet StAsewkbFun::GetFunctions() {
  return WithByteOrder(LogicalType::BLOB, AsEwkb);
}

ScalarFunctionSet StAshexewkbFun::GetFunctions() {
  return WithByteOrder(LogicalType::VARCHAR, AsHexEwkb);
}

ScalarFunctionSet StGeomfromwkbFun::GetFunctions() {
  return ShapeOfWkb<INVALID>();
}

ScalarFunction StGeomfromewkbFun::GetFunction() {
  return ShapeOfWkb<INVALID>({{"ewkb", LogicalType::BLOB}}, BindSridOfInput);
}

ScalarFunction StGeogfromwkbFun::GetFunction() {
  return MakeGeoFunction(
    kNoAxes, {{"wkb", LogicalType::BLOB}}, LogicalType::GEOGRAPHY(),
    GeographyFromWkb, {.bind = BindSridOfInput, .statistics = StatisticsOfWkb});
}

ScalarFunctionSet StPointfromwkbFun::GetFunctions() {
  return ShapeOfWkb<POINT>();
}

ScalarFunctionSet StLinefromwkbFun::GetFunctions() {
  return ShapeOfWkb<LINESTRING>();
}

ScalarFunctionSet StPolygonfromwkbFun::GetFunctions() {
  return ShapeOfWkb<POLYGON>();
}

ScalarFunctionSet StMpointfromwkbFun::GetFunctions() {
  return ShapeOfWkb<MULTIPOINT>();
}

ScalarFunctionSet StMlinefromwkbFun::GetFunctions() {
  return ShapeOfWkb<MULTILINESTRING>();
}

ScalarFunctionSet StMpolyfromwkbFun::GetFunctions() {
  return ShapeOfWkb<MULTIPOLYGON>();
}

ScalarFunctionSet StGeomcollfromwkbFun::GetFunctions() {
  return ShapeOfWkb<GEOMETRYCOLLECTION>();
}

ScalarFunctionSet StSridFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(kNoAxes, {{"geom", type}}, LogicalType::INTEGER,
                           Srid, {.never_fails = true});
  });
}

ScalarFunctionSet StSetsridFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(kAllAxes, {{"geom", type}, Integer("srid")}, type,
                           SetSrid, {.bind = BindSrid, .never_fails = true});
  });
}

}  // namespace duckdb
