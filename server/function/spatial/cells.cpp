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

#include <algorithm>
#include <array>
#include <cmath>
#include <numbers>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/hilbert.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/types/geometric.hpp"

namespace duckdb {
namespace {

using irs::geo::Box;
using irs::geo::Box2d;
using irs::geo::BoxOf;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Point;
using irs::geo::RangesOf;
using irs::geo::ShapeWriter;

using More = std::vector<GeoParameter>;

constexpr std::string_view kGeoHashDigits = "0123456789bcdefghjkmnpqrstuvwxyz";
constexpr int32_t kDigitBits = 5;
constexpr int32_t kLongestGeoHash = 20;

class HashCell {
 public:
  bool Holds(const Box& box) const noexcept {
    const auto axis = Axis();
    const auto middle = Middle();
    return Low(box, axis) > middle || High(box, axis) < middle;
  }

  bool Halve(double value) noexcept {
    const bool upper = value >= Middle();
    Halve(upper);
    return upper;
  }

  void Halve(bool upper) noexcept {
    const auto axis = Axis();
    (upper ? _low : _high)[axis] = Middle();
    ++_depth;
  }

  size_t Axis() const noexcept { return _depth % 2; }

  Box Area() const noexcept {
    return {{_low[0], _low[1]}, {_high[0], _high[1]}};
  }

 private:
  static double Low(const Box& box, size_t axis) noexcept {
    return axis == 0 ? box.low.x : box.low.y;
  }
  static double High(const Box& box, size_t axis) noexcept {
    return axis == 0 ? box.high.x : box.high.y;
  }
  double Middle() const noexcept { return (_low[Axis()] + _high[Axis()]) / 2; }

  std::array<double, 2> _low{-180, -90};
  std::array<double, 2> _high{180, 90};
  uint32_t _depth = 0;
};

int32_t DigitsOf(const Box& box) noexcept {
  if (box.low == box.high) {
    return kLongestGeoHash;
  }
  HashCell cell;
  int32_t bits = 0;
  while (bits != kLongestGeoHash * kDigitBits && cell.Holds(box)) {
    cell.Halve(cell.Axis() == 0 ? box.low.x : box.low.y);
    ++bits;
  }
  return bits / kDigitBits;
}

void GeoHash(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  std::string text;
  const auto write = [&](const GeometryRow& row,
                         int32_t digits) -> std::optional<string_t> {
    const auto bounds = BoxOf(RangesOf<2>(row));
    if (!bounds) {
      return std::nullopt;
    }
    const Box box{{bounds->low[0], bounds->low[1]},
                  {bounds->high[0], bounds->high[1]}};
    if (!Box{{-180, -90}, {180, 90}}.Covers(box)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_GeoHash takes only longitudes and latitudes"));
    }
    if (digits <= 0) {
      digits = DigitsOf(box);
    }
    const auto x = (box.low.x + box.high.x) / 2;
    const auto y = (box.low.y + box.high.y) / 2;
    text.clear();
    HashCell cell;
    for (int32_t at = 0; at != digits; ++at) {
      size_t digit = 0;
      for (int32_t bit = 0; bit != kDigitBits; ++bit) {
        digit = 2 * digit + cell.Halve(cell.Axis() == 0 ? x : y);
      }
      text.push_back(kGeoHashDigits[digit]);
    }
    return heap.AddString(text);
  };
  Evaluate<string_t, GeometryRow, int32_t>(ArgumentsOf(args), args.size(),
                                           result, write);
}

Box CellOf(const string_t& hash, int32_t digits) {
  const auto text = hash.AsView();
  const auto used =
    digits < 0 ? text.size() : std::min<size_t>(digits, text.size());
  HashCell cell;
  for (size_t at = 0; at != used; ++at) {
    const auto digit = kGeoHashDigits.find(absl::ascii_tolower(text[at]));
    if (digit == std::string_view::npos) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG("'", text, "' is not a GeoHash"));
    }
    for (auto bit = kDigitBits; bit-- > 0;) {
      cell.Halve((digit >> bit) % 2 != 0);
    }
  }
  return cell.Area();
}

template<typename Result, typename Write>
void FromGeoHash(DataChunk& args, Vector& result, Write&& write) {
  Evaluate<Result, string_t, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const string_t& hash, int32_t digits) {
      return write(CellOf(hash, digits));
    });
}

void PolygonOfGeoHash(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  FromGeoHash<string_t>(
    args, result, [&](const Box& cell) { return writer.Rectangle(cell); });
}

void PointOfGeoHash(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  FromGeoHash<string_t>(args, result, [&](const Box& cell) {
    return writer.Point(
      {(cell.low.x + cell.high.x) / 2, (cell.low.y + cell.high.y) / 2});
  });
}

void BoxOfGeoHash(DataChunk& args, ExpressionState&, Vector& result) {
  FromGeoHash<Box2d>(args, result, [](const Box& cell) {
    return Box2d{.low = {cell.low.x, cell.low.y},
                 .high = {cell.high.x, cell.high.y}};
  });
}

string_t QuadKeyOf(double longitude, double latitude, int32_t level,
                   StringHeap& heap) {
  constexpr int32_t kLevels = 23;
  constexpr double kMercatorEdge = 85.05112878;
  if (level < 1 || level > kLevels) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ST_QuadKey: the level is between 1 and ", kLevels));
  }
  const auto x = (std::clamp(longitude, -180.0, 180.0) + 180) / 360;
  const auto angle = std::clamp(latitude, -kMercatorEdge, kMercatorEdge) *
                     std::numbers::pi / 180;
  const auto y = (1 - std::asinh(std::tan(angle)) / std::numbers::pi) / 2;
  const auto tiles = 1 << level;
  const auto tile = [&](double part) {
    return std::clamp(static_cast<int32_t>(part * tiles), 0, tiles - 1);
  };
  const auto column = tile(x);
  const auto row = tile(y);
  std::array<char, kLevels> key;
  for (int32_t at = 0; at != level; ++at) {
    const auto bit = level - 1 - at;
    key[static_cast<size_t>(at)] =
      static_cast<char>('0' + ((column >> bit) & 1) + 2 * ((row >> bit) & 1));
  }
  return heap.AddString(key.data(), static_cast<idx_t>(level));
}

void QuadKey(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, double, double, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](double longitude, double latitude, int32_t level) {
      return QuadKeyOf(longitude, latitude, level, heap);
    });
}

void QuadKeyOfPoint(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  Evaluate<string_t, GeometryRow, int32_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const GeometryRow& row, int32_t level) -> std::optional<string_t> {
      if (!row.IsPoint()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_QuadKey takes only points"));
      }
      const auto point = PointOf(row);
      if (point.empty) {
        return std::nullopt;
      }
      return QuadKeyOf(point.at[0], point.at[1], level, heap);
    });
}

uint16_t CellIn(double value, double low, double high) noexcept {
  constexpr double kLast = std::numeric_limits<uint16_t>::max();
  const auto cell = (value - low) * irs::geo::HilbertScale(low, high);
  return static_cast<uint16_t>(std::min(std::max(0.0, cell), kLast));
}

uint32_t HilbertCode(double x, double y, const Box2d& bounds) noexcept {
  return irs::geo::HilbertCode(CellIn(x, bounds.low[0], bounds.high[0]),
                               CellIn(y, bounds.low[1], bounds.high[1]));
}

double CenterOf(const Box2d& box, size_t axis) noexcept {
  return std::midpoint(box.low[axis], box.high[axis]);
}

void Hilbert(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<uint32_t, double, double, Box2d>(
    ArgumentsOf(args), args.size(), result,
    [](double x, double y, const Box2d& bounds) {
      return HilbertCode(x, y, bounds);
    });
}

void HilbertOfBox(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<uint32_t, Box2d, Box2d>(
    ArgumentsOf(args), args.size(), result,
    [](const Box2d& box, const Box2d& bounds) {
      return HilbertCode(CenterOf(box, 0), CenterOf(box, 1), bounds);
    });
}

void HilbertInBounds(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<uint32_t, GeometryRow, Box2d>(
    ArgumentsOf(args), args.size(), result,
    [](const GeometryRow& row, const Box2d& bounds) -> std::optional<uint32_t> {
      const auto box = BoxOf(RangesOf<2>(row));
      if (!box) {
        return std::nullopt;
      }
      return HilbertCode(CenterOf(*box, 0), CenterOf(*box, 1), bounds);
    });
}

void HilbertOfShape(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<uint32_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [](const GeometryRow& row) -> std::optional<uint32_t> {
      const auto box = BoxOf(RangesOf<2>(row));
      if (!box) {
        return std::nullopt;
      }
      return irs::geo::HilbertCode(irs::geo::HilbertCell(CenterOf(*box, 0)),
                                   irs::geo::HilbertCell(CenterOf(*box, 1)));
    });
}

string_t TileOf(int32_t zoom, int32_t column, int32_t row, const Box2d& world,
                double margin, ShapeWriter& writer) {
  constexpr int32_t kDeepest = 31;
  if (zoom < 0 || zoom > kDeepest) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_TileEnvelope: there is no zoom level ", zoom));
  }
  const auto tiles = int64_t{1} << zoom;
  if (column < 0 || column >= tiles || row < 0 || row >= tiles) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_TileEnvelope: there is no tile (", column, ", ",
                            row, ") on zoom level ", zoom));
  }
  if (!(margin >= -0.5)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ST_TileEnvelope: the margin must be at least -0.5"));
  }
  const auto width = world.high[0] - world.low[0];
  const auto height = world.high[1] - world.low[1];
  if (!(width > 0) || !(height > 0)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_TileEnvelope: the bounds have no area"));
  }
  const auto scale = static_cast<double>(tiles);
  const auto across = [&](double tile) {
    return std::clamp(world.low[0] + width * (tile / scale), world.low[0],
                      world.high[0]);
  };
  const auto down = [&](double tile) {
    return std::clamp(world.high[1] - height * (tile / scale), world.low[1],
                      world.high[1]);
  };
  return writer.Rectangle({{across(column - margin), down(row + 1 + margin)},
                           {across(column + 1 + margin), down(row - margin)}});
}

void TileEnvelope(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, int32_t, int32_t, int32_t, GeometryRow, double>(
    ArgumentsOf(args), args.size(), result,
    [&](int32_t zoom, int32_t x, int32_t y, const GeometryRow& bounds,
        double margin) {
      const auto world = BoxOf(RangesOf<2>(bounds));
      return TileOf(zoom, x, y, world ? *world : Box2d{}, margin, writer);
    });
}

Value WebMercatorWorld() {
  constexpr int32_t kWebMercator = 3857;
  constexpr double kHalfWorld = 20037508.342789244;
  StringHeap heap;
  ShapeWriter writer{heap};
  const auto world =
    writer.Rectangle({{-kHalfWorld, -kHalfWorld}, {kHalfWorld, kHalfWorld}});
  return Value::GEO(world.AsView(), GeometryOfSrid(kWebMercator));
}

std::unique_ptr<FunctionData> BindLonLat(BindScalarFunctionInput& input) {
  input.GetBoundFunction().SetReturnType(
    GeometryOfSrid(CoordinateReferenceSystem::kWgs84));
  return nullptr;
}

ScalarFunction OfGeoHash(const LogicalType& result, scalar_function_t execute) {
  constexpr int32_t kEveryDigit = -1;
  return MakeGeoFunction(
    More{{"geohash", LogicalType::VARCHAR},
         {"precision", LogicalType::INTEGER, Value::INTEGER(kEveryDigit)}},
    result, execute,
    result.id() == LogicalTypeId::GEOMETRY ? BindLonLat : nullptr);
}

}  // namespace

ScalarFunctionSet StGeohashFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return ReadsOnly(
      kPlaneAxes, MakeGeoFunction(
                    More{{"geom", type},
                         {"maxchars", LogicalType::INTEGER, Value::INTEGER(0)}},
                    LogicalType::VARCHAR, GeoHash, GeoTypes::PropagateCRS));
  });
}

ScalarFunction StGeomfromgeohashFun::GetFunction() {
  return OfGeoHash(LogicalType::GEOMETRY(), PolygonOfGeoHash);
}

ScalarFunction StPointfromgeohashFun::GetFunction() {
  return OfGeoHash(LogicalType::GEOMETRY(), PointOfGeoHash);
}

ScalarFunction StBox2dfromgeohashFun::GetFunction() {
  return OfGeoHash(irs::pg::BOX2D(), BoxOfGeoHash);
}

ScalarFunctionSet StQuadkeyFun::GetFunctions() {
  const GeoParameter level{"level", LogicalType::INTEGER};
  ScalarFunctionSet set;
  set.AddFunction(MakeGeoFunction(More{{"longitude", LogicalType::DOUBLE},
                                       {"latitude", LogicalType::DOUBLE},
                                       level},
                                  LogicalType::VARCHAR, QuadKey));
  set.AddFunction(ReadsOnly(
    kPlaneAxes, MakeGeoFunction(More{{"point", LogicalType::GEOMETRY()}, level},
                                LogicalType::VARCHAR, QuadKeyOfPoint,
                                GeoTypes::PropagateCRS)));
  return set;
}

ScalarFunctionSet StHilbertFun::GetFunctions() {
  const GeoParameter bounds{"bounds", irs::pg::BOX2D()};
  const GeoParameter geom{"geom", LogicalType::GEOMETRY()};
  ScalarFunctionSet set;
  set.AddFunction(MakeGeoFunction(
    More{{"x", LogicalType::DOUBLE}, {"y", LogicalType::DOUBLE}, bounds},
    LogicalType::UINTEGER, Hilbert));
  set.AddFunction(ReadsOnly(
    kPlaneAxes, MakeGeoFunction(More{geom, bounds}, LogicalType::UINTEGER,
                                HilbertInBounds, GeoTypes::PropagateCRS)));
  set.AddFunction(ReadsOnly(
    kPlaneAxes, MakeGeoFunction(More{geom}, LogicalType::UINTEGER,
                                HilbertOfShape, GeoTypes::PropagateCRS)));
  set.AddFunction(MakeGeoFunction(More{{"box", irs::pg::BOX2D()}, bounds},
                                  LogicalType::UINTEGER, HilbertOfBox));
  return set;
}

ScalarFunction StTileenvelopeFun::GetFunction() {
  return MakeGeoFunction(
    More{{"zoom", LogicalType::INTEGER},
         {"x", LogicalType::INTEGER},
         {"y", LogicalType::INTEGER},
         {"bounds", LogicalType::GEOMETRY(), WebMercatorWorld()},
         {"margin", LogicalType::DOUBLE, Value::DOUBLE(0)}},
    LogicalType::GEOMETRY(), TileEnvelope, GeoTypes::PropagateCRS);
}

}  // namespace duckdb
