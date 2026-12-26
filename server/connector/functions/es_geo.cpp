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
#include "connector/functions/es_geo.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/casts.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <limits>
#include <memory>
#include <numbers>
#include <vector>

#include "connector/functions/es_common.hpp"
#include "connector/functions/es_number.hpp"
#include "server/utils/simdjson_sink.hpp"
#include "utils/json_builder.hpp"

namespace sdb::connector {
namespace {

using JsonType = simdjson::ondemand::json_type;

constexpr double kEarthRadius = 6371008.7714;
constexpr double kLatitudeStep = 180.0 / 0x1p32;
constexpr double kLongitudeStep = 360.0 / 0x1p32;

// The last bits count here, and a fused multiplication and addition rounds
// once.
#pragma clang fp contract(off)

// Tables of the C library differ in their last bits from those that
// Elasticsearch computes with, so these are fdlibm's functions as Java has
// them, for the arguments of the tables:
//
// Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//
// Developed at SunSoft, a Sun Microsystems, Inc. business.
// Permission to use, copy, modify, and distribute this
// software is freely granted, provided that this notice
// is preserved.

double KernelSin(double x, double rest) {
  const double z = x * x;
  const double v = z * x;
  const double r =
    8.33333333332248946124e-03 +
    z *
      (-1.98412698298579493134e-04 +
       z * (2.75573137070700676789e-06 + z * (-2.50507602534068634195e-08 +
                                              z * 1.58969099521155010221e-10)));
  constexpr double kFirst = -1.66666666666666324348e-01;
  return rest == 0 ? x + v * (kFirst + z * r)
                   : x - ((z * (0.5 * rest - v * r) - rest) - v * kFirst);
}

double KernelCos(double x, double rest) {
  const auto high = absl::bit_cast<uint64_t>(x) >> 32 & 0x7fffffff;
  const double z = x * x;
  const double r =
    z * (4.16666666666666019037e-02 +
         z * (-1.38888888888741095749e-03 +
              z * (2.48015872894767294178e-05 +
                   z * (-2.75573143513906633035e-07 +
                        z * (2.08757232129817482790e-09 +
                             z * -1.13596475577881948265e-11)))));
  if (high < 0x3FD33333) {
    return 1.0 - (0.5 * z - (z * r - x * rest));
  }
  const double q = high > 0x3fe90000
                     ? 0.28125
                     : absl::bit_cast<double>((high - 0x00200000) << 32);
  const double half = 0.5 * z - q;
  return (1.0 - q) - (half - (z * r - x * rest));
}

struct SinCos {
  double sin;
  double cos;
};

// From 0 to 2 pi, but for the zeros.
SinCos TableSinCos(double x) {
  const auto quarter = static_cast<int>(x * 6.36619772367581382433e-01 + 0.5);
  const double r = x - quarter * 1.57079632673412561417e+00;
  const double w = quarter * 6.07710050650619224932e-11;
  const double y = r - w;
  const double rest = (r - y) - w;
  const double sin = KernelSin(y, rest);
  const double cos = KernelCos(y, rest);
  switch (quarter % 4) {
    case 0:
      return {sin, cos};
    case 1:
      return {cos, -sin};
    case 2:
      return {-sin, -cos};
    default:
      return {-cos, sin};
  }
}

double AsinRatio(double t) {
  const double p = t * (1.66666666666666657415e-01 +
                        t * (-3.25565818622400915405e-01 +
                             t * (2.01212532134862925881e-01 +
                                  t * (-4.00555345006794114027e-02 +
                                       t * (7.91534994289814532176e-04 +
                                            t * 3.47933107596021167570e-05)))));
  const double q = 1.0 + t * (-2.40339491173441421878e+00 +
                              t * (2.02094576023350569471e+00 +
                                   t * (-6.88283971605453293030e-01 +
                                        t * 7.70381505559019352791e-02)));
  return p / q;
}

constexpr double kHalfPi = 1.57079632679489655800e+00;
constexpr double kHalfPiRest = 6.12323399573676603587e-17;

// From 0 to 0.975.
double TableAsin(double x) {
  if (x < 0.5) {
    return x < 0x1p-27 ? x : x + x * AsinRatio(x * x);
  }
  const double t = (1.0 - x) * 0.5;
  const double r = AsinRatio(t);
  const double s = std::sqrt(t);
  const double w =
    absl::bit_cast<double>(absl::bit_cast<uint64_t>(s) & 0xffffffff00000000);
  const double c = (t - w * w) / (s + w);
  const double p = 2.0 * s * r - (kHalfPiRest - 2.0 * c);
  const double q = kHalfPi / 2 - 2.0 * w;
  return kHalfPi / 2 - (p - q);
}

// Distances as Lucene computes them, bit by bit: with a cosine and an arcsine
// from tables and their Taylor series.
class Geometry {
 public:
  static const Geometry& Get() {
    static const auto kInstance = std::make_unique<const Geometry>();
    return *kInstance;
  }

  Geometry() {
    for (size_t i = 0; i <= kAngles; ++i) {
      auto [sin, cos] = TableSinCos(i * kAngleHigh + i * kAngleLow);
      if (i == kAngles / 2 || i == kAngles) {
        sin = 0;
      } else if (i == kAngles / 4 || i == kAngles * 3 / 4) {
        cos = 0;
      }
      _cosines[i] = {sin, cos};
    }
    for (size_t i = 0; i <= kSines; ++i) {
      const double x = i * _sine_step;
      const double inverse = 1 / (1 - x * x);
      const double first = std::sqrt(inverse);
      const double second = first * inverse;
      const double third = second * inverse;
      const double fourth = third * inverse;
      _arcs[i] = {
        TableAsin(x),
        first,
        x * second * (1.0 / 2),
        (1 + 2 * x * x) * third * (1.0 / 6),
        (5 + 2 * x * (2 + x * (5 - 2 * x))) * fourth * (1.0 / 24),
      };
    }
  }

  double Cos(double a) const {
    a = std::abs(a);
    const auto index = static_cast<size_t>(a * kAngleInverse + 0.5);
    const double delta = (a - index * kAngleHigh) - index * kAngleLow;
    const auto [sin, cos] = _cosines[index & (kAngles - 1)];
    return cos + delta * (-sin + delta * (-cos * (1.0 / 2) +
                                          delta * (sin * (1.0 / 6) +
                                                   delta * cos * (1.0 / 24))));
  }

  // Orders points by their distance: twice the haversine of the angle.
  double Key(EsPoint a, EsPoint b) const {
    const double x = Radians(a.lat);
    const double y = Radians(b.lat);
    const double across = 1 - Cos(x - y);
    const double along = 1 - Cos(Radians(a.lon - b.lon));
    const double key = across + Cos(x) * Cos(y) * along;
    return absl::bit_cast<double>(absl::bit_cast<uint64_t>(key) & ~uint64_t{7});
  }

  double Meters(double key) const {
    return kDiameter * Asin(std::min(1.0, std::sqrt(key * 0.5)));
  }

  // The largest key of a point in the circle.
  double MaxKey(double meters) const {
    constexpr double kMax = std::numeric_limits<double>::max();
    if (meters >= Meters(kMax)) {
      return kMax;
    }
    uint64_t low = 0;
    auto high = absl::bit_cast<uint64_t>(kMax);
    while (low <= high) {
      const auto middle = (low + high) / 2;
      const auto key = absl::bit_cast<double>(middle);
      const double at = Meters(key);
      if (at == meters) {
        return key;
      }
      if (at > meters) {
        high = middle - 1;
      } else {
        low = middle + 1;
      }
    }
    return absl::bit_cast<double>(low);
  }

  double Asin(double x) const {
    if (x <= _max_sine) {
      const auto index = static_cast<size_t>(x * _sine_inverse + 0.5);
      const double delta = x - index * _sine_step;
      const auto& arc = _arcs[index];
      return arc.value +
             delta *
               (arc.first + delta * (arc.second +
                                     delta * (arc.third + delta * arc.fourth)));
    }
    if (x >= 1) {
      return kHalfPi + kHalfPiRest;
    }
    const double t = (1 - x) * 0.5;
    const double s = std::sqrt(t);
    const double z = s + s * AsinRatio(t);
    return kHalfPi - ((z + z) - kHalfPiRest);
  }

  static double Radians(double degrees) {
    return degrees * (std::numbers::pi / 180);
  }

 private:
  struct Arc {
    double value;
    double first;
    double second;
    double third;
    double fourth;
  };

  static constexpr size_t kAngles = 1 << 11;
  static constexpr size_t kSines = 1 << 13;
  static constexpr double kAngleHigh =
    4 * absl::bit_cast<double>(uint64_t{0x3FF921FB54400000}) / kAngles;
  static constexpr double kAngleLow =
    4 * absl::bit_cast<double>(uint64_t{0x3DD0B4611A626331}) / kAngles;
  static constexpr double kAngleInverse = 1 / (kAngleHigh + kAngleLow);
  static constexpr double kDiameter = 2 * kEarthRadius;

  const double _max_sine = TableSinCos(Radians(73)).sin;
  const double _sine_step = _max_sine / kSines;
  const double _sine_inverse = 1 / _sine_step;
  std::array<SinCos, kAngles + 1> _cosines;
  std::array<Arc, kSines + 1> _arcs;
};

struct Reach {
  double lat;
  double lon;
};

// The error of a key is far below this.
constexpr double kKeyError = 1e-14;
constexpr double kAngleError = 1e-9;

double AngleOf(double key) {
  return 2 * std::asin(std::sqrt(std::clamp(key / 2, 0.0, 1.0)));
}

// Every point within it is in the circle: the two parts of the key grow with
// the differences, and each is at most half of what the circle allows.
Reach InnerReach(EsPoint center, double key) {
  const double half = (key - kKeyError) / 2;
  if (half <= 0) {
    return {-1, -1};
  }
  const double lat = AngleOf(half);
  const double from = Geometry::Radians(center.lat) - lat;
  const double to = Geometry::Radians(center.lat) + lat;
  const double widest =
    from <= 0 && to >= 0 ? 1 : std::cos(std::min(std::abs(from), std::abs(to)));
  const double part = half / (widest * std::cos(Geometry::Radians(center.lat)));
  return {lat - kAngleError, part >= 2 ? std::numbers::pi + kAngleError
                                       : AngleOf(part) - kAngleError};
}

double Degrees(double radians) { return radians * (180 / std::numbers::pi); }

// Lucene's bounding box of a circle, which leaves out points next to the far
// side of the earth that the key would let in.
struct Box {
  EsPoint low{-90, -180};
  EsPoint high{90, 180};
};

Box BoundingBox(EsPoint center, double meters) {
  constexpr double kPi = std::numbers::pi;
  const auto& geometry = Geometry::Get();
  const double lat = Geometry::Radians(center.lat);
  const double lon = Geometry::Radians(center.lon);
  const double angle = (meters + 7e-2) / kEarthRadius;
  const double south = lat - angle;
  const double north = lat + angle;
  Box box;
  box.low.lat = std::max(Degrees(south), -90.0);
  box.high.lat = std::min(Degrees(north), 90.0);
  if (south > -kPi / 2 && north < kPi / 2) {
    const double reach =
      geometry.Asin(geometry.Cos(angle - kPi / 2) / geometry.Cos(lat));
    const double west = lon - reach;
    const double east = lon + reach;
    box.low.lon = Degrees(west < -kPi ? west + 2 * kPi : west);
    box.high.lon = Degrees(east > kPi ? east - 2 * kPi : east);
  }
  box.low = RoundEsPoint(box.low);
  box.high = RoundEsPoint(box.high);
  return box;
}

template<typename T, typename Prepare, typename Compute>
void ExecuteOnPoints(duckdb::DataChunk& args, duckdb::Vector& result,
                     Prepare prepare, Compute compute) {
  const auto count = args.size();
  std::array<duckdb::UnifiedVectorFormat, 5> formats;
  std::array<const double*, 5> values;
  const auto columns = args.ColumnCount();
  for (size_t i = 0; i < columns; ++i) {
    args.data[i].ToUnifiedFormat(formats[i]);
    values[i] = duckdb::UnifiedVectorFormat::GetData<double>(formats[i]);
  }
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutable<T>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  const auto row_of = [&](size_t column, duckdb::idx_t row) {
    return formats[column].sel->get_index(row);
  };
  bool prepared = false;
  EsPoint center;
  double key = 0;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    bool null = false;
    for (size_t i = 0; i < columns; ++i) {
      null |= !formats[i].validity.RowIsValid(row_of(i, row));
    }
    if (null) {
      validity.SetInvalid(row);
      continue;
    }
    const EsPoint around{values[2][row_of(2, row)], values[3][row_of(3, row)]};
    const double limit = columns == 5 ? values[4][row_of(4, row)] : 0;
    if (!prepared || around.lat != center.lat || around.lon != center.lon ||
        limit != key) {
      prepared = true;
      center = around;
      key = limit;
      prepare(center, key);
    }
    out[row] =
      compute(EsPoint{values[0][row_of(0, row)], values[1][row_of(1, row)]},
              center, key);
  }
}

void WithinFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  const auto& geometry = Geometry::Get();
  Reach inner;
  ExecuteOnPoints<bool>(
    args, result,
    [&](EsPoint center, double key) {
      const auto reach = InnerReach(center, key);
      inner = {Degrees(reach.lat), Degrees(reach.lon)};
    },
    [&](EsPoint point, EsPoint center, double key) {
      const double lon = std::abs(point.lon - center.lon);
      return (std::abs(point.lat - center.lat) <= inner.lat &&
              std::min(lon, 360 - lon) <= inner.lon) ||
             geometry.Key(center, point) <= key;
    });
}

void MetersFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  const auto& geometry = Geometry::Get();
  ExecuteOnPoints<double>(
    args, result, [](EsPoint, double) {},
    [&](EsPoint point, EsPoint center, double) {
      return geometry.Meters(geometry.Key(center, point));
    });
}

void TextFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                  duckdb::Vector& result) {
  duckdb::BinaryExecutor::Execute<double, double, duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](double lat, double lon) {
      return duckdb::StringVector::AddString(
        result, absl::StrCat(EsDoubleText(lat), ", ", EsDoubleText(lon)));
    });
}

// A point of a document, not rounded, as the JSON of a hit shows it.
std::string PointInSource(simdjson::ondemand::document& document,
                          std::string_view field, std::string_view format) {
  simdjson::ondemand::value value;
  if (document.find_field_unordered(field).get(value) != simdjson::SUCCESS) {
    return {};
  }
  const JsonType type = value.type();
  if (type == JsonType::null) {
    return {};
  }
  const auto point = ReadEsPoint(
    value, type,
    type == JsonType::string ? std::string_view{value.get_string()} : "", true);
  if (!point) {
    return {};
  }
  const auto lat = EsDoubleText(point->lat);
  const auto lon = EsDoubleText(point->lon);
  if (format == kEsGeoJson) {
    return absl::StrCat(R"({"coordinates":[)", lon, ",", lat,
                        R"(],"type":"Point"})");
  }
  return format == kEsWkt ? absl::StrCat("\"POINT (", lon, " ", lat, ")\"")
                          : absl::StrCat("\"", lat, ", ", lon, "\"");
}

void SourceFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  const auto count = args.size();
  std::array<duckdb::UnifiedVectorFormat, 3> formats;
  for (size_t i = 0; i < formats.size(); ++i) {
    args.data[i].ToUnifiedFormat(formats[i]);
  }
  const auto* sources =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(formats[0]);
  const auto* fields =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(formats[1]);
  const auto* shown =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(formats[2]);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  utils::JsonParser json;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto at = formats[0].sel->get_index(row);
    std::string text;
    if (formats[0].validity.RowIsValid(at) &&
        json.Parse(sources[at].AsView()) == simdjson::SUCCESS) {
      text = PointInSource(json.Document(),
                           fields[formats[1].sel->get_index(row)].AsView(),
                           shown[formats[2].sel->get_index(row)].AsView());
    }
    if (text.empty()) {
      validity.SetInvalid(row);
    } else {
      out[row] = duckdb::StringVector::AddString(result, text);
    }
  }
}

using Read = std::expected<EsPoint, std::string>;

Read Refuse(std::string reason) { return std::unexpected{std::move(reason)}; }

std::string HeightProblem(std::string_view height) {
  return absl::StrCat("Exception parsing coordinates: found Z value [", height,
                      "] but [ignore_z_value] parameter is [false]");
}

Read ReadWkt(std::string_view text, bool in_document) {
  text = absl::StripAsciiWhitespace(text.substr(std::size("point") - 1));
  if (absl::StartsWithIgnoreCase(text, "z")) {
    text = absl::StripLeadingAsciiWhitespace(text.substr(1));
  }
  if (!absl::ConsumePrefix(&text, "(") || !absl::ConsumeSuffix(&text, ")")) {
    return Refuse("Invalid WKT format");
  }
  const auto numbers = ReadEsNumbers(
    absl::StrSplit(text, absl::ByAnyChar(" \t\r\n"), absl::SkipEmpty()));
  if (numbers.size() < 2 || numbers.size() > (in_document ? 3 : 2)) {
    return Refuse("Invalid WKT format");
  }
  return EsPoint{.lat = numbers[1], .lon = numbers[0]};
}

Read ReadPointText(std::string_view text, bool in_document) {
  if (absl::StartsWithIgnoreCase(text, "point")) {
    return ReadWkt(text, in_document);
  }
  if (absl::StrContains(text, ',')) {
    const std::vector<std::string_view> parts = absl::StrSplit(text, ',');
    EsPoint point;
    if (parts.size() > 3) {
      return Refuse(absl::StrCat("failed to parse [", text,
                                 "], expected 2 or 3 coordinates but found: [",
                                 parts.size(), "]"));
    }
    if (!absl::SimpleAtod(parts[0], &point.lat)) {
      return Refuse("latitude must be a number");
    }
    if (!absl::SimpleAtod(parts[1], &point.lon)) {
      return Refuse("longitude must be a number");
    }
    if (parts.size() == 3) {
      if (double height = 0; !absl::SimpleAtod(parts[2], &height)) {
        return Refuse("z value must be a number");
      }
      if (!in_document) {
        return Refuse(HeightProblem(parts[2]));
      }
    }
    return point;
  }
  const auto cell = ReadEsGeohash(text);
  return cell ? Read{cell->low}
              : Refuse(absl::StrCat("[", text, "] is not a geohash"));
}

// Reads the array of a point, or of the coordinates of a GeoJSON one.
Read ReadCoordinates(simdjson::ondemand::value value, bool in_document) {
  std::array<double, 3> numbers{};
  size_t count = 0;
  simdjson::ondemand::array array;
  if (value.get_array().get(array) != simdjson::SUCCESS) {
    return Refuse("geo_point expected");
  }
  for (auto item : array) {
    if (count == numbers.size()) {
      return Refuse(
        "geo_point expected: an array has a longitude and a latitude");
    }
    simdjson::ondemand::value number;
    if (item.get(number) != simdjson::SUCCESS ||
        number.type() != JsonType::number ||
        number.get_double().get(numbers[count]) != simdjson::SUCCESS) {
      return Refuse("numeric value expected");
    }
    ++count;
  }
  if (count < 2) {
    return Refuse("[coordinates] must contain at least two values");
  }
  if (count == 3 && !in_document) {
    return Refuse(HeightProblem(EsDoubleText(numbers[2])));
  }
  return EsPoint{.lat = numbers[1], .lon = numbers[0]};
}

Read ReadPointObject(simdjson::ondemand::value value, bool in_document) {
  std::optional<double> lat;
  std::optional<double> lon;
  std::optional<EsPoint> coordinates;
  std::string type;
  simdjson::ondemand::object object;
  if (value.get_object().get(object) != simdjson::SUCCESS) {
    return Refuse("geo_point expected");
  }
  for (auto field : object) {
    std::string_view raw;
    simdjson::ondemand::value item;
    if (field.unescaped_key().get(raw) != simdjson::SUCCESS ||
        field.value().get(item) != simdjson::SUCCESS) {
      return Refuse("geo_point expected");
    }
    const std::string key{raw};
    if (in_document && key == "coordinates") {
      const auto point = ReadCoordinates(item, in_document);
      if (!point) {
        return point;
      }
      coordinates = *point;
    } else if (in_document && key == "type") {
      if (std::string_view name;
          item.get_string().get(name) == simdjson::SUCCESS) {
        type = name;
      }
      if (!absl::EqualsIgnoreCase(type, "point")) {
        return Refuse("[type] must be [Point]");
      }
    } else if (key == "lat" || key == "lon" || key == "z") {
      const std::string_view name = key == "lat"   ? "latitude"
                                    : key == "lon" ? "longitude"
                                                   : "z value";
      double number = 0;
      const JsonType kind = item.type();
      const bool read =
        kind == JsonType::number
          ? item.get_double().get(number) == simdjson::SUCCESS
          : kind == JsonType::string &&
              absl::SimpleAtod(std::string_view{item.get_string()}, &number);
      if (!read) {
        return Refuse(absl::StrCat(name, " must be a number"));
      }
      if (key == "z" && !in_document) {
        return Refuse(HeightProblem(EsDoubleText(number)));
      }
      if (key != "z") {
        (key == "lat" ? lat : lon) = number;
      }
    } else {
      return Refuse(absl::StrCat("field [", key,
                                 "] not supported - must be one of: lon, lat, "
                                 "z, type, coordinates"));
    }
  }
  const bool json = coordinates || !type.empty();
  if (json == (lat || lon)) {
    return Refuse(
      "field must be either lat/lon, geohash string or type/coordinates");
  }
  if (json) {
    if (!coordinates || type.empty()) {
      return Refuse(coordinates ? "Required [type]" : "Required [coordinates]");
    }
    return *coordinates;
  }
  if (!lat || !lon) {
    return Refuse(lat ? "Required [lon]" : "Required [lat]");
  }
  return EsPoint{.lat = *lat, .lon = *lon};
}

std::string NumberSql(double value) {
  return absl::StrCat(EsShortText(value), "::DOUBLE");
}

std::string BetweenSql(std::string_view value, double low, double high) {
  return absl::StrCat("(", value, " BETWEEN ", NumberSql(low), " AND ",
                      NumberSql(high), ")");
}

std::string BoxSql(std::string_view column, const Box& box) {
  const auto lat = BetweenSql(EsLatitudeSql(column), box.low.lat, box.high.lat);
  if (box.low.lon == -180 && box.high.lon == RoundEsPoint({0, 180}).lon) {
    return lat;
  }
  const auto lon = EsLongitudeSql(column);
  return absl::StrCat(
    lat, " AND ",
    box.low.lon > box.high.lon
      ? absl::StrCat("(", lon, " >= ", NumberSql(box.low.lon), " OR ", lon,
                     " <= ", NumberSql(box.high.lon), ")")
      : BetweenSql(lon, box.low.lon, box.high.lon));
}

}  // namespace

std::vector<double> ReadEsNumbers(const std::vector<std::string_view>& texts) {
  std::vector<double> numbers;
  numbers.reserve(texts.size());
  for (const auto text : texts) {
    if (!absl::SimpleAtod(text, &numbers.emplace_back())) {
      return {};
    }
  }
  return numbers;
}

std::optional<EsGeoCell> ReadEsGeohash(std::string_view text) {
  constexpr std::string_view kDigits = "0123456789bcdefghjkmnpqrstuvwxyz";
  constexpr size_t kMaxDigits = 12;
  constexpr int kBitsPerDigit = 5;
  if (text.empty()) {
    return std::nullopt;
  }
  std::array<uint64_t, 2> places{};  // longitude, latitude
  std::array<int, 2> bits{};
  size_t axis = 0;
  for (const char c : text) {
    const auto digit = kDigits.find(c);
    if (digit == kDigits.npos) {
      return std::nullopt;
    }
    if (bits[0] + bits[1] == kMaxDigits * kBitsPerDigit) {
      continue;
    }
    for (int bit = kBitsPerDigit; bit-- > 0;) {
      places[axis] = places[axis] << 1 | (digit >> bit & 1);
      ++bits[axis];
      axis ^= 1;
    }
  }
  const double lon_size = std::ldexp(360.0, -bits[0]);
  const double lat_size = std::ldexp(180.0, -bits[1]);
  const EsPoint low{.lat = places[1] * lat_size - 90,
                    .lon = places[0] * lon_size - 180};
  return EsGeoCell{low, {low.lat + lat_size, low.lon + lon_size}};
}

Read ReadEsPoint(simdjson::ondemand::value value, JsonType type,
                 std::string_view text, bool in_document) {
  try {
    switch (type) {
      case JsonType::string:
        return ReadPointText(text, in_document);
      case JsonType::array:
        return ReadCoordinates(value, in_document);
      case JsonType::object:
        return ReadPointObject(value, in_document);
      default:
        return Refuse("geo_point expected");
    }
  } catch (const simdjson::simdjson_error& error) {
    return Refuse(error.what());
  }
}

bool IsEsLatitude(double lat) { return std::abs(lat) <= 90; }

bool IsEsLongitude(double lon) { return std::abs(lon) <= 180; }

EsPoint RoundEsPoint(EsPoint point) {
  const auto round = [](double degrees, double end, double step) {
    const double place =
      std::floor((degrees == end ? std::nextafter(end, 0) : degrees) / step);
    return static_cast<double>(static_cast<int64_t>(place)) * step;
  };
  return {round(point.lat, 90, kLatitudeStep),
          round(point.lon, 180, kLongitudeStep)};
}

duckdb::LogicalType EsPointType() {
  duckdb::child_list_t<duckdb::LogicalType> parts;
  parts.emplace_back("lat", duckdb::LogicalType::DOUBLE);
  parts.emplace_back("lon", duckdb::LogicalType::DOUBLE);
  return duckdb::LogicalType::STRUCT(std::move(parts));
}

void SetEsPoint(duckdb::Vector& vec, duckdb::idx_t row, EsPoint point) {
  auto& entries = duckdb::StructVector::GetEntries(vec);
  size_t i = 0;
  for (const double part : {point.lat, point.lon}) {
    auto& entry = entries[i++];
    duckdb::FlatVector::GetDataMutable<double>(entry)[row] = part;
    duckdb::FlatVector::ValidityMutable(entry).SetValid(row);
  }
}

std::string EsLatitudeSql(std::string_view column) {
  return absl::StrCat("struct_extract(", column, ", 'lat')");
}

std::string EsLongitudeSql(std::string_view column) {
  return absl::StrCat("struct_extract(", column, ", 'lon')");
}

EsCircleSql EsDistanceSql(std::string_view column, EsPoint center,
                          double meters) {
  center = RoundEsPoint(center);
  const double key = Geometry::Get().MaxKey(meters);
  EsCircleSql sql{.ranges = BoxSql(column, BoundingBox(center, meters))};
  // Twice the haversine of the far side of the earth is 2.
  if (key < 2 + kKeyError) {
    sql.exact =
      absl::StrCat(kEsGeoWithinFunction, "(", EsLatitudeSql(column), ", ",
                   EsLongitudeSql(column), ", ", NumberSql(center.lat), ", ",
                   NumberSql(center.lon), ", ", NumberSql(key), ")");
  }
  return sql;
}

std::string EsBoxSql(std::string_view column, EsPoint low, EsPoint high) {
  return BoxSql(column, {.low = RoundEsPoint(low), .high = RoundEsPoint(high)});
}

void RegisterEsGeo(duckdb::BuiltinFunctions& loader) {
  const auto kDouble = duckdb::LogicalType::DOUBLE;
  const auto kVarchar = duckdb::LogicalType::VARCHAR;
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{kEsGeoWithinFunction},
                           {kDouble, kDouble, kDouble, kDouble, kDouble},
                           duckdb::LogicalType::BOOLEAN,
                           WithinFunction});
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{kEsGeoMetersFunction},
                           {kDouble, kDouble, kDouble, kDouble},
                           kDouble,
                           MetersFunction});
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{kEsGeoTextFunction},
                           {kDouble, kDouble},
                           kVarchar,
                           TextFunction});
  loader.AddFunction(
    duckdb::ScalarFunction{duckdb::Identifier{kEsGeoSourceFunction},
                           {kVarchar, kVarchar, kVarchar},
                           duckdb::LogicalType::JSON(),
                           SourceFunction});
}

}  // namespace sdb::connector
