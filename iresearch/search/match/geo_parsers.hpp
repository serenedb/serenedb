////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <s2/s2latlng.h>
#include <s2/s2point_region.h>

#include <string>
#include <type_traits>
#include <variant>
#include <vector>

#include "iresearch/search/filters/geo.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/coding.hpp"
#include "iresearch/utils/geo/geo_json.hpp"
#include "iresearch/utils/geo/shape_container.hpp"
#include "iresearch/utils/geo/wkb.hpp"
#include "iresearch/utils/json/parser.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

struct SourceJsonParser {
  SourceJsonParser() = default;
  SourceJsonParser(const SourceJsonParser&) noexcept {}
  SourceJsonParser(SourceJsonParser&&) noexcept {}
  SourceJsonParser& operator=(const SourceJsonParser&) = delete;
  SourceJsonParser& operator=(SourceJsonParser&&) = delete;

  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    simdjson::ondemand::value json;
    if (_json.ParseValue(ViewCast<char>(value), json) != simdjson::SUCCESS) {
      return false;
    }
    return irs::geo::ParseShape<irs::geo::Parsing::FromIndex>(
      json, shape, _cache, irs::geo::coding::Options::Invalid, nullptr);
  }

 private:
  mutable sdb::utils::JsonParser _json;
  mutable std::vector<S2LatLng> _cache;
};

struct SourceWkbParser {
  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    const std::string_view bytes{reinterpret_cast<const char*>(value.data()),
                                 value.size()};
    shape = {};
    return irs::geo::ParseShapeWKBFromIndex(bytes, shape);
  }
};

struct SourcePointParser {
  std::vector<std::string> latitude;
  std::vector<std::string> longitude;

  SourcePointParser() = default;
  SourcePointParser(std::vector<std::string> lat, std::vector<std::string> lng)
    : latitude{std::move(lat)}, longitude{std::move(lng)} {}
  SourcePointParser(const SourcePointParser& other)
    : latitude{other.latitude}, longitude{other.longitude} {}
  SourcePointParser(SourcePointParser&& other) noexcept
    : latitude{std::move(other.latitude)},
      longitude{std::move(other.longitude)} {}
  SourcePointParser& operator=(const SourcePointParser&) = delete;
  SourcePointParser& operator=(SourcePointParser&&) = delete;

  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    simdjson::ondemand::value json;
    S2LatLng point;
    if (_json.ParseValue(ViewCast<char>(value), json) != simdjson::SUCCESS ||
        !irs::geo::json::ParseLatLng(json, latitude, longitude, point)) {
      return false;
    }
    shape.reset(point.ToPoint(), irs::geo::coding::Options::Invalid);
    return true;
  }

 private:
  mutable sdb::utils::JsonParser _json;
};

struct S2ShapeParser {
  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    Decoder decoder{value.data(), value.size()};
    auto r = shape.Decode(decoder, _cache);
    SDB_ASSERT(r);
    SDB_ASSERT(decoder.avail() == 0);
    return r;
  }

 private:
  mutable std::vector<S2Point> _cache;
};

struct S2PointParser {
  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    SDB_ASSERT(shape.type() == irs::geo::ShapeContainer::Type::S2Point);
    Decoder decoder{value.data(), value.size()};
    S2Point point;
    const auto [r, tag] = irs::geo::DecodePoint(decoder, point);
    SDB_ASSERT(r);
    SDB_ASSERT(decoder.avail() == 0);
    irs::utils::downCast<S2PointRegion>(*shape.region()) = S2PointRegion{point};
    shape.setCoding(
      static_cast<irs::geo::coding::Options>(irs::geo::coding::ToPoint(tag)));
    return r;
  }
};

using GeoParser = std::variant<SourceJsonParser, SourceWkbParser,
                               SourcePointParser, S2ShapeParser, S2PointParser>;

GeoParser ParserOf(const GeoFilterOptionsBase& options);

template<typename Parser>
void SeedShape(const Parser&, irs::geo::ShapeContainer& shape) {
  if constexpr (std::is_same_v<Parser, S2PointParser>) {
    shape.reset(S2Point{1, 0, 0});
  }
}

template<typename Parser, typename Acceptor>
bool MatchShape(const Parser& parser, bytes_view value,
                irs::geo::ShapeContainer& shape, const Acceptor& acceptor) {
  return !value.empty() && parser(value, shape) && acceptor(shape);
}

}  // namespace irs
