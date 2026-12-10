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

#include <cstring>
#include <iresearch/common/types/string_type.hpp>
#include <span>
#include <string_view>
#include <type_traits>
#include <variant>
#include <vector>

#include "iresearch/search/filters/geo_filter.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/geo/coding.hpp"
#include "iresearch/utils/geo/shape_container.hpp"
#include "iresearch/utils/geo/wkb.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

inline simdjson::padded_string_view PadJson(TrackedScratchVector<char>& buffer,
                                            bytes_view value) {
  buffer.resize(value.size() + simdjson::SIMDJSON_PADDING);
  std::memcpy(buffer.data(), value.data(), value.size());
  std::memset(buffer.data() + value.size(), 0, simdjson::SIMDJSON_PADDING);
  return simdjson::padded_string_view{buffer.data(), value.size(),
                                      buffer.size()};
}

struct SourceJsonParser {
  using allocator_type = TrackedAllocator<>;

  explicit SourceJsonParser(TrackedAllocator<> alloc) noexcept
    : _buffer{alloc}, _cache{alloc} {}
  SourceJsonParser(const SourceJsonParser&, TrackedAllocator<> alloc) noexcept
    : _buffer{alloc}, _cache{alloc} {}
  SourceJsonParser(SourceJsonParser&& other) noexcept
    : _buffer{other._buffer.get_allocator()},
      _cache{other._cache.get_allocator()} {}
  SourceJsonParser& operator=(const SourceJsonParser&) = delete;
  SourceJsonParser& operator=(SourceJsonParser&&) = delete;

  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    simdjson::ondemand::document doc;
    if (_parser.iterate(PadJson(_buffer, value)).get(doc) !=
        simdjson::SUCCESS) {
      return false;
    }
    simdjson::ondemand::value json;
    if (doc.get_value().get(json) != simdjson::SUCCESS) {
      return false;
    }
    return irs::geo::ParseShape<irs::geo::Parsing::FromIndex>(
      json, shape, _cache, irs::geo::coding::Options::Invalid, nullptr);
  }

 private:
  mutable simdjson::ondemand::parser _parser;
  mutable TrackedScratchVector<char> _buffer;
  mutable TrackedVector<S2LatLng> _cache;
};

struct SourceWkbParser {
  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    const std::string_view bytes{reinterpret_cast<const char*>(value.data()),
                                 value.size()};
    shape.clear();
    return irs::geo::ParseShapeWKB(bytes, shape);
  }
};

struct SourcePointParser {
  using allocator_type = TrackedAllocator<>;

  std::span<const duckdb::string_t> latitude;
  std::span<const duckdb::string_t> longitude;

  SourcePointParser(std::span<const duckdb::string_t> lat,
                    std::span<const duckdb::string_t> lng,
                    TrackedAllocator<> alloc) noexcept
    : latitude{lat}, longitude{lng}, _buffer{alloc} {}
  SourcePointParser(const SourcePointParser& other,
                    TrackedAllocator<> alloc) noexcept
    : SourcePointParser{other.latitude, other.longitude, alloc} {}
  SourcePointParser(SourcePointParser&& other) noexcept
    : latitude{other.latitude},
      longitude{other.longitude},
      _buffer{other._buffer.get_allocator()} {}
  SourcePointParser& operator=(const SourcePointParser&) = delete;
  SourcePointParser& operator=(SourcePointParser&&) = delete;

  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    simdjson::ondemand::document doc;
    if (_parser.iterate(PadJson(_buffer, value)).get(doc) !=
        simdjson::SUCCESS) {
      return false;
    }
    simdjson::ondemand::value json;
    if (doc.get_value().get(json) != simdjson::SUCCESS) {
      return false;
    }
    double lat, lng;
    if (latitude.empty()) {
      simdjson::ondemand::array array;
      if (json.get_array().get(array) != simdjson::SUCCESS) {
        return false;
      }
      double values[2];
      size_t i = 0;
      for (auto element : array) {
        if (i == 2) [[unlikely]] {
          return false;
        }
        if (element.get_double().get(values[i]) != simdjson::SUCCESS)
          [[unlikely]] {
          return false;
        }
        ++i;
      }
      if (i != 2) [[unlikely]] {
        return false;
      }
      lat = values[0];
      lng = values[1];
    } else {
      simdjson::ondemand::object object;
      if (json.get_object().get(object) != simdjson::SUCCESS) {
        return false;
      }
      auto find = [&object](std::span<const duckdb::string_t> path,
                            double& out) -> bool {
        if (path.size() == 1) {
          return object.find_field_unordered(path.front().AsView())
                   .get_double()
                   .get(out) == simdjson::SUCCESS;
        }
        simdjson::ondemand::value current;
        if (object.find_field_unordered(path.front().AsView()).get(current) !=
            simdjson::SUCCESS) {
          return false;
        }
        for (size_t i = 1; i + 1 < path.size(); ++i) {
          simdjson::ondemand::object inner;
          if (current.get_object().get(inner) != simdjson::SUCCESS) {
            return false;
          }
          if (inner.find_field_unordered(path[i].AsView()).get(current) !=
              simdjson::SUCCESS) {
            return false;
          }
        }
        simdjson::ondemand::object inner;
        if (current.get_object().get(inner) != simdjson::SUCCESS) {
          return false;
        }
        return inner.find_field_unordered(path.back().AsView())
                 .get_double()
                 .get(out) == simdjson::SUCCESS;
      };
      if (!find(latitude, lat) || !find(longitude, lng)) {
        return false;
      }
    }
    shape.reset(S2LatLng::FromDegrees(lat, lng).Normalized().ToPoint(),
                irs::geo::coding::Options::Invalid);
    return true;
  }

 private:
  mutable simdjson::ondemand::parser _parser;
  mutable TrackedScratchVector<char> _buffer;
};

struct S2ShapeParser {
  using allocator_type = TrackedAllocator<>;

  explicit S2ShapeParser(TrackedAllocator<> alloc) noexcept : _cache{alloc} {}
  S2ShapeParser(const S2ShapeParser&, TrackedAllocator<> alloc) noexcept
    : _cache{alloc} {}
  S2ShapeParser(S2ShapeParser&& other) noexcept
    : _cache{other._cache.get_allocator()} {}
  S2ShapeParser& operator=(const S2ShapeParser&) = delete;
  S2ShapeParser& operator=(S2ShapeParser&&) = delete;

  bool operator()(bytes_view value, irs::geo::ShapeContainer& shape) const {
    SDB_ASSERT(!value.empty());
    Decoder decoder{value.data(), value.size()};
    auto r = shape.Decode(decoder, _cache);
    SDB_ASSERT(r);
    SDB_ASSERT(decoder.avail() == 0);
    return r;
  }

 private:
  mutable TrackedVector<S2Point> _cache;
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

GeoParser ParserOf(const GeoFilterOptionsBase& options, ArenaAllocator& arena,
                   TrackedAllocator<> alloc);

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
