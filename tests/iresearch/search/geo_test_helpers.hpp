////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#pragma once

#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>
#include <s2/s2point.h>
#include <simdjson.h>

#include <algorithm>
#include <iresearch/search/detail/geo_terms.hpp>
#include <iresearch/utils/geo/geo_json.hpp>
#include <iresearch/utils/geo/geo_params.hpp>
#include <iresearch/utils/geo/shape_container.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "test_alloc.hpp"

namespace irs::tests {

// A single test document: a GeoJSON geometry plus its row name. The geometry
// is kept as text so it can be re-parsed by the analyzer / geo::json parsers
// (the force-included source column stores this same text).
struct GeoDoc {
  std::string name;
  std::string geometry;
};

// Parses a JSON array of {"name": "...", "geometry": {...}} objects, copying
// each name and the raw geometry text out so callers can drive the analyzer
// and the filter from owned strings (on-demand documents are single-pass).
inline std::vector<GeoDoc> ParseGeoDocs(std::string_view json) {
  std::string buffer{json};
  buffer.append(simdjson::SIMDJSON_PADDING, '\0');
  simdjson::ondemand::parser parser;
  auto document =
    parser.iterate(buffer.data(), json.size(), buffer.size()).value();
  std::vector<GeoDoc> docs;
  for (auto element : document.get_array()) {
    GeoDoc doc;
    for (auto field : element.get_object()) {
      const std::string_view key = field.unescaped_key().value();
      if (key == "name") {
        doc.name = std::string{field.value().get_string().value()};
      } else if (key == "geometry") {
        doc.geometry = std::string{field.value().raw_json().value()};
      }
    }
    docs.emplace_back(std::move(doc));
  }
  return docs;
}

// Owns a JSON text buffer plus a reusable simdjson on-demand parser/document.
// text() yields the original GeoJSON text (feed it to analyzer reset); value()
// re-iterates a fresh document each call so geo::json parsers (single-pass
// on-demand) can be invoked repeatedly on the same source.
class JsonDoc {
 public:
  explicit JsonDoc(std::string_view json) : _text{json} {
    _buffer.assign(json);
    _buffer.append(simdjson::SIMDJSON_PADDING, '\0');
  }

  std::string_view text() const noexcept { return _text; }

  simdjson::ondemand::value value() {
    simdjson::padded_string_view padded_view{_buffer.data(), _text.size(),
                                             _buffer.size()};
    _doc = _parser.iterate(padded_view).value();
    return _doc.get_value().value();
  }

  JsonDoc(JsonDoc&&) = default;
  JsonDoc& operator=(JsonDoc&&) = default;

 private:
  std::string _text;
  std::string _buffer;
  simdjson::ondemand::parser _parser;
  simdjson::ondemand::document _doc;
};

inline JsonDoc FromJson(std::string_view json) { return JsonDoc{json}; }

inline void ParseRegion(simdjson::ondemand::value json,
                        geo::ShapeContainer& region) {
  TrackedVector<S2LatLng> cache{region.get_allocator()};
  geo::json::ParseRegion(json, region, cache);
}

inline double DistanceFromCentroid(const geo::ShapeContainer& shape,
                                   const S2Point& point) {
  return shape.centroid().Angle(point) * geo::kEarthRadiusInMeters;
}

inline std::string GeoTerm(std::string_view prefix, S2CellId id, bool covering,
                           char marker) {
  std::string out(geo_terms::TermSize(prefix, covering), '\0');
  geo_terms::WriteTerm(out.data(), prefix, id, covering, marker);
  return out;
}

inline const S2Point& QueryCells(const S2RegionTermIndexer::Options&,
                                 const S2Point& point) {
  return point;
}

inline S2CellUnion QueryCells(const S2RegionTermIndexer::Options& options,
                              const S2Region& region) {
  return geo_terms::QueryCovering(options, region);
}

template<typename Region>
std::vector<std::string> GeoQueryTerms(
  const S2RegionTermIndexer::Options& options, const Region& region,
  std::string_view prefix) {
  std::vector<std::string> out;
  const char marker = options.marker_character();
  geo_terms::VisitCells(options, QueryCells(options, region),
                        [&](S2CellId id, bool covering) {
                          out.push_back(GeoTerm(prefix, id, covering, marker));
                        });
  return out;
}

inline std::vector<std::string> BinaryTerms(
  const std::vector<std::string>& s2_terms, char marker = '$',
  std::string_view prefix = {}) {
  std::vector<std::string> out;
  out.reserve(s2_terms.size());
  for (std::string_view term : s2_terms) {
    SDB_ASSERT(term.starts_with(prefix));
    term.remove_prefix(prefix.size());
    const bool covering = !term.empty() && term.front() == marker;
    if (covering) {
      term.remove_prefix(1);
    }
    out.push_back(GeoTerm(prefix, S2CellId::FromToken(term), covering, marker));
  }
  return out;
}

inline bool StartsWithTerms(const std::vector<std::string>& actual,
                            const std::vector<std::string>& s2_terms) {
  const auto expected = BinaryTerms(s2_terms);
  return expected.size() <= actual.size() &&
         std::equal(expected.begin(), expected.end(), actual.begin());
}

}  // namespace irs::tests
