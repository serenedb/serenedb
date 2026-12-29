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

#include "iresearch/search/filters/geo.hpp"

#include <simdjson.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "examples.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/tokenizers/geo.hpp"
#include "iresearch/formats/column/writer.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/shape_text_reader.hpp"
#include "iresearch/vector/string.hpp"
#include "segments.hpp"

// This example demonstrates iresearch's geospatial filter:
//   1. Index a corpus of points (GeoJSON) with the geojson analyzer
//   2. Find the points near another one, in a ring around it, or in a polygon
//
// The analyzer turns a shape into the cells of a grid that it touches. A
// filter takes the cells near the shape asked for, and a check of the caller,
// which decides about every shape found there.

namespace {

// The column of the stored shapes: the filter reads it back to check each
// candidate, since cells are an approximation.
inline constexpr irs::field_id kGeoColumnId = 1;

// A geo field that tokenizes a GeoJSON shape (text) into cells. The
// analyzer is constructed once per field instance; Fill() is driven per
// document with the shape text to index.
struct GeoField {
  irs::field_id id{kGeoColumnId};
  std::string_view shape_text;
  irs::analysis::Tokenizer::ptr analyzer{irs::analysis::GeoJsonTokenizer::Make(
    irs::analysis::GeoJsonTokenizer::Options{},
    {.input = duckdb::LogicalTypeId::VARCHAR,
     .cache = irs::Runtime::Get().SharedObjects()})};

  irs::field_id Id() const noexcept { return id; }

  irs::IndexFeatures GetIndexFeatures() const noexcept {
    return irs::IndexFeatures::None;
  }

  irs::analysis::Tokenizer& GetTokens() const { return *analyzer; }

  std::string_view Value() const noexcept { return shape_text; }
};

bool InsertTokens(const irs::SegmentWriter::Batch& doc, const auto& field) {
  const duckdb::string_t value{field.Value().data(),
                               static_cast<uint32_t>(field.Value().size())};
  const irs::doc_id_t doc_id = doc.DocId();
  return doc.WithTokens(
    field.Id(), irs::StringLayout::kStrings, field.GetIndexFeatures(), nullptr,
    [&](irs::FieldInverter& fld, irs::TokenSink& w) {
      fld.Configure(field.GetTokens().Traits());
      field.GetTokens().Fill(value, doc_id, w, {fld.Layout()});
    });
}

// Append one BLOB row (the GeoJSON source text of the shape) to the column that
// the filter's check reads.
void AppendStoredShape(irs::ColumnWriter& cw, irs::doc_id_t doc,
                       std::string_view shape) {
  duckdb::Vector v{duckdb::LogicalType::BLOB, /*capacity=*/1};
  auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
  slots[0] =
    duckdb::StringVector::AddStringOrBlob(v, shape.data(), shape.size());
  duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
  cw.Append(static_cast<uint32_t>(doc), v, /*count=*/1);
}

// A single corpus entry: row name plus the GeoJSON geometry text.
struct GeoEntry {
  std::string name;
  std::string geometry;
};

std::vector<GeoEntry> ParseCorpus(std::string_view json) {
  std::string buffer{json};
  buffer.append(simdjson::SIMDJSON_PADDING, '\0');
  simdjson::dom::parser parser;
  std::vector<GeoEntry> entries;
  for (auto element : parser.parse(buffer.data(), json.size())) {
    GeoEntry entry;
    entry.name = std::string{std::string_view{element["name"]}};
    entry.geometry = simdjson::to_string(element["geometry"]);
    entries.emplace_back(std::move(entry));
  }
  return entries;
}

// 28 named points around central Moscow (lat/lon). The first 16 cluster
// tightly around a single intersection (~50m radius), the next ~5 sit a
// few hundred meters out, and the remainder are kilometers away. Plenty
// of variety for both radius and polygon queries.
constexpr std::string_view kCorpus = R"([
  { "name": "A", "geometry": { "type": "Point", "coordinates": [37.615895, 55.7039  ] } },
  { "name": "B", "geometry": { "type": "Point", "coordinates": [37.615315, 55.703915] } },
  { "name": "C", "geometry": { "type": "Point", "coordinates": [37.61509,  55.703537] } },
  { "name": "D", "geometry": { "type": "Point", "coordinates": [37.614183, 55.703806] } },
  { "name": "E", "geometry": { "type": "Point", "coordinates": [37.613792, 55.704405] } },
  { "name": "F", "geometry": { "type": "Point", "coordinates": [37.614956, 55.704695] } },
  { "name": "G", "geometry": { "type": "Point", "coordinates": [37.616297, 55.704831] } },
  { "name": "H", "geometry": { "type": "Point", "coordinates": [37.617053, 55.70461 ] } },
  { "name": "I", "geometry": { "type": "Point", "coordinates": [37.61582,  55.704459] } },
  { "name": "J", "geometry": { "type": "Point", "coordinates": [37.614634, 55.704338] } },
  { "name": "K", "geometry": { "type": "Point", "coordinates": [37.613121, 55.704193] } },
  { "name": "L", "geometry": { "type": "Point", "coordinates": [37.614135, 55.703298] } },
  { "name": "M", "geometry": { "type": "Point", "coordinates": [37.613663, 55.704002] } },
  { "name": "N", "geometry": { "type": "Point", "coordinates": [37.616522, 55.704235] } },
  { "name": "O", "geometry": { "type": "Point", "coordinates": [37.615508, 55.704172] } },
  { "name": "P", "geometry": { "type": "Point", "coordinates": [37.614629, 55.704081] } },
  { "name": "Q", "geometry": { "type": "Point", "coordinates": [37.610235, 55.709754] } },
  { "name": "R", "geometry": { "type": "Point", "coordinates": [37.605,    55.707917] } },
  { "name": "S", "geometry": { "type": "Point", "coordinates": [37.545776, 55.722083] } },
  { "name": "T", "geometry": { "type": "Point", "coordinates": [37.559509, 55.715895] } },
  { "name": "U", "geometry": { "type": "Point", "coordinates": [37.701645, 55.832144] } },
  { "name": "V", "geometry": { "type": "Point", "coordinates": [37.73735,  55.816715] } },
  { "name": "W", "geometry": { "type": "Point", "coordinates": [37.75589,  55.798193] } },
  { "name": "X", "geometry": { "type": "Point", "coordinates": [37.659073, 55.843711] } },
  { "name": "Y", "geometry": { "type": "Point", "coordinates": [37.778549, 55.823659] } },
  { "name": "Z", "geometry": { "type": "Point", "coordinates": [37.729797, 55.853733] } },
  { "name": "1", "geometry": { "type": "Point", "coordinates": [37.608261, 55.784682] } },
  { "name": "2", "geometry": { "type": "Point", "coordinates": [37.525177, 55.802825] } }
])";

// Build a tiny index from the corpus above.
examples::Segments BuildIndex(std::string_view root,
                              const std::vector<GeoEntry>& docs,
                              std::vector<std::string>& names_out) {
  examples::Segments segments{root};

  GeoField geo;

  {
    auto trx = segments.Session();
    irs::ColumnWriter* geo_cw = nullptr;
    for (const auto& entry : docs) {
      names_out.emplace_back(entry.name);

      geo.shape_text = entry.geometry;
      auto doc = trx.Insert();
      InsertTokens(doc, geo);

      if (geo_cw == nullptr) {
        geo_cw =
          &doc.Columns()->OpenColumn(kGeoColumnId, duckdb::LogicalType::BLOB);
      }
      AppendStoredShape(*geo_cw, doc.DocId(), geo.shape_text);
    }
    segments.Add(trx.Flush(true));
  }
  return segments;
}

// Run a prepared filter over all segments, collect names of matching docs.
std::vector<std::string> RunFilter(std::span<const irs::SegmentView> reader,
                                   const irs::Filter& filter,
                                   const std::vector<std::string>& names) {
  // Nothing here scores, so there is no collector and no statistics.
  std::vector<irs::QueryBuilder::ptr> queries;
  queries.reserve(reader.size());
  for (auto& segment : reader) {
    queries.emplace_back(filter.PrepareSegment(segment, {}));
  }
  std::vector<std::string> hits;
  for (size_t seg = 0; seg != queries.size(); ++seg) {
    auto& query = queries[seg];
    if (!query) {
      continue;
    }
    auto plan = query->PlanDocs({});
    if (!plan) {
      continue;
    }
    // The bitset path writes past the count it produced, so the buffer
    // carries slack beyond the window it is asked for.
    constexpr auto kWindow = irs::doc_limits::kMinCapacity;
    irs::SlackBuf<irs::doc_id_t, kWindow, irs::doc_limits::kDocsSlack> docs;
    const irs::doc_id_t end = reader[seg].Docs();
    for (auto min = irs::doc_limits::kMin; min < end; min += kWindow) {
      const auto max = std::min<irs::doc_id_t>(min + kWindow, end);
      const auto n = plan->Run(min, max, docs.data());
      for (uint32_t i = 0; i != n; ++i) {
        const uint32_t idx = docs[i];
        if (idx < names.size()) {
          hits.push_back(names[idx]);
        }
      }
    }
  }
  return hits;
}

void PrintHits(std::string_view label, const std::vector<std::string>& hits) {
  std::cout << label << ": " << hits.size() << " hit(s)";
  if (!hits.empty()) {
    std::cout << " -- {";
    for (size_t i = 0; i < hits.size(); ++i) {
      if (i) {
        std::cout << ", ";
      }
      std::cout << hits[i];
    }
    std::cout << "}";
  }
  std::cout << "\n";
}

const irs::geo::Globe kEarth{irs::geo::Spheroid{6378137, 1 / 298.257223563}};

// Accepts the shapes whose distance to another one is in a range of meters.
class InRing final : public irs::GeoCheck {
 public:
  InRing(std::string shape, double from, double to)
    : _shape{std::move(shape)}, _from{from}, _to{to} {}

  std::unique_ptr<Worker> Start() const final {
    return std::make_unique<RingWorker>(*this);
  }

  bool Equals(const irs::GeoCheck& other) const final {
    const auto* ring = dynamic_cast<const InRing*>(&other);
    return ring && ring->_shape == _shape && ring->_from == _from &&
           ring->_to == _to;
  }

 private:
  class RingWorker final : public Worker {
   public:
    explicit RingWorker(const InRing& ring) : _ring{ring} {
      _center.Read(irs::geo::GeometryRow{duckdb::string_t{ring._shape}});
    }

    void Check(std::span<const irs::bytes_view> texts, bool* matches) final {
      for (size_t i = 0; i != texts.size(); ++i) {
        const auto shape = _reader.Read(irs::ViewCast<char>(texts[i]), _heap);
        matches[i] = shape && IsInRing(*shape);
      }
    }

   private:
    bool IsInRing(const duckdb::string_t& shape) {
      _found.Read(irs::geo::GeometryRow{shape});
      const auto within = [&](double distance) {
        return _distance.Within(kEarth, _center, _found, distance,
                                /*use_spheroid=*/true);
      };
      return within(_ring._to) && (_ring._from == 0 || !within(_ring._from));
    }

    const InRing& _ring;
    irs::geo::ShapeTextReader _reader{{}};
    duckdb::StringHeap _heap;
    irs::geo::GlobeShape _center;
    irs::geo::GlobeShape _found;
    irs::geo::GlobeDistance _distance;
  };

  std::string _shape;
  double _from;
  double _to;
};

irs::GeoFilter Around(std::string_view geojson, double from, double to) {
  duckdb::StringHeap heap;
  const auto shape = irs::geo::ShapeTextReader{{}}.Read(geojson, heap);
  irs::GeoFilter filter;
  *filter.mutable_field_id() = kGeoColumnId;
  auto& options = *filter.mutable_options();
  options.cells = irs::geo::CellSearch::OnGlobe(
    irs::geo::GeoOptions{}.Cells(/*points_only=*/false),
    irs::geo::GeometryRow{*shape}, irs::geo::Extent::Shape,
    kEarth.ReachOf(to, /*use_spheroid=*/true));
  const auto markers = options.cells->Markers();
  options.markers.assign(markers.begin(), markers.end());
  options.store_field_id = kGeoColumnId;
  options.check = std::make_shared<InRing>(shape->GetString(), from, to);
  return filter;
}

}  // namespace

int GeoMain() {
  irs::Runtime runtime;

  // Nested scope so the reader destructs before the runtime.
  {
    auto docs = ParseCorpus(kCorpus);
    std::vector<std::string> names;

    auto reader = BuildIndex("memory://geo", docs, names);
    std::cout << "Indexed " << reader.Docs() << " points across "
              << reader.size() << " segment(s).\n\n";

    std::cout << "=== Within 300 m of a point ===\n";
    PrintHits(
      "[37.607768, 55.70892], 300 m",
      RunFilter(
        reader,
        Around(R"({"type": "Point", "coordinates": [37.607768, 55.70892]})", 0,
               300),
        names));

    std::cout << "\n=== In a ring around a point ===\n";
    PrintHits(
      "[37.615, 55.704], more than 1 km and at most 5 km",
      RunFilter(reader,
                Around(R"({"type": "Point", "coordinates": [37.615, 55.704]})",
                       1000, 5000),
                names));

    std::cout << "\n=== In a polygon ===\n";
    PrintHits("polygon over the central cluster",
              RunFilter(reader,
                        Around(R"({"type": "Polygon", "coordinates": [[
                          [37.6130, 55.7030], [37.6175, 55.7030],
                          [37.6175, 55.7050], [37.6130, 55.7050],
                          [37.6130, 55.7030]]]})",
                               0, 0),
                        names));
  }

  return 0;
}
