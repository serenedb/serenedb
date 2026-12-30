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

#include "iresearch/utils/geo/shape_text_reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/strip.h>

#include <span>
#include <utility>

#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"

namespace irs::geo {
namespace {

const duckdb::JSONNode* FieldAt(const duckdb::JSONNode& root,
                                std::span<const std::string> path) {
  const auto* node = &root;
  for (const auto& key : path) {
    node = node && node->type == duckdb::JSONValueType::OBJECT ? node->Get(key)
                                                               : nullptr;
  }
  return node;
}

}  // namespace

std::optional<duckdb::string_t> ShapeTextReader::ReadCoordinates(
  std::string_view text, duckdb::StringHeap& heap) {
  duckdb::JSONParseError error;
  const auto* root = _parser.ParseBorrowed(text.data(), text.size(), error);
  if (!root) {
    return std::nullopt;
  }
  const duckdb::JSONNode* latitude = nullptr;
  const duckdb::JSONNode* longitude = nullptr;
  if (!_options.latitude.empty()) {
    latitude = FieldAt(*root, _options.latitude);
    longitude = FieldAt(*root, _options.longitude);
  } else if (root->type == duckdb::JSONValueType::ARRAY && root->size == 2) {
    latitude = root->First();
    longitude = latitude->Next();
    if (_options.format == ShapeTextOptions::Format::GeoJson) {
      std::swap(latitude, longitude);
    }
  }
  if (!latitude || !longitude || !latitude->IsNumber() ||
      !longitude->IsNumber()) {
    return std::nullopt;
  }
  return ShapeWriter{heap}.Point(
    {longitude->GetNumber(), latitude->GetNumber()});
}

std::optional<duckdb::string_t> ShapeTextReader::Read(
  std::string_view text, duckdb::StringHeap& heap) {
  std::optional<duckdb::string_t> shape;
  if (_options.format == ShapeTextOptions::Format::Coordinates ||
      absl::StartsWith(absl::StripLeadingAsciiWhitespace(text), "[")) {
    shape = ReadCoordinates(text, heap);
  } else {
    duckdb::string_t read;
    if (_geojson.ReadPlain(text, heap, read) ||
        ((!absl::StrContains(text, "\"crs\"") || !HasProjectedSrid(text)) &&
         _geojson.ReadText(text, heap, read, _error))) {
      shape = read;
    }
  }
  if (!shape || !TryOntoGlobe(*shape, heap, _error)) {
    return std::nullopt;
  }
  const GeometryRow row{*shape};
  switch (_options.part) {
    case ShapeTextOptions::Part::Shape:
      return shape;
    case ShapeTextOptions::Part::Point:
      return row.IsPoint() ? shape : std::nullopt;
    case ShapeTextOptions::Part::Centroid:
      break;
  }
  if (row.IsPoint()) {
    return shape;
  }
  _shape.Read(row);
  const auto centroid = CentroidOnGlobe(_shape);
  return centroid ? std::optional{ShapeWriter{heap}.Point(*centroid)}
                  : std::nullopt;
}

}  // namespace irs::geo
