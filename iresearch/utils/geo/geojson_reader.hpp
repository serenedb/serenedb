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

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/json/document.hpp"

namespace irs::geo {

class PlainGeoJson {
 public:
  bool Scan(std::string_view text);
  bool ScanFirst(std::string_view text);
  void Write(ShapeWriter& writer) const;

 private:
  void SkipSpace() noexcept;
  bool Take(char wanted) noexcept;
  bool Take(std::string_view wanted) noexcept;
  bool TakeType() noexcept;
  bool TakeNumber();
  bool TakePosition();
  bool TakePositions(uint32_t least, bool is_ring);
  bool TakeLines(uint32_t least, bool is_ring);
  template<typename Item>
  uint32_t TakeList(Item&& item);

  const char* _at = nullptr;
  const char* _end = nullptr;
  std::vector<double> _numbers;
  std::vector<uint32_t> _lines;
  std::vector<uint32_t> _polygons;
  uint32_t _axes = 0;
  duckdb::GeometryType _type = duckdb::GeometryType::INVALID;
};

class GeoJsonReader {
 public:
  static bool IsShape(const duckdb::JSONNode& value);
  static std::optional<uint32_t> SridOf(const duckdb::JSONNode& value);
  static std::optional<uint32_t> SridOfText(std::string_view text);

  std::optional<duckdb::ParsedShape> Read(const duckdb::JSONNode& value,
                                          duckdb::StringHeap& heap,
                                          duckdb::ShapeError& error);
  std::optional<duckdb::ParsedShape> ReadText(std::string_view text,
                                              duckdb::StringHeap& heap,
                                              duckdb::ShapeError& error);
  std::optional<duckdb::ParsedShape> ReadFirstPlain(std::string_view text,
                                                    duckdb::StringHeap& heap);

 private:
  bool Shape(const duckdb::JSONNode& value);
  bool Points(const duckdb::JSONNode& points, std::string_view name);
  bool Line(const duckdb::JSONNode& positions, std::string_view name);
  bool Ring(const duckdb::JSONNode& positions, std::string_view name);
  bool Rings(const duckdb::JSONNode& rings, std::string_view name);
  bool Positions(const duckdb::JSONNode& positions, std::string_view name);
  bool Position(const duckdb::JSONNode& position, std::string_view name);
  bool Fail(std::string_view message);
  duckdb::ParsedShape TakePlain(duckdb::StringHeap& heap);
  duckdb::string_t TakeShape(duckdb::StringHeap& heap);

  PlainGeoJson _plain;
  duckdb::JSONTreeParser _parser{duckdb::JSON_TYPE_READ_FLAGS};
  duckdb::StringHeap _heap;
  ShapeWriter _writer{_heap};
  Columns _vertices;
  std::string _error;
  duckdb::VertexType _axes = duckdb::VertexType::XY;
};

}  // namespace irs::geo
