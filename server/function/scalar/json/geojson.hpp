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

#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/utils/json/document.hpp"

namespace duckdb {

class GeoJSONReader {
 public:
  static bool IsShape(const JSONNode& value);
  static std::optional<uint32_t> SridOf(const JSONNode& value);

  bool Read(const JSONNode& value, Vector& target, string_t& result,
            std::string& error);

 private:
  bool Shape(const JSONNode& value);
  bool Lines(const JSONNode& lines, std::string_view name);
  bool Positions(const JSONNode& positions, std::string_view name);
  bool Position(const JSONNode& position, std::string_view name);
  bool Fail(std::string_view message);

  StringHeap _heap;
  irs::geo::ShapeWriter _writer{_heap};
  irs::geo::Columns _vertices;
  std::string _error;
  VertexType _axes = VertexType::XY;
};

}  // namespace duckdb
