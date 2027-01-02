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
#include <span>
#include <vector>

#include "iresearch/utils/geo/box_clipper.hpp"
#include "iresearch/utils/geo/dissolve.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/ring_clipper.hpp"
#include "iresearch/utils/geo/validity.hpp"

namespace irs::geo {

struct Tile {
  Box bounds;
  int32_t extent;
  int32_t buffer;
  bool clips;
};

class TileShaper {
 public:
  void Compute(const GeometryRow& row, const Tile& tile, PlaneResult& result);

 private:
  class Placing;

  void AddPoints(const Box* box, PlaneResult& result) const;
  void AddLines(const Box* box, PlaneResult& result);
  void ClipAreas(const Box& box);
  void AddAreas(const Box* box, PlaneResult& result);

  ShapeLayers _layers{Heights::Drop};
  PlaneShape _placed;
  PlaneShape _cut;
  RingClipper _ring_clipper;
  Validity _validity;
  Dissolver _dissolver;
  LineSet _lines;
  LineSet _clipped;
};

class TileCommands {
 public:
  enum class Type : uint32_t {
    Unknown = 0,
    Points = 1,
    Lines = 2,
    Areas = 3,
  };

  void Clear() {
    _commands.clear();
    _type = Type::Unknown;
    _at = {};
  }

  std::span<const uint32_t> Commands() const noexcept { return _commands; }
  Type OfType() const noexcept { return _type; }

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

 private:
  struct Cell {
    int32_t x = 0;
    int32_t y = 0;
  };

  enum class Command : uint32_t {
    MoveTo = 1,
    LineTo = 2,
    ClosePath = 7,
  };

  void Add(Command command, uint32_t count);
  void MoveBy(const Vertices& vertices, duckdb::idx_t first,
              duckdb::idx_t count);

  ScratchVector<uint32_t> _commands;
  Type _type = Type::Unknown;
  Cell _at;
};

}  // namespace irs::geo
