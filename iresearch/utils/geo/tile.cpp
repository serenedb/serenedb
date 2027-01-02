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

#include "iresearch/utils/geo/tile.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"

namespace irs::geo {
namespace {

using enum duckdb::GeometryType;

Point Rounded(const Point& point) noexcept {
  return {std::rint(point.x), std::rint(point.y)};
}

bool IsBetween(const Point& from, const Point& middle, const Point& to) {
  const auto along = (middle.x - from.x) * (to.x - middle.x) +
                     (middle.y - from.y) * (to.y - middle.y);
  return along > 0 && Side(from, middle, to) == 0;
}

void AddCorner(const Point& point, LineSet& line) {
  if (line.OpenSize() != 0 && line.At(line.VertexCount() - 1) == point) {
    return;
  }
  const auto last = line.VertexCount() - 1;
  if (line.OpenSize() > 1 &&
      IsBetween(line.At(last - 1), line.At(last), point)) {
    line.DropLast();
  }
  line.Add(point, 0);
}

void CloseLine(LineSet& line) {
  if (line.OpenSize() > 1) {
    line.Close({});
  } else {
    line.DropOpen();
  }
}

[[noreturn]] IRS_NO_INLINE void ThrowBeyondTile(double value) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("coordinate ", absl::StrFormat("%.17g", value),
                          " is out of range for a vector tile"));
}

}  // namespace

class TileShaper::Placing {
 public:
  Placing(const Tile& tile, const Box* clip, PlaneShape& placed) noexcept
    : _placed{placed},
      _clip{clip ? std::optional{clip->Grown(1)} : std::nullopt},
      _x_scale{tile.extent / (tile.bounds.high.x - tile.bounds.low.x)},
      _y_scale{tile.extent / (tile.bounds.high.y - tile.bounds.low.y)},
      _x_shift{-tile.bounds.low.x * _x_scale},
      _y_shift{-tile.bounds.high.y * _y_scale} {}

  void Read(const PlaneShape& shape) {
    ForEachPolygon(shape.Runs(), [&](std::span<const Run> rings) {
      if (IsAside(rings[0].box)) {
        return true;
      }
      _placed.Begin({POLYGON, duckdb::VertexType::XY},
                    static_cast<uint32_t>(rings.size()));
      for (const auto& ring : rings) {
        Add(shape, ring);
      }
      _placed.End();
      return true;
    });
    for (const auto& run : shape.Runs()) {
      if (run.IsRing() || IsAside(run.box)) {
        continue;
      }
      _placed.Begin({run.role == Role::Line ? LINESTRING : MULTIPOINT,
                     duckdb::VertexType::XY},
                    run.role == Role::Line ? 1 : run.size);
      Add(shape, run);
      _placed.End();
    }
  }

 private:
  Point CellOf(const Point& point) const noexcept {
    return Rounded(
      {point.x * _x_scale + _x_shift, point.y * _y_scale + _y_shift});
  }

  bool IsAside(const Box& box) const noexcept {
    return _clip && !_clip->Meets(Box::Of(CellOf(box.low), CellOf(box.high)));
  }

  uint8_t SidesOf(const Point& cell) const noexcept {
    return _clip ? uint8_t{cell.x < _clip->low.x} |
                     uint8_t{cell.x > _clip->high.x} << 1 |
                     uint8_t{cell.y < _clip->low.y} << 2 |
                     uint8_t{cell.y > _clip->high.y} << 3
                 : 0;
  }

  void Add(const PlaneShape& shape, const Run& run) {
    _line.Clear(/*has_z=*/false);
    for (auto at = run.first; at != run.first + run.size; ++at) {
      const auto cell = CellOf(shape.At(at));
      if (run.role == Role::Point) {
        _line.AddUnlessRepeated(cell, 0);
        continue;
      }
      if (const auto sides = SidesOf(cell);
          sides != 0 && _line.OpenSize() > 1) {
        const auto last = _line.VertexCount() - 1;
        if ((sides & SidesOf(_line.At(last)) & SidesOf(_line.At(last - 1))) !=
            0) {
          _line.DropLast();
        }
      }
      AddCorner(cell, _line);
    }
    _placed.Part(PlaneResult::VerticesOf(_line, 0, _line.VertexCount()));
  }

  PlaneShape& _placed;
  std::optional<Box> _clip;
  double _x_scale;
  double _y_scale;
  double _x_shift;
  double _y_shift;
  LineSet _line;
};

void TileShaper::AddPoints(const Box* box, PlaneResult& result) const {
  auto& points = result.Points();
  for (uint32_t at = 0; at != _placed.VertexCount(); ++at) {
    const auto point = _placed.At(at);
    const bool is_inside =
      !box || (point.x > box->low.x && point.x < box->high.x &&
               point.y > box->low.y && point.y < box->high.y);
    if (is_inside) {
      points.AddUnlessRepeated(point, 0);
    }
  }
}

void TileShaper::AddLines(const Box* box, PlaneResult& result) {
  auto& lines = result.Lines();
  if (!box) {
    for (const auto& run : _placed.Runs()) {
      for (auto at = run.first; at != run.first + run.size; ++at) {
        AddCorner(_placed.At(at), lines);
      }
      CloseLine(lines);
    }
    return;
  }
  _clipped.Clear(false);
  BoxClipper::ClipLines(_placed, *box, _clipped);
  for (const auto& line : _clipped.Lines()) {
    for (auto at = line.first; at <= line.Last(); ++at) {
      AddCorner(Rounded(_clipped.At(at)), lines);
    }
    CloseLine(lines);
  }
}

void TileShaper::ClipAreas(const Box& box) {
  constexpr uint32_t kSmallestRing = 4;
  _cut.Clear();
  ForEachPolygon(_placed.Runs(), [&](std::span<const Run> polygon) {
    _clipped.Clear(/*has_z=*/false);
    for (const auto& ring : polygon) {
      if (box.Covers(ring.box)) {
        _clipped.Add(_placed.Xs() + ring.first, _placed.Ys() + ring.first,
                     nullptr, ring.size);
      } else {
        for (const auto& vertex : _ring_clipper.Clip(_placed, ring, box)) {
          AddCorner(Rounded(vertex.at), _clipped);
        }
      }
      if (_clipped.OpenSize() >= kSmallestRing) {
        _clipped.Close({});
      } else if (ring.role == Role::Shell) {
        return true;
      } else {
        _clipped.DropOpen();
      }
    }
    const auto rings = _clipped.Lines();
    _cut.Begin({POLYGON, duckdb::VertexType::XY},
               static_cast<uint32_t>(rings.size()));
    for (const auto& ring : rings) {
      _cut.Part(PlaneResult::VerticesOf(_clipped, ring.first, ring.size));
    }
    _cut.End();
    return true;
  });
}

void TileShaper::AddAreas(const Box* box, PlaneResult& result) {
  if (box) {
    ClipAreas(*box);
  }
  const auto& areas = box ? _cut : _placed;
  if (areas.IsEmpty()) {
    return;
  }
  if (_validity.Check(areas)) {
    _lines.Clear(/*has_z=*/false);
    for (const auto& run : areas.Runs()) {
      _lines.Add(areas.Xs() + run.first, areas.Ys() + run.first, nullptr,
                 run.size);
      _lines.Close({.area_on_right = 1, .is_ring = true});
    }
    _dissolver.Fill(_lines, FillRule::Odd,
                    {.kind = Noding::Kind::Grid, .size = 1}, result);
    return;
  }
  auto& rings = result.Rings();
  ForEachPolygon(areas.Runs(), [&](std::span<const Run> polygon) {
    for (const auto& ring : polygon) {
      rings.Add(areas.Xs() + ring.first, areas.Ys() + ring.first, nullptr,
                ring.size);
      const bool is_hole = ring.role == Role::Hole;
      if (areas.TurnsCounterClockwise(ring) != is_hole) {
        rings.ReverseOpen();
      }
      rings.Close({.is_ring = true, .is_hole = is_hole});
    }
    result.ClosePolygon(static_cast<uint32_t>(polygon.size()));
    return true;
  });
}

void TileShaper::Compute(const GeometryRow& row, const Tile& tile,
                         PlaneResult& result) {
  result.Clear(/*has_z=*/false);
  _layers.Clear();
  row.Read(_layers);
  const auto& shape = _layers.Highest();
  if (shape.IsEmpty() || !shape.IsFinite()) {
    return;
  }
  const auto& [low, high] = shape.Bounds();
  constexpr double kSmallest = 0.5;
  const bool is_visible =
    shape.HasPoints() ||
    high.x - low.x >=
      kSmallest * (tile.bounds.high.x - tile.bounds.low.x) / tile.extent ||
    high.y - low.y >=
      kSmallest * (tile.bounds.high.y - tile.bounds.low.y) / tile.extent;
  if (!is_visible) {
    return;
  }
  const double extent = tile.extent;
  const double buffer = tile.buffer;
  const Box box{{-buffer, -extent - buffer}, {extent + buffer, buffer}};
  _placed.Clear();
  Placing{tile, tile.clips ? &box : nullptr, _placed}.Read(shape);
  if (_placed.IsEmpty()) {
    return;
  }
  const auto& bounds = _placed.Bounds();
  if (tile.clips && !(box.low.x <= box.high.x && box.Meets(bounds))) {
    return;
  }
  const auto* clip = tile.clips && !box.Covers(bounds) ? &box : nullptr;
  if (shape.HasAreas()) {
    AddAreas(clip, result);
    result.Rings().MirrorY();
  } else if (shape.HasLines()) {
    AddLines(clip, result);
    result.Lines().MirrorY();
  } else {
    AddPoints(clip, result);
    result.Points().MirrorY();
  }
}

void TileCommands::Add(Command command, uint32_t count) {
  constexpr uint32_t kMostParts = (1U << 29) - 1;
  if (count > kMostParts) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("a vector tile holds at most ", kMostParts,
                            " vertices of a line or ring"));
  }
  _commands.push_back(static_cast<uint32_t>(command) | count << 3);
}

void TileCommands::MoveBy(const Vertices& vertices, duckdb::idx_t first,
                          duckdb::idx_t count) {
  const auto cell_of = [](double value) {
    constexpr double kLow = std::numeric_limits<int32_t>::min();
    constexpr double kHigh = std::numeric_limits<int32_t>::max();
    if (!(value > kLow - 1 && value < kHigh + 1)) [[unlikely]] {
      ThrowBeyondTile(value);
    }
    return static_cast<int32_t>(value);
  };
  const auto step = [](int32_t from, int32_t to) {
    return duckdb::EncodingUtil::ZigZagEncode(static_cast<int32_t>(
      static_cast<uint32_t>(to) - static_cast<uint32_t>(from)));
  };
  const auto size = _commands.size();
  _commands.resize(size + 2 * count);
  auto* out = _commands.data() + size;
  auto from = _at;
  for (auto at = first; at != first + count; ++at) {
    const Cell to{cell_of(vertices.X(at)), cell_of(vertices.Y(at))};
    *out++ = step(from.x, to.x);
    *out++ = step(from.y, to.y);
    from = to;
  }
  _at = from;
}

void TileCommands::Begin(duckdb::GeometryShape shape, uint32_t) {
  switch (shape.type) {
    case POINT:
    case MULTIPOINT:
      _type = Type::Points;
      break;
    case LINESTRING:
    case MULTILINESTRING:
      _type = Type::Lines;
      break;
    case POLYGON:
    case MULTIPOLYGON:
      _type = Type::Areas;
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("a vector tile takes no GEOMETRYCOLLECTION"),
        ERR_HINT("ST_AsMVTGeom and ST_CollectionExtract keep the parts of one "
                 "kind."));
  }
}

void TileCommands::Part(const Vertices& vertices) {
  constexpr duckdb::idx_t kSmallestRing = 4;
  const auto count = vertices.size();
  switch (_type) {
    case Type::Points: {
      uint32_t points = 0;
      for (duckdb::idx_t at = 0; at != count; ++at) {
        points += !vertices.IsEmpty(at);
      }
      if (points == 0) {
        break;
      }
      Add(Command::MoveTo, points);
      for (duckdb::idx_t at = 0; at != count; ++at) {
        if (!vertices.IsEmpty(at)) {
          MoveBy(vertices, at, 1);
        }
      }
      break;
    }
    case Type::Lines:
      if (count > 1) {
        Add(Command::MoveTo, 1);
        MoveBy(vertices, 0, 1);
        Add(Command::LineTo, static_cast<uint32_t>(count - 1));
        MoveBy(vertices, 1, count - 1);
      }
      break;
    case Type::Areas:
      if (count >= kSmallestRing) {
        Add(Command::MoveTo, 1);
        MoveBy(vertices, 0, 1);
        Add(Command::LineTo, static_cast<uint32_t>(count - 2));
        MoveBy(vertices, 1, count - 2);
        Add(Command::ClosePath, 1);
      }
      break;
    case Type::Unknown:
      break;
  }
}

}  // namespace irs::geo
