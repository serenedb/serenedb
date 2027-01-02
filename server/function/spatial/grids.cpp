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

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <numbers>
#include <string_view>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"

namespace duckdb {
namespace {

using irs::geo::Box;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Point;
using irs::geo::ShapeWriter;

struct Range {
  int64_t first;
  int64_t last;
};

struct Cell {
  int32_t column;
  int32_t row;
};

struct SquareGrid {
  static constexpr std::string_view kName = "ST_SquareGrid";
  static constexpr std::string_view kCellName = "ST_Square";

  std::array<Point, 5> Ring(const Point& origin, Cell cell) const noexcept {
    const auto left = origin.x + size * cell.column;
    const auto right = origin.x + size * (cell.column + 1.0);
    const auto low = origin.y + size * cell.row;
    const auto high = origin.y + size * (cell.row + 1.0);
    return {
      {{left, low}, {left, high}, {right, high}, {right, low}, {left, low}}};
  }

  Range Columns(const Box& box) const noexcept {
    return {static_cast<int64_t>(std::floor(box.low.x / size)),
            static_cast<int64_t>(std::floor(box.high.x / size))};
  }
  Range Rows(const Box& box, int64_t) const noexcept {
    return {static_cast<int64_t>(std::floor(box.low.y / size)),
            static_cast<int64_t>(std::floor(box.high.y / size))};
  }

  double size;
};

struct HexagonGrid {
  static constexpr std::string_view kName = "ST_HexagonGrid";
  static constexpr std::string_view kCellName = "ST_Hexagon";
  static constexpr double kHalfHeight = std::numbers::sqrt3 / 2;

  static double ShiftOf(int64_t column) noexcept {
    return column % 2 == 0 ? 0 : 0.5;
  }

  std::array<Point, 7> Ring(const Point& origin, Cell cell) const noexcept {
    const auto height = 2 * kHalfHeight * size;
    const Point center{origin.x + 1.5 * size * cell.column,
                       origin.y + height * (cell.row + ShiftOf(cell.column))};
    const auto at = [&](double x, double y) {
      return Point{center.x + size * x, center.y + size * y};
    };
    return {at(-1, 0), at(-0.5, -kHalfHeight), at(0.5, -kHalfHeight),
            at(1, 0),  at(0.5, kHalfHeight),   at(-0.5, kHalfHeight),
            at(-1, 0)};
  }

  Range Columns(const Box& box) const noexcept {
    const auto step = 1.5 * size;
    return {static_cast<int64_t>(std::ceil((box.low.x - size) / step)),
            static_cast<int64_t>(std::floor((box.high.x + size) / step))};
  }
  Range Rows(const Box& box, int64_t column) const noexcept {
    const auto height = 2 * kHalfHeight * size;
    const auto shift = ShiftOf(column) - 0.5;
    return {static_cast<int64_t>(std::floor(box.low.y / height - shift)),
            static_cast<int64_t>(std::floor(box.high.y / height - shift))};
  }

  double size;
};

template<typename Ring>
void WriteCell(const Ring& ring, ShapeWriter& writer) {
  writer.Begin({GeometryType::POLYGON, VertexType::XY}, 1);
  writer.Part(irs::geo::VerticesOf(ring));
  writer.End();
}

template<typename Grid>
void MakeCells(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  Evaluate<string_t, double, int32_t, int32_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](double size, int32_t column, int32_t row, const GeometryRow& origin) {
      const auto vertex = RequirePoint(origin, Grid::kCellName);
      if (vertex.empty) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(Grid::kCellName, ": the origin of a grid is not empty"));
      }
      WriteCell(Grid{size}.Ring(vertex.Place(), {column, row}), writer);
      return writer.Finish();
    });
}

template<typename Grid>
void CheckCells(const Grid& grid, const Box& bounds) {
  constexpr double kMostCells = 1e8;
  constexpr double kMostIndex = 2147483647;
  const auto wide = (bounds.high.x - bounds.low.x) / grid.size;
  const auto high = (bounds.high.y - bounds.low.y) / grid.size;
  if (!((wide + 1) * (high + 1) < kMostCells) ||
      !(bounds.Magnitude() / grid.size < kMostIndex)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG(Grid::kName, ": cells of size ", grid.size,
                            " are too small for these bounds"));
  }
}

template<typename Grid>
void ListCells(DataChunk& args, ExpressionState&, Vector& result) {
  auto& fields = StructVector::GetEntries(ListVector::GetChildMutable(result));
  ShapeWriter writer{StringVector::GetStringHeap(fields[0])};
  irs::geo::PlaneShape shape;
  Evaluate<list_entry_t, double, GeometryRow>(
    ArgumentsOf(args), args.size(), result,
    [&](double size, const GeometryRow& bounds) -> list_entry_t {
      if (!(size > 0)) {
        return {};
      }
      shape.Read(bounds);
      shape.CheckCoordinates(Grid::kName);
      if (shape.IsEmpty()) {
        return {};
      }
      const Grid grid{size};
      const auto& box = shape.Bounds();
      CheckCells(grid, box);
      const auto columns = grid.Columns(box);
      idx_t cells = 0;
      for (auto column = columns.first; column <= columns.last; ++column) {
        const auto rows = grid.Rows(box, column);
        cells += rows.last - rows.first + 1;
      }
      const auto list = ListVector::Extend(result, cells);
      auto* to_shape =
        FlatVector::GetDataMutableUnsafe<string_t>(fields[0]) + list.offset;
      auto* to_column =
        FlatVector::GetDataMutableUnsafe<int32_t>(fields[1]) + list.offset;
      auto* to_row =
        FlatVector::GetDataMutableUnsafe<int32_t>(fields[2]) + list.offset;
      for (auto column = columns.first; column <= columns.last; ++column) {
        const auto rows = grid.Rows(box, column);
        for (auto row = rows.first; row <= rows.last; ++row) {
          const Cell cell{static_cast<int32_t>(column),
                          static_cast<int32_t>(row)};
          WriteCell(grid.Ring({0, 0}, cell), writer);
          *to_shape++ = writer.Finish();
          *to_column++ = cell.column;
          *to_row++ = cell.row;
        }
      }
      return list;
    });
}

template<typename Grid>
ScalarFunction OneCell() {
  return MakeGeoFunction(
    kPlaneAxes,
    {Number("size"), Integer("cell_i"), Integer("cell_j"), OriginParameter()},
    LogicalType::GEOMETRY(), MakeCells<Grid>);
}

template<typename Grid>
ScalarFunction AllCells() {
  return MakeGeoFunction(
    kPlaneAxes, {Number("size"), Geom("bounds")},
    LogicalType::LIST(LogicalType::STRUCT({{"geom", LogicalType::GEOMETRY()},
                                           {"i", LogicalType::INTEGER},
                                           {"j", LogicalType::INTEGER}})),
    ListCells<Grid>);
}

}  // namespace

ScalarFunction StSquareFun::GetFunction() { return OneCell<SquareGrid>(); }

ScalarFunction StHexagonFun::GetFunction() { return OneCell<HexagonGrid>(); }

ScalarFunction SdbSquareGridFun::GetFunction() {
  return AllCells<SquareGrid>();
}

ScalarFunction SdbHexagonGridFun::GetFunction() {
  return AllCells<HexagonGrid>();
}

}  // namespace duckdb
