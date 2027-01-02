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

#include <algorithm>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/outline.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

class Coverage {
 public:
  struct Side {
    bool IsForward() const noexcept { return from < to; }
    uint64_t Key() const noexcept { return KeyOf(from, to); }

    uint32_t from;
    uint32_t to;
    uint32_t vertex;
  };

  static uint64_t KeyOf(uint32_t left, uint32_t right) noexcept {
    return (uint64_t{std::min(left, right)} << 32) | std::max(left, right);
  }

  void Clear();
  void Add(const GeometryRow& row);
  void AddNothing();

  void Finish();

  uint32_t Rows() const noexcept {
    return static_cast<uint32_t>(_types.size());
  }
  bool HasAreas(uint32_t row) const noexcept { return !RunsOf(row).empty(); }
  bool IsArea(uint32_t row) const noexcept {
    return _types[row] == duckdb::GeometryType::POLYGON ||
           _types[row] == duckdb::GeometryType::MULTIPOLYGON;
  }

  const PlaneShape& Shape() const noexcept { return _shape; }
  uint32_t FirstRun(uint32_t row) const noexcept { return _first_runs[row]; }
  std::span<const Run> RunsOf(uint32_t row) const noexcept {
    return _shape.Runs().subspan(_first_runs[row],
                                 _first_runs[row + 1] - _first_runs[row]);
  }
  uint32_t RowOf(uint32_t run) const noexcept { return _row_of[run]; }

  bool IsAreaOnRight(uint32_t run) const {
    return _shape.IsCounterClockwise(run) ==
           (_shape.Runs()[run].role == Role::Hole);
  }

  uint32_t RunAt(uint32_t vertex) const noexcept { return _run_at[vertex]; }

  uint32_t IdOf(uint32_t vertex) const noexcept { return _ids[vertex]; }
  std::span<const uint32_t> VerticesAt(uint32_t id) const noexcept {
    return std::span{_order}.subspan(_first_at[id],
                                     _first_at[id + 1] - _first_at[id]);
  }
  std::span<const Point> Points() const noexcept { return _points; }
  std::span<const double> Zs() const noexcept { return _zs; }

  std::span<const Side> Sides() const noexcept { return _sides; }

  bool Unite(PlaneResult& result);

 private:
  PlaneShape _shape{Heights::Keep};
  std::vector<duckdb::GeometryType> _types;
  std::vector<uint32_t> _first_runs;
  std::vector<uint32_t> _row_of;
  std::vector<uint32_t> _run_at;
  std::vector<uint32_t> _ids;
  std::vector<uint32_t> _order;
  std::vector<uint32_t> _first_at;
  std::vector<Point> _points;
  std::vector<double> _zs;
  std::vector<Side> _sides;
  Outline _outline;
};

}  // namespace irs::geo
