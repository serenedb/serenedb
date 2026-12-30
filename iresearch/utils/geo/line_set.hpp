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
#include <limits>
#include <span>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct LineSource {
  int32_t area_on_right = 0;
  uint32_t line = 0;
  uint8_t input = 0;
  bool is_ring = false;
  bool is_hole = false;
  bool grows_right = false;
};

struct Line {
  uint32_t Last() const noexcept { return first + size - 1; }

  uint32_t first;
  uint32_t size;
  uint32_t first_shared = 0;
  LineSource source;
};

class LineSet {
 public:
  void Clear(bool has_z) {
    _xs.clear();
    _ys.clear();
    _zs.clear();
    _lines.clear();
    _open = 0;
    _has_z = has_z;
  }

  bool HasZ() const noexcept { return _has_z; }
  void AddZ() {
    if (!_has_z) {
      _has_z = true;
      _zs.assign(_xs.size(), std::numeric_limits<double>::quiet_NaN());
    }
  }
  uint32_t VertexCount() const noexcept {
    return static_cast<uint32_t>(_xs.size());
  }
  const double* Xs() const noexcept { return _xs.data(); }
  const double* Ys() const noexcept { return _ys.data(); }
  const double* Zs() const noexcept { return _has_z ? _zs.data() : nullptr; }
  Point At(uint32_t vertex) const noexcept {
    return {_xs[vertex], _ys[vertex]};
  }
  double ZAt(uint32_t vertex) const noexcept {
    return _has_z ? _zs[vertex] : std::numeric_limits<double>::quiet_NaN();
  }
  std::span<const Line> Lines() const noexcept { return _lines; }

  uint32_t OpenSize() const noexcept { return VertexCount() - _open; }

  void Reserve(size_t vertices) {
    _xs.reserve(vertices);
    _ys.reserve(vertices);
    if (_has_z) {
      _zs.reserve(vertices);
    }
  }

  void Add(const Point& point, double z) {
    _xs.push_back(point.x);
    _ys.push_back(point.y);
    if (_has_z) {
      _zs.push_back(z);
    }
  }

  void AddUnlessRepeated(const Point& point, double z) {
    if (OpenSize() == 0 || At(VertexCount() - 1) != point) {
      Add(point, z);
    }
  }

  void Add(const double* xs, const double* ys, const double* zs,
           uint32_t count) {
    _xs.insert(_xs.end(), xs, xs + count);
    _ys.insert(_ys.end(), ys, ys + count);
    if (_has_z && zs) {
      _zs.insert(_zs.end(), zs, zs + count);
    } else if (_has_z) {
      _zs.resize(_xs.size(), std::numeric_limits<double>::quiet_NaN());
    }
  }

  void Append(const LineSet& other) {
    SDB_ASSERT(OpenSize() == 0 && other.OpenSize() == 0);
    const auto lines = _lines.size();
    _lines.insert(_lines.end(), other._lines.begin(), other._lines.end());
    for (auto& line : std::span{_lines}.subspan(lines)) {
      line.first += _open;
    }
    Add(other.Xs(), other.Ys(), other.Zs(), other.VertexCount());
    _open = VertexCount();
  }

  void Close(const LineSource& source, uint32_t first_shared = 0) {
    SDB_ASSERT(OpenSize() >= 2);
    _lines.push_back({.first = _open,
                      .size = OpenSize(),
                      .first_shared = first_shared,
                      .source = source});
    _open = VertexCount();
  }

  void DropLast() {
    _xs.pop_back();
    _ys.pop_back();
    if (_has_z) {
      _zs.pop_back();
    }
  }

  void MirrorY() noexcept {
    for (auto& y : _ys) {
      y = 0 - y;
    }
  }

  void DropOpen() {
    _xs.resize(_open);
    _ys.resize(_open);
    if (_has_z) {
      _zs.resize(_open);
    }
  }

  void ReverseOpen() {
    std::reverse(_xs.begin() + _open, _xs.end());
    std::reverse(_ys.begin() + _open, _ys.end());
    if (_has_z) {
      std::reverse(_zs.begin() + _open, _zs.end());
    }
  }

  void SetZ(uint32_t vertex, double z) noexcept { _zs[vertex] = z; }

 private:
  ScratchVector<double> _xs;
  ScratchVector<double> _ys;
  ScratchVector<double> _zs;
  std::vector<Line> _lines;
  uint32_t _open = 0;
  bool _has_z = false;
};

}  // namespace irs::geo
