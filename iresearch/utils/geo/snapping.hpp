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

#include <cmath>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

struct Grid {
  explicit Grid(double size) noexcept : size{size}, scale{1 / size} {}

  double Round(double value) const noexcept {
    return size > 1 ? std::floor(value / size + 0.5) * size
                    : std::floor(value * scale + 0.5) / scale;
  }
  Point Round(const Point& point) const noexcept {
    return {Round(point.x), Round(point.y)};
  }

  double size;
  double scale;
};

class SnapIndex {
 public:
  void Clear(double tolerance);
  const Point* Nearest(const Point& point) const;
  void Add(const Point& point);
  Point Snap(const Point& point);

 private:
  struct Cell {
    friend bool operator==(const Cell&, const Cell&) noexcept = default;

    template<typename H>
    friend H AbslHashValue(H state, const Cell& cell) {
      return H::combine(std::move(state), cell.x, cell.y);
    }

    double x;
    double y;
  };

  Cell CellOf(const Point& point) const noexcept {
    return _tolerance > 0 ? Cell{std::floor(point.x / _tolerance),
                                 std::floor(point.y / _tolerance)}
                          : Cell{point.x, point.y};
  }

  static constexpr uint32_t kLast = static_cast<uint32_t>(-1);

  struct Entry {
    Point point;
    uint32_t next;
  };

  containers::FlatHashMap<Cell, uint32_t> _cells;
  std::vector<Entry> _entries;
  double _tolerance = 0;
};

class HotPixels {
 public:
  struct Place {
    Point at;
    double z;
  };

  void Clear(const Grid& grid);
  void Add(const Point& point, double z, bool is_node);
  void Finish();

  bool IsNode(const Point& rounded) const;

  template<typename OnPixel>
  void ForEachOn(const Point& from, const Point& to, OnPixel&& on_pixel) {
    auto box = Box::Of(from, to);
    box.low = {box.low.x - _grid.size, box.low.y - _grid.size};
    box.high = {box.high.x + _grid.size, box.high.y + _grid.size};
    _tree.ForEachLeaf(
      _open, [&](const Box& other) { return box.Meets(other); },
      [&](const EdgeTree::Leaf& leaf) {
        for (auto at = leaf.first; at != leaf.first + leaf.edges; ++at) {
          auto& pixel = _pixels[at];
          if (!box.Covers(pixel.at) ||
              (!pixel.is_node &&
               (Holds(pixel.at, from) || Holds(pixel.at, to))) ||
              !Crosses(pixel.at, from, to)) {
            continue;
          }
          pixel.is_node = true;
          on_pixel(pixel.at, pixel.z);
        }
      });
  }

 private:
  struct Pixel {
    Point at;
    double z;
    bool is_node;
  };

  struct Key {
    friend bool operator==(const Key&, const Key&) noexcept = default;

    template<typename H>
    friend H AbslHashValue(H state, const Key& key) {
      return H::combine(std::move(state), key.x, key.y);
    }

    double x;
    double y;
  };

  bool Holds(const Point& pixel, const Point& point) const noexcept;
  bool Crosses(const Point& pixel, const Point& from,
               const Point& to) const noexcept;

  Grid _grid{1};
  std::vector<Pixel> _pixels;
  containers::FlatHashMap<Key, uint32_t> _by_place;
  std::vector<double> _xs;
  std::vector<double> _ys;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open;
};

}  // namespace irs::geo
