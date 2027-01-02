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
#include <limits>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/corner_queue.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct Path {
  uint32_t Last() const noexcept { return first + size - 1; }

  uint32_t first;
  uint32_t size;
  bool is_ring;
};

class FarVertices {
 public:
  std::span<const uint8_t> Keep(const double* xs, const double* ys,
                                uint32_t count, double tolerance,
                                uint32_t least);

 private:
  struct Section {
    uint32_t from;
    uint32_t to;
  };

  std::vector<uint8_t> _kept;
  std::vector<Section> _open;
};

class EffectiveAreas {
 public:
  static constexpr double kKept = std::numeric_limits<float>::max();

  std::span<const double> Compute(const double* xs, const double* ys,
                                  const double* zs, uint32_t count,
                                  uint32_t least, double enough);

 private:
  ScratchVector<double> _areas;
  CornerQueue _corners;
};

class TopologySimplifier {
 public:
  void Simplify(const double* xs, const double* ys, std::span<const Path> paths,
                double tolerance);

  std::span<const uint8_t> Kept() const noexcept { return _kept; }

 private:
  struct Section {
    uint32_t from;
    uint32_t to;
    uint32_t depth;
  };

  struct Pocket {
    Crossings Locate(const Point& point) const noexcept;
    double GapTo(const Point& point) const noexcept;

    const double* xs;
    const double* ys;
    uint32_t size;
    Box box;
  };

  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  Point At(uint32_t vertex) const noexcept {
    return {_xs[vertex], _ys[vertex]};
  }

  void SimplifyPath(uint32_t path);
  void DropRingStart(uint32_t path);
  std::optional<Point> Next(const Path& own, uint32_t vertex,
                            bool forward) const noexcept;
  bool SwitchesSide(const Path& own, uint32_t from, uint32_t to,
                    const Point& start, const Point& end) const noexcept;
  bool Crosses(uint32_t path, uint32_t from, uint32_t to, bool replaces_own);
  bool HoldsAnother(uint32_t path, const Pocket& pocket);
  bool Holds(const Pocket& pocket, uint32_t other) const;
  static bool MeetsInside(const Point& from, const Point& to,
                          const Point& other_from,
                          const Point& other_to) noexcept;

  const double* _xs = nullptr;
  const double* _ys = nullptr;
  std::span<const Path> _paths;
  double _tolerance = 0;
  std::vector<uint8_t> _kept;
  std::vector<Section> _flat;
  std::vector<uint32_t> _flat_of;
  std::vector<uint32_t> _sizes;
  std::vector<Section> _open;
  std::vector<uint32_t> _places;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open_nodes;
  EdgeTree _boxes;
};

}  // namespace irs::geo
