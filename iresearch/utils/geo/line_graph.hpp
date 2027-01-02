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

#include <array>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/spokes.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct EdgeClaim {
  enum class Kind : uint8_t {
    None,
    Line,
    Area,
  };

  int32_t area_on_right = 0;
  Kind kind = Kind::None;
  bool is_hole = false;
  bool grows_right = false;
  bool grows_left = false;
};

struct GraphEdge {
  uint32_t Last() const noexcept { return first + size - 1; }

  uint32_t first;
  uint32_t size;
  uint32_t first_shared;
  std::array<EdgeClaim, 2> claims;
};

class LineGraph {
 public:
  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  static constexpr uint32_t Twin(uint32_t half) noexcept { return half ^ 1; }
  static constexpr bool IsForward(uint32_t half) noexcept {
    return half % 2 == 0;
  }

  bool Build(const LineSet& pieces, bool drops_inner = false);

  const LineSet& Pieces() const noexcept { return *_pieces; }
  std::span<const GraphEdge> Edges() const noexcept { return _edges; }
  const GraphEdge& EdgeOf(uint32_t half) const noexcept {
    return _edges[half / 2];
  }
  uint32_t HalfCount() const noexcept {
    return static_cast<uint32_t>(2 * _edges.size());
  }

  uint32_t NodeCount() const noexcept {
    return static_cast<uint32_t>(_nodes.size() - 1);
  }
  std::span<const uint32_t> Around(uint32_t node) const noexcept {
    return std::span{_around}.subspan(_nodes[node],
                                      _nodes[node + 1] - _nodes[node]);
  }
  uint32_t NextAround(uint32_t half) const noexcept { return _next[half]; }
  uint32_t NodeOf(uint32_t half) const noexcept { return _node_of[half]; }

  uint32_t NextOnFace(uint32_t half,
                      std::span<const uint8_t> kept) const noexcept {
    auto next = NextAround(Twin(half));
    while (kept[next] == 0) {
      next = NextAround(next);
    }
    return next;
  }

  uint32_t OriginOf(uint32_t half) const noexcept {
    const auto& edge = EdgeOf(half);
    return IsForward(half) ? edge.first : edge.Last();
  }

  void AddVertices(uint32_t half, LineSet& to) const;
  void AddVertices(uint32_t half, uint32_t from, uint32_t end,
                   LineSet& to) const;

 private:
  Spoke SpokeOf(uint32_t half) const noexcept;
  bool IsCanonical(uint32_t half) const noexcept;
  bool Merge(uint32_t into, uint32_t half);
  bool OrderAround(std::span<Spoke> spokes);
  void Compact(bool drops_inner);

  const LineSet* _pieces = nullptr;
  std::vector<GraphEdge> _edges;
  std::vector<uint8_t> _is_merged;
  Spokes _spokes;
  std::vector<uint32_t> _nodes;
  ScratchVector<uint32_t> _around;
  ScratchVector<uint32_t> _next;
  ScratchVector<uint32_t> _node_of;
  bool _has_merged = false;
};

class FaceWalks {
 public:
  void Find(const LineGraph& graph, std::span<const uint8_t> kept);

  uint32_t Of(uint32_t half) const noexcept { return _walk_of[half]; }
  std::span<const uint32_t> Starts() const noexcept { return _starts; }

 private:
  std::vector<uint32_t> _walk_of;
  std::vector<uint32_t> _starts;
};

void DropOpenLines(const LineGraph& graph, std::vector<uint8_t>& kept);

class RingBuilder {
 public:
  struct Polygon {
    uint32_t shell;
    uint32_t first_hole;
    uint32_t holes;
  };

  bool Build(const LineGraph& graph, std::span<const uint8_t> in_area);

  bool BuildFaces(const LineGraph& graph, std::span<const uint8_t> kept);

  uint32_t RingOf(uint32_t half) const noexcept { return _small_of[half]; }

  void AddTo(PlaneResult& result) const;
  void AddRing(uint32_t ring, PlaneResult& result) const;

  const Box& BoxOf(uint32_t ring) const noexcept { return _boxes[ring]; }
  Vertices VerticesOf(uint32_t ring) const noexcept;

  const LineSet& Rings() const noexcept { return _rings; }
  std::span<const Polygon> Polygons() const noexcept { return _polygons; }
  std::span<const uint32_t> HolesOf(const Polygon& polygon) const noexcept {
    return std::span{_holes}.subspan(polygon.first_hole, polygon.holes);
  }

 private:
  struct Hole {
    uint32_t shell;
    uint32_t ring;
  };

  void Clear(const LineGraph& graph);
  bool LinkAround(const LineGraph& graph, std::span<const uint8_t> in_area,
                  uint32_t half);
  bool Assemble(const LineGraph& graph, std::span<const uint8_t> wanted,
                bool are_faces);
  bool Trace(uint32_t start, uint32_t ring);
  bool LinkSmall(const LineGraph& graph, uint32_t start, uint32_t ring);
  bool AddRing(const LineGraph& graph, uint32_t start, bool starts_shared);
  bool PlaceHoles(bool are_faces);
  bool Holds(uint32_t shell, uint32_t hole);

  std::vector<uint32_t> _next;
  std::vector<uint32_t> _next_small;
  std::vector<uint32_t> _ring_of;
  std::vector<uint32_t> _small_of;
  LineSet _rings;
  std::vector<Box> _boxes;
  std::vector<uint32_t> _shells;
  std::vector<uint32_t> _free_holes;
  std::vector<Hole> _placed;
  std::vector<Polygon> _polygons;
  std::vector<uint32_t> _holes;
  std::vector<uint32_t> _starts;
  std::vector<AreaLocator> _locators;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open;
};

}  // namespace irs::geo
