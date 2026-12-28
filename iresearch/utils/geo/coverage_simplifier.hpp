////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2022-2023 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/geo/coverage.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_result.hpp"

namespace irs::geo {

class CoverageSimplifier {
 public:
  void Simplify(const Coverage& coverage, double inner, double outer);

  void AddRow(uint32_t row, PlaneResult& result) const;

 private:
  struct Edge {
    uint32_t Last() const noexcept { return first + size - 1; }

    uint32_t first;
    uint32_t size;
    uint32_t left;
    uint32_t rings = 0;
    bool is_free;
    bool is_loop;
    bool is_primary;
    bool is_removed = false;
  };

  struct Use {
    uint32_t edge;
    bool is_forward;
  };

  struct Corner {
    bool operator<(const Corner& other) const noexcept {
      return area != other.area ? area > other.area : place > other.place;
    }

    double area;
    uint32_t place;
    uint32_t before;
    uint32_t after;
  };

  Point At(uint32_t place) const noexcept {
    return _coverage->Points()[_ids[place]];
  }

  void FindNodes();
  uint32_t LargestShell(uint32_t row) const;
  void CutRing(uint32_t run, bool is_primary);
  void AddUse(std::span<const uint32_t> ids, bool is_free, bool is_primary);
  static uint64_t KeyOf(std::span<const uint32_t> ids);

  double AreaOf(const Edge& edge) const noexcept;
  void Link(const Edge& edge) noexcept;
  void Offer(const Edge& edge, uint32_t place, double most);
  bool CanDrop(const Corner& corner);
  void Reduce(uint32_t edge, double tolerance);
  void CountFlat(const Edge& edge);

  const Coverage* _coverage = nullptr;
  std::vector<uint8_t> _is_node;
  std::vector<uint8_t> _is_border;
  std::vector<uint32_t> _ring;
  std::vector<uint32_t> _chain;
  std::vector<uint32_t> _ids;
  std::vector<Edge> _edges;
  std::vector<Use> _uses;
  std::vector<uint32_t> _first_uses;
  containers::FlatHashMap<uint64_t, uint32_t> _edge_of;
  containers::FlatHashMap<uint64_t, uint32_t> _flat;
  std::vector<uint32_t> _before;
  std::vector<uint32_t> _after;
  std::vector<uint8_t> _dropped;
  std::vector<Corner> _queue;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open;
};

}  // namespace irs::geo
