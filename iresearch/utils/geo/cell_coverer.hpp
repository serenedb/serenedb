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

#include <s2/s2cell_id.h>
#include <s2/s2region_term_indexer.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/plane.hpp"

namespace irs::geo {

using CellOptions = S2RegionTermIndexer::Options;

struct CellRange {
  static constexpr int kDepth = S2CellId::kMaxLevel;

  uint64_t CountAt(int level) const noexcept {
    const auto shift = kDepth - level;
    return static_cast<uint64_t>((i_high >> shift) - (i_low >> shift) + 1) *
           static_cast<uint64_t>((j_high >> shift) - (j_low >> shift) + 1);
  }

  int LevelFor(const CellOptions& options) const noexcept;

  void AddTo(std::vector<S2CellId>& cells, int level) const;
  void AddFewTo(std::vector<S2CellId>& cells) const;

  int face;
  int i_low;
  int j_low;
  int i_high;
  int j_high;
};

struct FaceVertices {
  static constexpr double kRounding = 4e-15;

  bool Read(std::span<const S2Point> points);

  Point At(uint32_t vertex) const noexcept { return {us[vertex], vs[vertex]}; }
  CellRange RangeOf(const Box& box) const noexcept;

  std::vector<double> us;
  std::vector<double> vs;
  Box bounds;
  int face = 0;
};

class FaceCoverer {
 public:
  std::optional<CellRange> Read(std::span<const S2Point> points) {
    return _vertices.Read(points)
             ? std::optional{_vertices.RangeOf(_vertices.bounds)}
             : std::nullopt;
  }

  bool Cover(const CellRange& range, std::span<const Run> runs,
             const CellOptions& options, size_t most,
             std::vector<S2CellId>& cells);

 private:
  struct Piece {
    uint32_t from;
    uint32_t to;
    uint64_t children;
  };

  struct Candidate {
    uint64_t Children() const noexcept { return touched | inside; }

    int i;
    int j;
    int level;
    int step;
    uint32_t first_piece;
    uint32_t pieces;
    uint32_t terminals;
    uint64_t touched;
    uint64_t inside;
  };

  S2CellId IdOf(const Candidate& candidate) const noexcept {
    return S2CellId::FromFaceIJ(_vertices.face, candidate.i, candidate.j)
      .parent(candidate.level);
  }

  void Begin(Candidate& candidate) const noexcept {
    candidate.first_piece = static_cast<uint32_t>(_pieces.size());
  }
  void Add(Candidate& candidate, const CellOptions& options,
           std::vector<S2CellId>& cells);
  void Split(Candidate& candidate);

  FaceVertices _vertices;
  std::vector<Run> _runs;
  std::vector<Piece> _pieces;
  std::vector<Candidate> _open;
  AreaLocator _locator;
  bool _has_areas = false;
};

}  // namespace irs::geo
