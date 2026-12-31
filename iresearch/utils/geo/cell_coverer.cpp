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

#include "iresearch/utils/geo/cell_coverer.hpp"

#include <absl/algorithm/container.h>
#include <s2/s2coords.h>

#include <algorithm>
#include <array>
#include <bit>
#include <tuple>
#include <utility>

namespace irs::geo {
namespace {

constexpr auto kRounding = FaceVertices::kRounding;
constexpr int kMostSteps = 3;
constexpr uint32_t kMostSides = 1 << kMostSteps;

using Lines = std::array<double, kMostSides + 1>;

double LineAt(int index) noexcept { return S2::STtoUV(S2::IJtoSTMin(index)); }

uint64_t AllOf(uint32_t side) noexcept {
  return ~uint64_t{0} >> (64 - side * side);
}

uint64_t TouchedBy(Point from, Point to, const Lines& xs, const Lines& ys,
                   uint32_t side) noexcept {
  if (from.x > to.x) {
    std::swap(from, to);
  }
  const auto [lowest, highest] = std::minmax(from.y, to.y);
  const auto dx = to.x - from.x;
  const auto dy = to.y - from.y;
  uint64_t touched = 0;
  for (uint32_t column = 0; column != side; ++column) {
    const auto left = std::max(xs[column] - kRounding, from.x);
    const auto right = std::min(xs[column + 1] + kRounding, to.x);
    if (left > right) {
      continue;
    }
    auto low = lowest;
    auto high = highest;
    if (dx > 0) {
      const auto at_left = from.y + (left - from.x) / dx * dy;
      const auto at_right = from.y + (right - from.x) / dx * dy;
      low = std::max(low, std::min(at_left, at_right));
      high = std::min(high, std::max(at_left, at_right));
    }
    for (uint32_t row = 0; row != side; ++row) {
      const bool meets =
        ys[row] - kRounding <= high && ys[row + 1] + kRounding >= low;
      touched |= uint64_t{meets} << (column * side + row);
    }
  }
  return touched;
}

uint64_t Flooded(uint64_t from, uint64_t free, uint32_t side) noexcept {
  const auto first_rows = AllOf(side) / ((uint64_t{1} << side) - 1);
  const auto last_rows = first_rows << (side - 1);
  for (auto area = from;;) {
    const auto wider =
      (area | (area & ~last_rows) << 1 | (area & ~first_rows) >> 1 |
       area << side | area >> side) &
      free;
    if (wider == area) {
      return area;
    }
    area = wider;
  }
}

}  // namespace

int CellRange::LevelFor(const CellOptions& options) const noexcept {
  const auto most = static_cast<uint64_t>(options.max_cells());
  int level = options.true_max_level();
  while (level - options.level_mod() >= options.min_level() &&
         CountAt(level) > most) {
    level -= options.level_mod();
  }
  return level;
}

void CellRange::AddTo(std::vector<S2CellId>& cells, int level) const {
  const auto shift = kDepth - level;
  for (auto i = i_low >> shift; i <= i_high >> shift; ++i) {
    for (auto j = j_low >> shift; j <= j_high >> shift; ++j) {
      cells.push_back(
        S2CellId::FromFaceIJ(face, i << shift, j << shift).parent(level));
    }
  }
}

void CellRange::AddFewTo(std::vector<S2CellId>& cells) const {
  constexpr uint64_t kMost = 4;
  int level = kDepth;
  while (CountAt(level) > kMost) {
    --level;
  }
  AddTo(cells, level);
}

bool FaceVertices::Read(std::span<const S2Point> points) {
  face = S2::GetFace(points.front());
  bounds = Box::Nothing();
  us.resize(points.size());
  vs.resize(points.size());
  for (size_t at = 0; at != points.size(); ++at) {
    if (S2::GetFace(points[at]) != face) {
      return false;
    }
    S2::ValidFaceXYZtoUV(face, points[at], &us[at], &vs[at]);
    bounds.Add(At(static_cast<uint32_t>(at)));
  }
  return true;
}

CellRange FaceVertices::RangeOf(const Box& box) const noexcept {
  const auto index = [](double at) { return S2::STtoIJ(S2::UVtoST(at)); };
  return {.face = face,
          .i_low = index(box.low.x - kRounding),
          .j_low = index(box.low.y - kRounding),
          .i_high = index(box.high.x + kRounding),
          .j_high = index(box.high.y + kRounding)};
}

void FaceCoverer::Split(Candidate& candidate) {
  const auto side = 1U << candidate.step;
  const auto size = 1 << (CellRange::kDepth - candidate.level - candidate.step);
  Lines xs;
  Lines ys;
  for (uint32_t at = 0; at <= side; ++at) {
    xs[at] = LineAt(candidate.i + static_cast<int>(at) * size);
    ys[at] = LineAt(candidate.j + static_cast<int>(at) * size);
  }
  candidate.touched = 0;
  candidate.inside = 0;
  for (auto& piece :
       std::span{_pieces}.subspan(candidate.first_piece, candidate.pieces)) {
    piece.children =
      TouchedBy(_vertices.At(piece.from), _vertices.At(piece.to), xs, ys, side);
    candidate.touched |= piece.children;
  }
  if (!_has_areas) {
    return;
  }
  for (auto free = AllOf(side) & ~candidate.touched; free != 0;) {
    const auto lowest = free & -free;
    const auto area = Flooded(lowest, free, side);
    const auto at = static_cast<uint32_t>(std::countr_zero(lowest));
    const Point middle{(xs[at / side] + xs[at / side + 1]) / 2,
                       (ys[at % side] + ys[at % side + 1]) / 2};
    if (_locator
          .Locate(_runs, _vertices.us.data(), _vertices.vs.data(),
                  _vertices.bounds, middle)
          .Merged() != Location::Exterior) {
      candidate.inside |= area;
    }
    free &= ~area;
  }
}

void FaceCoverer::Add(Candidate& candidate, const CellOptions& options,
                      std::vector<S2CellId>& cells) {
  const auto level_mod = options.level_mod();
  const bool is_coarse = candidate.level < options.min_level();
  candidate.step = is_coarse ? 1 : level_mod;
  candidate.pieces =
    static_cast<uint32_t>(_pieces.size()) - candidate.first_piece;
  const auto next = candidate.level + candidate.step;
  if (!is_coarse && next > options.true_max_level()) {
    cells.push_back(IdOf(candidate));
    return;
  }
  Split(candidate);
  const auto children = candidate.Children();
  if (children == 0) {
    return;
  }
  const bool are_last =
    next >= options.min_level() && next + level_mod > options.true_max_level();
  const auto terminals = are_last ? children : candidate.inside;
  if (!is_coarse && terminals == AllOf(1U << candidate.step)) {
    cells.push_back(IdOf(candidate));
    return;
  }
  candidate.terminals = static_cast<uint32_t>(std::popcount(terminals));
  _open.push_back(candidate);
}

bool FaceCoverer::Cover(const CellRange& range, std::span<const Run> runs,
                        const CellOptions& options, size_t most,
                        std::vector<S2CellId>& cells) {
  constexpr uint64_t kFewest = 4;
  const auto wanted = static_cast<size_t>(options.max_cells());
  auto level = range.LevelFor(options);
  while (range.CountAt(level) > std::max<uint64_t>(wanted, kFewest)) {
    --level;
  }
  cells.clear();
  _open.clear();
  _pieces.clear();
  _locator.Clear();
  _runs.assign(runs.begin(), runs.end());
  _has_areas = absl::c_any_of(_runs, &Run::IsRing);

  const auto shift = CellRange::kDepth - level;
  const auto size = 1 << shift;
  for (auto i = range.i_low & -size; i <= range.i_high; i += size) {
    for (auto j = range.j_low & -size; j <= range.j_high; j += size) {
      const auto box =
        Box{{LineAt(i), LineAt(j)}, {LineAt(i + size), LineAt(j + size)}}.Grown(
          kRounding);
      Candidate candidate{.i = i, .j = j, .level = level};
      Begin(candidate);
      for (const auto& run : _runs) {
        const auto apart = run.role == Role::Point ? 0U : 1U;
        for (auto at = run.first; at + apart != run.first + run.size; ++at) {
          if (Box::Of(_vertices.At(at), _vertices.At(at + apart)).Meets(box)) {
            _pieces.push_back({.from = at, .to = at + apart});
          }
        }
      }
      Add(candidate, options, cells);
    }
  }

  while (!_open.empty()) {
    if (cells.size() + _open.size() > most) {
      return false;
    }
    const auto best = absl::c_min_element(_open, [](const Candidate& l,
                                                    const Candidate& r) {
      const auto rank = [](const Candidate& candidate) {
        return std::tuple{candidate.level, std::popcount(candidate.Children()),
                          candidate.terminals};
      };
      return rank(l) < rank(r);
    });
    const auto parent = *best;
    *best = _open.back();
    _open.pop_back();
    const auto count = static_cast<size_t>(std::popcount(parent.Children()));
    if (parent.level >= options.min_level() && count != 1 &&
        cells.size() + _open.size() + count > wanted) {
      cells.push_back(IdOf(parent));
      continue;
    }
    const auto child_level = parent.level + parent.step;
    const auto child_size = 1 << (CellRange::kDepth - child_level);
    for (auto left = parent.Children(); left != 0; left &= left - 1) {
      const auto at = std::countr_zero(left);
      const auto bit = uint64_t{1} << at;
      Candidate child{
        .i = parent.i + (at >> parent.step) * child_size,
        .j = parent.j + (at & ((1 << parent.step) - 1)) * child_size,
        .level = child_level,
      };
      if ((parent.inside & bit) != 0 && child_level >= options.min_level()) {
        cells.push_back(IdOf(child));
        continue;
      }
      Begin(child);
      for (auto piece = parent.first_piece;
           piece != parent.first_piece + parent.pieces; ++piece) {
        if ((_pieces[piece].children & bit) != 0) {
          _pieces.push_back(Piece{_pieces[piece]});
        }
      }
      Add(child, options, cells);
    }
  }
  return cells.size() <= most;
}

}  // namespace irs::geo
