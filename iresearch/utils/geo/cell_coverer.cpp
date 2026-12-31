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
#include <s2/s2edge_clipping.h>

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
      cells.push_back(CellOf(face, i << shift, j << shift).parent(level));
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

CellRange FaceVertices::RangeOf(int face, const Box& box) noexcept {
  const auto index = [](double at) { return S2::STtoIJ(S2::UVtoST(at)); };
  return {.face = face,
          .i_low = index(box.low.x - kRounding),
          .j_low = index(box.low.y - kRounding),
          .i_high = index(box.high.x + kRounding),
          .j_high = index(box.high.y + kRounding)};
}

void ShapeCoverer::Split(Candidate& candidate) {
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
    if (IsInside(candidate.face, middle)) {
      candidate.inside |= area;
    }
    free &= ~area;
  }
}

void ShapeCoverer::Add(Candidate& candidate, const CellOptions& options,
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

void ShapeCoverer::ReadOnOneFace(const GlobeShape& shape) {
  _is_on_one_face = true;
  _runs.assign(shape.Runs().begin(), shape.Runs().end());
  _locator.Clear();
  for (const auto& run : _runs) {
    const auto apart = run.role == Role::Point ? 0U : 1U;
    for (auto at = run.first; at + apart != run.first + run.size; ++at) {
      _sources.push_back({.from = at, .to = at + apart});
    }
  }
  _sheets.push_back({.face = _vertices.face,
                     .bounds = _vertices.bounds,
                     .first_piece = 0,
                     .pieces = static_cast<uint32_t>(_sources.size())});
}

void ShapeCoverer::AddClipped(int face, const S2Point& from,
                              const S2Point& to) {
  R2Point start;
  R2Point end;
  if (!S2::ClipToPaddedFace(from, to, face, kRounding, &start, &end)) {
    return;
  }
  const auto at = static_cast<uint32_t>(_vertices.us.size());
  for (const auto& point : {start, end}) {
    _vertices.us.push_back(point.x());
    _vertices.vs.push_back(point.y());
    _sheets.back().bounds.Add(Point{point.x(), point.y()});
  }
  _sources.push_back({.from = at, .to = at + 1});
}

void ShapeCoverer::ReadOnFaces(const GlobeShape& shape) {
  _is_on_one_face = false;
  _shape = &shape;
  _vertices.us.clear();
  _vertices.vs.clear();
  for (int face = 0; face != S2CellId::kNumFaces; ++face) {
    _sheets.push_back({.face = face,
                       .bounds = Box::Nothing(),
                       .first_piece = static_cast<uint32_t>(_sources.size()),
                       .pieces = 0});
    for (const auto& run : shape.Runs()) {
      const auto apart = run.role == Role::Point ? 0U : 1U;
      for (auto at = run.first; at + apart != run.first + run.size; ++at) {
        AddClipped(face, shape.At(at), shape.At(at + apart));
      }
    }
    auto& sheet = _sheets.back();
    sheet.pieces = static_cast<uint32_t>(_sources.size()) - sheet.first_piece;
    if (sheet.pieces == 0) {
      const auto middle = S2::FaceUVtoXYZ(face, 0, 0);
      if (_has_areas && shape.Contains(middle.Normalize())) {
        sheet.bounds = {{-1, -1}, {1, 1}};
      } else {
        _sheets.pop_back();
      }
    }
  }
}

bool ShapeCoverer::IsInside(int face, const Point& middle) {
  if (_is_on_one_face) {
    return _locator
             .Locate(_runs, _vertices.us.data(), _vertices.vs.data(),
                     _vertices.bounds, middle)
             .Merged() != Location::Exterior;
  }
  return _shape->Contains(
    S2::FaceUVtoXYZ(face, middle.x, middle.y).Normalize());
}

void ShapeCoverer::Begin(const Sheet& sheet, const CellOptions& options,
                         uint64_t wanted, std::vector<S2CellId>& cells) {
  const auto range = FaceVertices::RangeOf(sheet.face, sheet.bounds);
  auto level = range.LevelFor(options);
  while (range.CountAt(level) > wanted) {
    level -= level > options.min_level() ? options.level_mod() : 1;
  }
  const auto shift = CellRange::kDepth - level;
  const auto size = 1 << shift;
  for (auto i = range.i_low & -size; i <= range.i_high; i += size) {
    for (auto j = range.j_low & -size; j <= range.j_high; j += size) {
      const auto box =
        Box{{LineAt(i), LineAt(j)}, {LineAt(i + size), LineAt(j + size)}}.Grown(
          kRounding);
      Candidate candidate{.face = sheet.face, .i = i, .j = j, .level = level};
      Begin(candidate);
      for (const auto& piece :
           std::span{_sources}.subspan(sheet.first_piece, sheet.pieces)) {
        if (Box::Of(_vertices.At(piece.from), _vertices.At(piece.to))
              .Meets(box)) {
          _pieces.push_back(Piece{piece});
        }
      }
      Add(candidate, options, cells);
    }
  }
}

bool ShapeCoverer::Cover(const GlobeShape& shape, const CellOptions& options,
                         size_t most, std::vector<S2CellId>& cells) {
  constexpr uint64_t kFewest = 4;
  constexpr int kSmallLevel = 10;
  cells.clear();
  _sheets.clear();
  _sources.clear();
  _pieces.clear();
  _open.clear();
  _has_areas = shape.HasAreas();
  if (_vertices.Read(shape.Points())) {
    const auto range = FaceVertices::RangeOf(_vertices.face, _vertices.bounds);
    if (const auto level = range.LevelFor(options);
        level >= std::max(kSmallLevel, options.min_level()) &&
        range.CountAt(level) <= most) {
      range.AddTo(cells, level);
      return true;
    }
    ReadOnOneFace(shape);
  } else {
    ReadOnFaces(shape);
  }
  const auto wanted =
    std::max<uint64_t>(static_cast<uint64_t>(options.max_cells()), kFewest);
  for (const auto& sheet : _sheets) {
    Begin(sheet, options, std::max<uint64_t>(wanted / _sheets.size(), 1),
          cells);
  }
  return Refine(options, most, cells);
}

bool ShapeCoverer::Refine(const CellOptions& options, size_t most,
                          std::vector<S2CellId>& cells) {
  const auto wanted = static_cast<size_t>(options.max_cells());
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
        .face = parent.face,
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
