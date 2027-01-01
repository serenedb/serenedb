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
#include <span>
#include <tuple>
#include <utility>

namespace irs::geo {
namespace {

constexpr auto kRounding = FaceVertices::kRounding;
constexpr int kStep = 1;
constexpr uint32_t kSide = 1 << kStep;
constexpr uint32_t kAll = (1U << (kSide * kSide)) - 1;

using Lines = std::array<double, kSide + 1>;

double LineAt(int index) noexcept { return S2::STtoUV(S2::IJtoSTMin(index)); }

bool AreConnected(std::span<const S2CellId> cells) noexcept {
  constexpr size_t kMost = 64;
  struct Square {
    bool Touches(const Square& other) const noexcept {
      return face == other.face && i_low <= other.i_high &&
             other.i_low <= i_high && j_low <= other.j_high &&
             other.j_low <= j_high;
    }

    int face;
    int i_low;
    int j_low;
    int i_high;
    int j_high;
  };
  if (cells.size() > kMost) {
    return false;
  }
  std::array<Square, kMost> squares;
  for (size_t at = 0; at != cells.size(); ++at) {
    auto& own = squares[at];
    own.face = cells[at].ToFaceIJOrientation(&own.i_low, &own.j_low, nullptr);
    const auto size = S2CellId::GetSizeIJ(cells[at].level());
    own.i_low &= -size;
    own.j_low &= -size;
    own.i_high = own.i_low + size;
    own.j_high = own.j_low + size;
  }
  uint64_t apart = ~uint64_t{0} >> (kMost - cells.size());
  uint64_t open = 1;
  while (open != 0) {
    const auto& own = squares[std::countr_zero(open)];
    open &= open - 1;
    for (auto left = apart; left != 0; left &= left - 1) {
      const auto at = std::countr_zero(left);
      if (own.Touches(squares[at])) {
        apart ^= uint64_t{1} << at;
        open |= uint64_t{1} << at;
      }
    }
  }
  return apart == 0;
}

uint32_t TouchedBy(Point from, Point to, const Lines& xs,
                   const Lines& ys) noexcept {
  if (from.x > to.x) {
    std::swap(from, to);
  }
  const auto [lowest, highest] = std::minmax(from.y, to.y);
  const auto dx = to.x - from.x;
  const auto dy = to.y - from.y;
  uint32_t touched = 0;
  for (uint32_t column = 0; column != kSide; ++column) {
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
    for (uint32_t row = 0; row != kSide; ++row) {
      const bool meets =
        ys[row] - kRounding <= high && ys[row + 1] + kRounding >= low;
      touched |= uint32_t{meets} << (column * kSide + row);
    }
  }
  return touched;
}

}  // namespace

int CellRange::LevelFor(uint64_t most) const noexcept {
  int level = kDepth;
  while (CountAt(level) > most) {
    --level;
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
  AddTo(cells, LevelFor(kMost));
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
  const auto size = 1 << (CellRange::kDepth - candidate.level - kStep);
  Lines xs;
  Lines ys;
  for (uint32_t at = 0; at <= kSide; ++at) {
    xs[at] = LineAt(candidate.i + static_cast<int>(at) * size);
    ys[at] = LineAt(candidate.j + static_cast<int>(at) * size);
  }
  candidate.touched = 0;
  candidate.inside = 0;
  for (auto& piece :
       std::span{_pieces}.subspan(candidate.first_piece, candidate.pieces)) {
    piece.children =
      TouchedBy(_vertices.At(piece.from), _vertices.At(piece.to), xs, ys);
    candidate.touched |= piece.children;
  }
  if (!_has_areas) {
    return;
  }
  for (auto free = kAll & ~candidate.touched; free != 0; free &= free - 1) {
    const auto at = static_cast<uint32_t>(std::countr_zero(free));
    const Point middle{(xs[at / kSide] + xs[at / kSide + 1]) / 2,
                       (ys[at % kSide] + ys[at % kSide + 1]) / 2};
    if (IsInside(candidate.face, middle)) {
      candidate.inside |= 1U << at;
    }
  }
}

void ShapeCoverer::Add(Candidate& candidate, std::vector<S2CellId>& cells) {
  candidate.pieces =
    static_cast<uint32_t>(_pieces.size()) - candidate.first_piece;
  if (candidate.level == CellRange::kDepth) {
    cells.push_back(IdOf(candidate));
    return;
  }
  Split(candidate);
  if (candidate.inside == kAll) {
    cells.push_back(IdOf(candidate));
  } else if (candidate.Children() != 0) {
    _open.push_back(candidate);
  }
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
    if (_has_areas) {
      AddInsides(sheet);
    }
    if (sheet.bounds.IsEmpty()) {
      _sheets.pop_back();
    }
  }
}

void ShapeCoverer::AddInsides(Sheet& sheet) {
  constexpr Box kFace{{-1, -1}, {1, 1}};
  const auto add = [&](const Box& beside) {
    const auto& [low, high] = beside;
    if (low.x < high.x && low.y < high.y &&
        IsInside(sheet.face, {(low.x + high.x) / 2, (low.y + high.y) / 2})) {
      sheet.bounds.Add(beside);
    }
  };
  if (sheet.bounds.IsEmpty()) {
    add(kFace);
    return;
  }
  const auto [low, high] = sheet.bounds;
  add({kFace.low, {low.x, kFace.high.y}});
  add({{high.x, kFace.low.y}, kFace.high});
  add({kFace.low, {kFace.high.x, low.y}});
  add({{kFace.low.x, high.y}, kFace.high});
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

void ShapeCoverer::Begin(const Sheet& sheet, uint64_t wanted,
                         std::vector<S2CellId>& cells) {
  const auto range = FaceVertices::RangeOf(sheet.face, sheet.bounds);
  const auto level = range.LevelFor(wanted);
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
      Add(candidate, cells);
    }
  }
}

bool ShapeCoverer::Cover(const GlobeShape& shape, uint32_t most,
                         std::vector<S2CellId>& cells) {
  constexpr int kSmallLevel = 10;
  cells.clear();
  _sheets.clear();
  _sources.clear();
  _pieces.clear();
  _open.clear();
  _has_areas = shape.HasAreas();
  if (_vertices.Read(shape.Points())) {
    const auto range = FaceVertices::RangeOf(_vertices.face, _vertices.bounds);
    if (const auto level = range.LevelFor(most); level >= kSmallLevel) {
      range.AddTo(cells, level);
      return true;
    }
    ReadOnOneFace(shape);
  } else {
    ReadOnFaces(shape);
  }
  for (const auto& sheet : _sheets) {
    Begin(sheet, std::max<uint64_t>(most / _sheets.size(), 1), cells);
  }
  Refine(most, cells);
  const auto runs = shape.Runs();
  return (runs.size() == 1 && runs.front().role != Role::Point) ||
         AreConnected(cells);
}

void ShapeCoverer::Refine(size_t wanted, std::vector<S2CellId>& cells) {
  while (!_open.empty()) {
    const auto best = absl::c_min_element(_open, [](const Candidate& l,
                                                    const Candidate& r) {
      const auto rank = [](const Candidate& candidate) {
        return std::pair{candidate.level, std::popcount(candidate.Children())};
      };
      return rank(l) < rank(r);
    });
    const auto parent = *best;
    *best = _open.back();
    _open.pop_back();
    const auto count = static_cast<size_t>(std::popcount(parent.Children()));
    if (count != 1 && cells.size() + _open.size() + count > wanted) {
      cells.push_back(IdOf(parent));
      continue;
    }
    const auto child_level = parent.level + kStep;
    const auto child_size = 1 << (CellRange::kDepth - child_level);
    for (auto left = parent.Children(); left != 0; left &= left - 1) {
      const auto at = std::countr_zero(left);
      const auto bit = uint32_t{1} << at;
      Candidate child{
        .face = parent.face,
        .i = parent.i + (at >> kStep) * child_size,
        .j = parent.j + (at & ((1 << kStep) - 1)) * child_size,
        .level = child_level,
      };
      if ((parent.inside & bit) != 0) {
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
      Add(child, cells);
    }
  }
}

}  // namespace irs::geo
