////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2025 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/coverage_cleaner.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <tuple>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/geo/point_inside.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

void CoverageCleaner::Node(double snapping) {
  const auto& shape = _coverage->Shape();
  _lines.Clear(shape.HasZ());
  for (const auto& run : shape.Runs()) {
    _lines.Add(shape.Xs() + run.first, shape.Ys() + run.first,
               shape.Zs() ? shape.Zs() + run.first : nullptr, run.size);
    _lines.Close({.is_ring = true});
  }
  const auto split = [&](const Noding& noding) {
    return _noder.Split(_lines, noding, _pieces) && _graph.Build(_pieces);
  };
  const Noding first{
    .kind = snapping > 0 ? Noding::Kind::Snapped : Noding::Kind::Exact,
    .size = snapping};
  const bool is_noded = split(first) || TryNodings(0, shape.Bounds(), split);
  SDB_ENSURE(is_noded, kNotNoded);
}

void CoverageCleaner::FindFaces() {
  _kept.assign(_graph.HalfCount(), 1);
  DropOpenLines(_graph, _kept);
  _faces.BuildFaces(_graph, _kept);
  const auto polygons = _faces.Polygons();
  _face_of_ring.assign(_faces.Rings().Lines().size(), kNone);
  _face_areas.clear();
  for (uint32_t face = 0; face != polygons.size(); ++face) {
    auto area = RingArea(_faces.VerticesOf(polygons[face].shell));
    _face_of_ring[polygons[face].shell] = face;
    for (const auto hole : _faces.HolesOf(polygons[face])) {
      _face_of_ring[hole] = face;
      area -= RingArea(_faces.VerticesOf(hole));
    }
    _face_areas.push_back(area);
  }
  const auto for_each_border = [&](auto&& on_border) {
    for (uint32_t half = 0; half < _graph.HalfCount(); half += 2) {
      if (_kept[half] == 0) {
        continue;
      }
      const auto right = _face_of_ring[_faces.RingOf(half)];
      const auto left = _face_of_ring[_faces.RingOf(LineGraph::Twin(half))];
      if (right != left && right != kNone && left != kNone) {
        on_border(half, right, left);
      }
    }
  };
  _first_borders.assign(polygons.size() + 1, 0);
  for_each_border([&](uint32_t, uint32_t right, uint32_t left) {
    ++_first_borders[right];
    ++_first_borders[left];
  });
  uint32_t borders = 0;
  for (auto& first : _first_borders) {
    borders += std::exchange(first, borders);
  }
  _borders.resize(borders);
  std::vector<uint32_t> next{_first_borders};
  for_each_border([&](uint32_t half, uint32_t right, uint32_t left) {
    const auto& edge = _graph.EdgeOf(half);
    double length = 0;
    for (auto vertex = edge.first; vertex != edge.Last(); ++vertex) {
      length += std::sqrt(
        SquaredGap(_graph.Pieces().At(vertex), _graph.Pieces().At(vertex + 1)));
    }
    _borders[next[right]++] = {left, length};
    _borders[next[left]++] = {right, length};
  });
}

void CoverageCleaner::DrawFace(uint32_t face) {
  _face.Clear(/*has_z=*/false);
  const auto& polygon = _faces.Polygons()[face];
  _faces.AddRing(polygon.shell, _face);
  for (const auto hole : _faces.HolesOf(polygon)) {
    _faces.AddRing(hole, _face);
  }
  _face.ClosePolygon(1 + polygon.holes);
  _face_shape.Clear();
  _face.Write(_face_shape, PartOrder::AreasLinesPoints);
}

void CoverageCleaner::FindParents(uint32_t face) {
  DrawFace(face);
  _parents.clear();
  const auto place = PointInside(_face_shape);
  SDB_ASSERT(place);
  const auto& shape = _coverage->Shape();
  _rows.ForEachLeaf(
    _open, [&](const Box& box) { return box.Covers(place->at); },
    [&](const EdgeTree::Leaf& leaf) {
      const auto found = _locators[leaf.run].Locate(
        _coverage->RunsOf(leaf.run), shape.Xs(), shape.Ys(),
        _row_boxes[leaf.run], place->at);
      if (found.Merged() != Location::Exterior) {
        _parents.push_back(leaf.run);
      }
    });
  ordering::UnstableSort(std::span{_parents});
}

double CoverageCleaner::BorderWith(uint32_t face, uint32_t row) const {
  double length = 0;
  for (const auto& border : BordersOf(face)) {
    length += _owners[border.face] == row ? border.length : 0;
  }
  return length;
}

uint32_t CoverageCleaner::PickOwner(uint32_t face,
                                    std::span<const uint32_t> parents,
                                    OverlapMerge merge) const {
  if (merge == OverlapMerge::MinIndex) {
    return parents.front();
  }
  auto best = kNone;
  double most = 0;
  for (const auto row : parents) {
    const auto value = merge == OverlapMerge::LongestBorder
                         ? BorderWith(face, row)
                         : _row_areas[row];
    const bool is_better =
      merge == OverlapMerge::MinArea ? value < most : value > most;
    if (best == kNone || is_better) {
      best = row;
      most = value;
    }
  }
  return best;
}

void CoverageCleaner::Give(uint32_t face, uint32_t row) {
  _owners[face] = row;
  _row_areas[row] += _face_areas[face];
}

bool CoverageCleaner::IsNarrow(uint32_t face, double max_gap) {
  if (max_gap <= 0) {
    return false;
  }
  DrawFace(face);
  const auto radius = max_gap / 2;
  const auto circle = _circles.FarthestWithin(_face_shape, _face_shape, radius);
  return !circle || circle->radius <= radius;
}

uint32_t CoverageCleaner::PickNeighbor(uint32_t face) {
  const auto borders = BordersOf(face);
  _shares.clear();
  for (uint32_t at = 0; at != borders.size(); ++at) {
    if (const auto row = _owners[borders[at].face]; row != kNone) {
      _shares.push_back({row, at});
    }
  }
  ordering::UnstableSort(std::span{_shares},
                         [](const Share& left, const Share& right) {
                           return std::tie(left.row, left.border) <
                                  std::tie(right.row, right.border);
                         });
  auto best = kNone;
  double most = 0;
  for (size_t at = 0; at != _shares.size();) {
    const auto row = _shares[at].row;
    double length = 0;
    for (; at != _shares.size() && _shares[at].row == row; ++at) {
      length += borders[_shares[at].border].length;
    }
    if (best == kNone || length > most) {
      best = row;
      most = length;
    }
  }
  return best;
}

void CoverageCleaner::CollectBorders() {
  _owned.clear();
  for (uint32_t half = 0; half != _graph.HalfCount(); ++half) {
    if (_kept[half] == 0) {
      continue;
    }
    const auto owner_of = [&](uint32_t side) {
      const auto face = _face_of_ring[_faces.RingOf(side)];
      return face == kNone ? kNone : _owners[face];
    };
    const auto row = owner_of(half);
    if (row != kNone && owner_of(LineGraph::Twin(half)) != row) {
      _owned.push_back({row, half});
    }
  }
  ordering::UnstableSort(std::span{_owned},
                         [](const OwnedHalf& left, const OwnedHalf& right) {
                           return std::tie(left.row, left.half) <
                                  std::tie(right.row, right.half);
                         });
}

void CoverageCleaner::Clean(const Coverage& coverage, double max_gap,
                            double snapping, OverlapMerge merge) {
  constexpr double kUsualPart = 1e-8;
  _coverage = &coverage;
  _owned.clear();
  if (coverage.Shape().IsEmpty()) {
    return;
  }
  const auto& [low, high] = coverage.Shape().Bounds();
  const auto usual = std::hypot(high.x - low.x, high.y - low.y) * kUsualPart;
  Node(snapping >= 0 ? snapping : usual);
  FindFaces();
  _rows.Clear();
  _row_boxes.assign(coverage.Rows(), Box::Nothing());
  for (uint32_t row = 0; row != coverage.Rows(); ++row) {
    for (const auto& run : coverage.RunsOf(row)) {
      _row_boxes[row].Add(run.box);
    }
    if (coverage.HasAreas(row)) {
      _rows.Add(row, _row_boxes[row]);
    }
  }
  _rows.Finish();
  const auto faces = static_cast<uint32_t>(_face_areas.size());
  _owners.assign(faces, kNone);
  _row_areas.assign(coverage.Rows(), 0);
  _locators.clear();
  _locators.resize(coverage.Rows());
  std::vector<Overlap> overlaps;
  std::vector<uint32_t> parents;
  std::vector<uint32_t> gaps;
  for (uint32_t face = 0; face != faces; ++face) {
    FindParents(face);
    if (_parents.empty()) {
      gaps.push_back(face);
    } else if (_parents.size() == 1) {
      Give(face, _parents.front());
    } else {
      overlaps.push_back({.face = face,
                          .first_parent = static_cast<uint32_t>(parents.size()),
                          .parents = static_cast<uint32_t>(_parents.size())});
      parents.append_range(_parents);
    }
  }
  for (const auto& [face, first, count] : overlaps) {
    Give(face,
         PickOwner(face, std::span{parents}.subspan(first, count), merge));
  }
  std::erase_if(gaps, [&](uint32_t face) { return !IsNarrow(face, max_gap); });
  for (const auto face : gaps) {
    if (const auto row = PickNeighbor(face); row != kNone) {
      Give(face, row);
    }
  }
  CollectBorders();
}

void CoverageCleaner::AddRow(uint32_t row, PlaneResult& result) {
  const auto own =
    std::equal_range(_owned.begin(), _owned.end(), OwnedHalf{row, 0},
                     [](const OwnedHalf& left, const OwnedHalf& right) {
                       return left.row < right.row;
                     });
  _lines.Clear(_coverage->Shape().HasZ());
  for (auto at = own.first; at != own.second; ++at) {
    _graph.AddVertices(at->half, _lines);
    _lines.Close({.area_on_right = 1});
  }
  if (_lines.Lines().empty()) {
    return;
  }
  const bool is_built = _row_graph.Build(_lines);
  SDB_ENSURE(is_built, kNotNoded);
  _in_area.resize(_row_graph.HalfCount());
  for (uint32_t half = 0; half != _row_graph.HalfCount(); ++half) {
    const auto area = _row_graph.EdgeOf(half).claims[0].area_on_right;
    _in_area[half] = LineGraph::IsForward(half) ? area > 0 : area < 0;
  }
  const bool has_rings = _row_rings.Build(_row_graph, _in_area);
  SDB_ENSURE(has_rings, kNotNoded);
  _row_rings.AddTo(result);
}

}  // namespace irs::geo
