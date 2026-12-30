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

#include "iresearch/utils/geo/linework.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs::geo {
namespace {

struct PlaceKey {
  friend bool operator==(const PlaceKey&, const PlaceKey&) noexcept = default;

  template<typename H>
  friend H AbslHashValue(H state, const PlaceKey& key) {
    return H::combine(std::move(state), key.x, key.y);
  }

  double x;
  double y;
};

PlaceKey KeyOf(const Point& point) noexcept { return {point.x, point.y}; }

}  // namespace

void AddLinesOf(const PlaneShape& shape, uint8_t input, LineSet& lines) {
  for (uint32_t at = 0; at != shape.Runs().size(); ++at) {
    const auto& run = shape.Runs()[at];
    const bool is_line =
      run.role != Role::Point &&
      (run.size > 2 || shape.At(run.first) != shape.At(run.first + 1));
    if (is_line) {
      lines.Add(shape.Xs() + run.first, shape.Ys() + run.first,
                shape.Zs() ? shape.Zs() + run.first : nullptr, run.size);
      lines.Close({.area_on_right = 1, .line = at, .input = input});
    }
  }
}

void Linework::Read(const PlaneShape& left, const PlaneShape* right) {
  _lines.Clear(left.HasZ() || (right && right->HasZ()));
  AddLinesOf(left, 0, _lines);
  auto bounds = left.Bounds();
  if (right) {
    AddLinesOf(*right, 1, _lines);
    bounds.Add(right->Bounds());
  }
  const bool is_noded = TryNodings(0, bounds, [&](const Noding& noding) {
    return _noder.Split(_lines, noding, _pieces) && _graph.Build(_pieces);
  });
  SDB_ENSURE(is_noded, kNotNoded);
}

void Linework::Node(const PlaneShape& shape, LineSet& nodes) {
  Read(shape, nullptr);
  for (uint32_t edge = 0; edge != _graph.Edges().size(); ++edge) {
    _graph.AddVertices(2 * edge, nodes);
    nodes.Close({});
  }
}

bool Linework::Split(const PlaneShape& lines, const PlaneShape& blade,
                     LineSet& parts) {
  Read(lines, &blade);
  containers::FlatHashSet<PlaceKey> cuts;
  for (const auto& edge : _graph.Edges()) {
    if (edge.claims[1].kind == EdgeClaim::Kind::None) {
      continue;
    }
    if (edge.claims[0].kind != EdgeClaim::Kind::None) {
      return false;
    }
    cuts.insert(KeyOf(_pieces.At(edge.first)));
    cuts.insert(KeyOf(_pieces.At(edge.Last())));
  }
  uint32_t line = 0;
  for (const auto& piece : _pieces.Lines()) {
    if (piece.source.input != 0) {
      continue;
    }
    const bool goes_on = parts.OpenSize() != 0 && piece.source.line == line &&
                         !cuts.contains(KeyOf(_pieces.At(piece.first)));
    if (parts.OpenSize() != 0 && !goes_on) {
      parts.Close({});
    }
    for (auto at = piece.first; at <= piece.Last(); ++at) {
      parts.AddUnlessRepeated(_pieces.At(at), _pieces.ZAt(at));
    }
    line = piece.source.line;
  }
  if (parts.OpenSize() != 0) {
    parts.Close({});
  }
  return true;
}

void Linework::Share(const PlaneShape& left, const PlaneShape& right,
                     LineSet& forward, LineSet& backward) {
  Read(left, &right);
  for (const bool is_forward : {true, false}) {
    _shared.Clear(_pieces.HasZ());
    for (uint32_t at = 0; at != _graph.Edges().size(); ++at) {
      const auto& [own, other] = _graph.Edges()[at].claims;
      if (own.kind == EdgeClaim::Kind::None ||
          other.kind == EdgeClaim::Kind::None) {
        continue;
      }
      const bool follows = own.area_on_right >= 0;
      if (is_forward == ((other.area_on_right >= 0) == follows)) {
        _graph.AddVertices(follows ? 2 * at : 2 * at + 1, _shared);
        _shared.Close({});
      }
    }
    _merger.Merge(_shared, /*is_directed=*/true,
                  is_forward ? forward : backward);
  }
}

}  // namespace irs::geo
