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
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/disjoint_sets.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

enum class Flaw : uint8_t {
  NotFinite,
  TooFewPoints,
  SelfIntersection,
  RingSelfIntersection,
  HoleOutsideShell,
  NestedHoles,
  NestedShells,
  DisconnectedInterior,
};

struct FlawAt {
  Flaw flaw;
  Point at;
};

inline constexpr uint32_t kFewVertices = 17;

bool IsSmallRingValid(const Vertices& ring) noexcept;

class Validity {
 public:
  bool IsValid(const GeometryRow& row, bool allows_inverted);
  std::optional<FlawAt> FindFlaw(const GeometryRow& row, bool allows_inverted);
  bool IsValidRing(const Vertices& ring);
  bool IsSimple(const GeometryRow& row);

  std::optional<FlawAt> Check(const PlaneShape& shape);

 private:
  struct Touch {
    friend bool operator==(const Touch&, const Touch&) noexcept = default;
    friend auto operator<=>(const Touch&, const Touch&) noexcept = default;

    uint32_t element;
    Point at;
    uint32_t run;
  };

  struct FirstFlaw {
    FlawAt flaw;
    uint32_t edge;
    uint32_t other;
  };

  std::optional<FlawAt> CheckVertices(const PlaneShape& shape) const;
  std::optional<FlawAt> CheckEdges(const PlaneShape& shape);
  std::optional<Flaw> Meet(const PlaneShape& shape, const EdgeAt& left,
                           const EdgeAt& right, Point& at);
  std::optional<FlawAt> CheckHoles(const PlaneShape& shape);
  std::optional<FlawAt> CheckShells(const PlaneShape& shape);
  std::optional<FlawAt> CheckInterior();
  bool IsSimple(const PlaneShape& shape);

  bool _allows_inverted = false;
  bool _needs_place = false;
  EdgePairs _pairs;
  EdgeTree _tree;
  std::vector<EdgeTree::Pair> _open;
  std::vector<Touch> _touches;
  std::optional<Point> _inner_touch;
  containers::DisjointSets _joined;
  std::vector<Point> _points;
};

}  // namespace irs::geo

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<irs::geo::Flaw>(irs::geo::Flaw flaw) noexcept {
  switch (flaw) {
    case irs::geo::Flaw::NotFinite:
      return "Invalid Coordinate";
    case irs::geo::Flaw::TooFewPoints:
      return "Too few points in geometry component";
    case irs::geo::Flaw::SelfIntersection:
      return "Self-intersection";
    case irs::geo::Flaw::RingSelfIntersection:
      return "Ring Self-intersection";
    case irs::geo::Flaw::HoleOutsideShell:
      return "Hole lies outside shell";
    case irs::geo::Flaw::NestedHoles:
      return "Holes are nested";
    case irs::geo::Flaw::NestedShells:
      return "Nested shells";
    case irs::geo::Flaw::DisconnectedInterior:
      return "Interior is disconnected";
  }
  return default_tag;
}
