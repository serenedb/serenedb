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
#include <optional>
#include <string_view>

namespace irs::geo {

enum class Relation : uint8_t {
  Intersects,
  Disjoint,
  Contains,
  Within,
  Covers,
  CoveredBy,
  Crosses,
  Equals,
  Overlaps,
  Touches,
  ContainsProperly,
  WithinProperly,
};

constexpr Relation Mirrored(Relation relation) noexcept {
  switch (relation) {
    case Relation::Contains:
      return Relation::Within;
    case Relation::Within:
      return Relation::Contains;
    case Relation::Covers:
      return Relation::CoveredBy;
    case Relation::CoveredBy:
      return Relation::Covers;
    case Relation::ContainsProperly:
      return Relation::WithinProperly;
    case Relation::WithinProperly:
      return Relation::ContainsProperly;
    default:
      return relation;
  }
}

enum class Extent : uint8_t {
  Shape,
  Centroid,
  Vertex,
  Farthest,
  Box,
  Left,
  Right,
  Below,
  Above,
};

constexpr Extent Mirrored(Extent extent) noexcept {
  switch (extent) {
    case Extent::Left:
      return Extent::Right;
    case Extent::Right:
      return Extent::Left;
    case Extent::Below:
      return Extent::Above;
    case Extent::Above:
      return Extent::Below;
    default:
      return extent;
  }
}

enum class BoxRule : uint8_t {
  Meet,
  FirstCovers,
  SecondCovers,
  Same,
};

struct PairRule {
  enum class Answer : uint8_t {
    AreNear,
    AreApart,
    Distance,
  };

  static constexpr PairRule Of(Relation relation) noexcept {
    PairRule rule{.relation = relation};
    switch (relation) {
      case Relation::Disjoint:
        rule.answer = Answer::AreApart;
        rule.holds_inside = true;
        break;
      case Relation::Intersects:
        rule.holds_inside = true;
        break;
      case Relation::Contains:
      case Relation::Covers:
      case Relation::ContainsProperly:
        rule.boxes = BoxRule::FirstCovers;
        rule.holds_inside = true;
        break;
      case Relation::Within:
      case Relation::CoveredBy:
      case Relation::WithinProperly:
        rule.boxes = BoxRule::SecondCovers;
        rule.holds_inside = true;
        break;
      case Relation::Equals:
        rule.boxes = BoxRule::Same;
        break;
      default:
        break;
    }
    return rule;
  }

  static constexpr PairRule OfBoxes(BoxRule boxes, bool is_flat) noexcept {
    return {
      .extent = Extent::Box,
      .boxes = boxes,
      .holds_inside = is_flat && boxes != BoxRule::Same,
      .is_flat = is_flat,
    };
  }

  constexpr bool IsAboutBoxes() const noexcept { return extent >= Extent::Box; }

  constexpr bool IsAboutShapes() const noexcept {
    return extent == Extent::Shape && is_flat && holds_inside && radius == 0;
  }

  constexpr bool HoldsInside(bool column_is_first) const noexcept {
    return holds_inside && (boxes == BoxRule::Meet ||
                            boxes == (column_is_first ? BoxRule::SecondCovers
                                                      : BoxRule::FirstCovers));
  }

  std::string_view within;
  Answer answer = Answer::AreNear;
  Extent extent = Extent::Shape;
  BoxRule boxes = BoxRule::Meet;
  std::optional<Relation> relation;
  uint8_t farthest = 0;
  uint8_t use_spheroid = 0;
  uint8_t radius = 0;
  uint8_t pattern = 0;
  bool holds_inside = false;
  bool is_flat = true;
  bool is_on_spheroid = false;
  bool is_rounded = false;
};

}  // namespace irs::geo
