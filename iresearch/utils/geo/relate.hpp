////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2024 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

class IntersectionMatrix {
 public:
  static constexpr int8_t kNone = -1;
  static constexpr int8_t kAny = -2;
  static constexpr int8_t kIgnored = -3;

  IntersectionMatrix() noexcept { _cells.fill(kNone); }

  static std::optional<IntersectionMatrix> Parse(std::string_view text);

  int8_t At(Location left, Location right) const noexcept {
    return _cells[IndexOf(left, right)];
  }

  void Set(Location left, Location right, int8_t dimension) noexcept {
    _cells[IndexOf(left, right)] = dimension;
  }

  bool Meets(Location left, Location right) const noexcept {
    return At(left, right) >= 0;
  }

  bool Matches(const IntersectionMatrix& pattern) const noexcept;

  std::string ToString() const;

 private:
  static size_t IndexOf(Location left, Location right) noexcept {
    return 3 * static_cast<size_t>(left) + static_cast<size_t>(right);
  }

  std::array<int8_t, 9> _cells;
};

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

class PointPlaces {
 public:
  explicit constexpr PointPlaces(Relation of_area_and_point) noexcept
    : _places{[&] {
        constexpr auto kBits = [](auto... locations) {
          return static_cast<uint8_t>(
            ((1U << static_cast<uint8_t>(locations)) | ...));
        };
        switch (of_area_and_point) {
          case Relation::Disjoint:
            return kBits(Location::Exterior);
          case Relation::Touches:
            return kBits(Location::Boundary);
          case Relation::Contains:
          case Relation::ContainsProperly:
            return kBits(Location::Interior);
          case Relation::Intersects:
          case Relation::Covers:
            return kBits(Location::Interior, Location::Boundary);
          default:
            return uint8_t{0};
        }
      }()} {}

  constexpr bool Decide() const noexcept { return _places != 0; }
  constexpr bool Hold(Location point) const noexcept {
    return (_places >> static_cast<uint8_t>(point) & 1) != 0;
  }

 private:
  uint8_t _places;
};

enum class BoundaryRule : uint8_t {
  OddEnds = 1,
  AnyEnd,
  SharedEnds,
  SingleEnd,
};

class RelateShape {
 public:
  struct Place {
    Location location = Location::Exterior;
    int8_t dimension = -1;
  };

  void Read(const GeometryRow& row);
  template<typename Drawing>
  void ReadDrawing(const Drawing& drawing) {
    _shape.Clear();
    drawing.Read(_shape);
    Classify();
  }
  void PrepareToShare() const {
    _shape.PrepareToShare();
    UniquePoints();
    LineEnds();
  }
  void SetBoundary(BoundaryRule rule) noexcept {
    _has_line_ends &= rule == _boundary;
    _boundary = rule;
  }

  const PlaneShape& Shape() const noexcept { return _shape; }

  bool Has(int8_t dimension) const noexcept { return _has[dimension]; }
  bool HasEdges() const noexcept { return _has[1] || _has[2]; }
  int8_t Dimension() const noexcept { return _dimension; }
  int8_t RealDimension() const noexcept {
    return _dimension == 1 && _without_length ? 0 : _dimension;
  }
  bool HasFlatLines() const noexcept { return _has_flat_lines; }
  bool NeedsSelfNoding() const noexcept;
  bool HasLineEnds() const;

  Place LocateLineEnd(const Point& point) const;
  Place Locate(const Point& point) const;
  Place LocateNode(const Point& point, std::optional<uint32_t> polygonal) const;

  std::span<const Point> UniquePoints() const;

 private:
  void Classify() noexcept;
  bool IsPolygonal() const noexcept {
    return _has[2] && !_has[0] && !_has[1] && _shape.PolygonalCount() == 1;
  }
  bool IsLineEnd(const Point& point) const;
  Location LocateInAreas(const Point& point,
                         std::optional<uint32_t> polygonal) const;
  Location LocateBetweenAreas(const Point& point) const;
  Place LocateIn(const Point& point, bool is_node,
                 std::optional<uint32_t> polygonal) const;
  std::span<const Point> LineEnds() const;

  PlaneShape _shape;
  mutable std::vector<Point> _points;
  mutable std::vector<Point> _line_ends;
  mutable bool _has_points = false;
  mutable bool _has_line_ends = false;
  std::array<bool, 3> _has{};
  bool _without_length = false;
  bool _has_flat_lines = false;
  int8_t _dimension = -1;
  BoundaryRule _boundary = BoundaryRule::OddEnds;
};

struct NodeSection {
  Point node;
  std::array<std::optional<Point>, 2> ends;
  uint32_t element;
  uint32_t run;
  std::optional<uint32_t> polygonal;
  int8_t dimension;
  bool first;
  bool shell;
  bool at_vertex;
};

struct NodeEdge {
  struct Sides {
    bool IsKnown() const noexcept { return dimension >= 0; }

    int8_t dimension = -1;
    std::optional<Location> left;
    std::optional<Location> right;
    std::optional<Location> on;
  };

  Point to;
  std::array<Sides, 2> sides;
};

class Relate {
 public:
  bool Holds(Relation relation, const RelateShape& left,
             const RelateShape& right);
  bool Matches(const IntersectionMatrix& pattern, const RelateShape& left,
               const RelateShape& right);
  IntersectionMatrix MatrixOf(const RelateShape& left,
                              const RelateShape& right);

  struct SectionAt {
    Point node;
    uint32_t at;
  };

  struct Scratch {
    std::vector<NodeSection> sections;
    std::vector<SectionAt> order;
    std::vector<NodeSection> node;
    std::vector<NodeSection> converted;
    std::vector<NodeEdge> edges;
    std::vector<EdgeTree::Pair> pairs;
  };

 private:
  Scratch _scratch;
};

}  // namespace irs::geo
