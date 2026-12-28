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

#include "iresearch/utils/geo/relate.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <ranges>
#include <span>
#include <tuple>
#include <utility>

namespace irs::geo {
namespace {

using enum Location;

constexpr std::array kLocations{Interior, Boundary, Exterior};

constexpr size_t IndexOf(bool first) noexcept { return first ? 0 : 1; }

class NodeBuilder {
 public:
  NodeBuilder(const Point& node, std::vector<NodeEdge>& edges) noexcept
    : _node{node}, _edges{edges} {
    _edges.clear();
  }

  void Add(std::span<NodeSection> sections,
           std::vector<NodeSection>& converted) {
    for (size_t at = 0; at != sections.size();) {
      const auto& section = sections[at];
      auto end = at + 1;
      while (section.dimension == 2 && end != sections.size() &&
             sections[end].first == section.first &&
             sections[end].element == section.element) {
        ++end;
      }
      if (end - at == 1) {
        Add(section);
      } else {
        converted.clear();
        Convert(sections.subspan(at, end - at), converted);
        absl::c_for_each(converted,
                         [&](const NodeSection& each) { Add(each); });
      }
      at = end;
    }
  }

  void Finish(bool first, bool in_area) {
    const auto side = IndexOf(first);
    if (in_area) {
      absl::c_for_each(_edges,
                       [&](NodeEdge& edge) { SetInside(edge.sides[side]); });
      return;
    }
    const auto known = absl::c_find_if(
      _edges, [&](const NodeEdge& edge) { return edge.sides[side].IsKnown(); });
    const auto start = known == _edges.end()
                         ? size_t{0}
                         : static_cast<size_t>(known - _edges.begin());
    auto location = known == _edges.end()
                      ? Exterior
                      : known->sides[side].left.value_or(Exterior);
    for (size_t step = 0; step != _edges.size(); ++step) {
      auto& sides = _edges[(start + step) % _edges.size()].sides[side];
      if (step == 0 && sides.IsKnown()) {
        continue;
      }
      sides.left = sides.left.value_or(location);
      sides.right = sides.right.value_or(location);
      sides.on = sides.on.value_or(location);
      location = *sides.left;
    }
  }

  bool HasExteriorEdge(bool first) const {
    return absl::c_any_of(_edges, [&](const NodeEdge& edge) {
      const auto& sides = edge.sides[IndexOf(first)];
      return sides.left == Exterior || sides.right == Exterior;
    });
  }

 private:
  static void SetInside(NodeEdge::Sides& sides) noexcept {
    sides.left = Interior;
    sides.right = Interior;
    sides.on = Interior;
  }

  void Add(const NodeSection& section) {
    if (section.dimension == 1) {
      AddEdge(section, 0, /*forward=*/false);
      AddEdge(section, 1, /*forward=*/false);
      return;
    }
    auto from = AddEdge(section, 0, /*forward=*/false);
    const auto count = _edges.size();
    const auto to = AddEdge(section, 1, /*forward=*/true);
    if (!from || !to) {
      return;
    }
    if (_edges.size() != count && *to <= *from) {
      ++*from;
    }
    const auto side = IndexOf(section.first);
    const auto next = [&](size_t at) {
      return at + 1 == _edges.size() ? 0 : at + 1;
    };
    for (auto at = next(*from); at != *to; at = next(at)) {
      SetInside(_edges[at].sides[side]);
    }
    const auto before = *from == 0 ? _edges.size() - 1 : *from - 1;
    if (_edges[before].sides[side].left == Interior) {
      SetInside(_edges[*from].sides[side]);
    }
    if (_edges[next(*to)].sides[side].right == Interior) {
      SetInside(_edges[*to].sides[side]);
    }
  }

  std::optional<size_t> AddEdge(const NodeSection& section, size_t end,
                                bool forward) {
    const auto& to = section.ends[end];
    if (!to || *to == _node) {
      return std::nullopt;
    }
    const bool area = section.dimension == 2;
    const auto left = area && !forward ? Interior : Exterior;
    const auto right = area && forward ? Interior : Exterior;
    const auto on = area ? Boundary : Interior;
    size_t at = 0;
    for (; at != _edges.size(); ++at) {
      const auto order = CompareAngles(_node, _edges[at].to, *to);
      if (order == 0) {
        Merge(_edges[at].sides[IndexOf(section.first)], section.dimension, left,
              right, on);
        return at;
      }
      if (order > 0) {
        break;
      }
    }
    NodeEdge edge{.to = *to, .sides = {}};
    edge.sides[IndexOf(section.first)] = {
      .dimension = section.dimension, .left = left, .right = right, .on = on};
    _edges.insert(_edges.begin() + static_cast<ptrdiff_t>(at), edge);
    return at;
  }

  static void Merge(NodeEdge::Sides& sides, int8_t dimension, Location left,
                    Location right, Location on) noexcept {
    if (!sides.IsKnown()) {
      sides = {.dimension = dimension, .left = left, .right = right, .on = on};
      return;
    }
    if (on == Boundary && sides.dimension == 1) {
      sides.dimension = 2;
      sides.on = Boundary;
    }
    if (sides.left != Interior) {
      sides.left = left;
    }
    if (sides.right != Interior) {
      sides.right = right;
    }
  }

  void Convert(std::span<NodeSection> sections,
               std::vector<NodeSection>& converted) const {
    const auto key = [](const NodeSection& section) {
      return std::tuple{section.run, section.ends[0], section.ends[1]};
    };
    absl::c_stable_sort(
      sections, [&](const NodeSection& left, const NodeSection& right) {
        return CompareAngles(_node, *left.ends[0], *right.ends[0]) < 0;
      });
    const auto repeated = std::ranges::unique(sections, {}, key);
    const auto count = sections.size() - repeated.size();
    if (count == 1) {
      converted.push_back(sections[0]);
      return;
    }
    const auto next = [&](size_t at) { return at + 1 == count ? 0 : at + 1; };
    const auto add = [&](const NodeSection& like,
                         const std::optional<Point>& from,
                         const std::optional<Point>& to) {
      auto section = like;
      section.shell = true;
      section.ends = {from, to};
      converted.push_back(section);
    };
    size_t shell = 0;
    while (shell != count && !sections[shell].shell) {
      ++shell;
    }
    if (shell == count) {
      for (size_t at = 0; at != count; ++at) {
        add(sections[0], sections[at].ends[0], sections[next(at)].ends[1]);
      }
      return;
    }
    auto current = shell;
    do {
      const auto& own = sections[current];
      auto from = own.ends[0];
      auto at = next(current);
      for (; !sections[at].shell; at = next(at)) {
        add(own, from, sections[at].ends[1]);
        from = sections[at].ends[0];
      }
      add(own, from, own.ends[1]);
      current = at;
    } while (current != shell);
  }

  Point _node;
  std::vector<NodeEdge>& _edges;
};

class Verdict {
 public:
  explicit Verdict(Relation relation) noexcept : _relation{relation} {
    if (relation == Relation::ContainsProperly) {
      _pattern = IntersectionMatrix::Parse("T**FF*FF*");
    } else if (relation == Relation::WithinProperly) {
      _pattern = IntersectionMatrix::Parse("TFF*FF***");
    }
    _matrix.Set(Exterior, Exterior, 2);
  }

  explicit Verdict(const IntersectionMatrix& pattern) noexcept
    : _pattern{pattern} {
    _matrix.Set(Exterior, Exterior, 2);
  }

  Verdict() noexcept { _matrix.Set(Exterior, Exterior, 2); }

  const IntersectionMatrix& Matrix() const noexcept { return _matrix; }
  bool IsKnown() const noexcept { return _value.has_value(); }
  bool Value() const noexcept { return _value.value_or(false); }

  bool RequiresSelfNoding() const noexcept {
    return _relation != Relation::Intersects && _relation != Relation::Disjoint;
  }

  bool RequiresMeeting() const noexcept {
    if (_pattern) {
      return IsWanted(Interior, Interior) || IsWanted(Interior, Boundary) ||
             IsWanted(Boundary, Interior) || IsWanted(Boundary, Boundary);
    }
    return _relation && _relation != Relation::Disjoint &&
           _relation != Relation::Equals;
  }

  bool RequiresCover(bool by_first) const noexcept {
    using enum Relation;
    return by_first ? _relation == Contains || _relation == Covers ||
                        _relation == ContainsProperly
                    : _relation == Within || _relation == CoveredBy ||
                        _relation == WithinProperly;
  }

  bool RequiresExteriorCheck(bool first) const noexcept {
    if (_relation == Relation::Intersects || _relation == Relation::Disjoint) {
      return false;
    }
    return !RequiresCover(first);
  }

  void Start(int8_t left, int8_t right) noexcept {
    _left = left;
    _right = right;
    using enum Relation;
    if (!_relation) {
      return;
    }
    const auto can_cover = [](int8_t cover, int8_t covered) {
      return (cover == 0 && covered == 1) || cover >= covered;
    };
    switch (*_relation) {
      case Contains:
      case Covers:
        Require(can_cover(left, right));
        break;
      case Within:
      case CoveredBy:
        Require(can_cover(right, left));
        break;
      case Crosses:
        Require(left != right || left == 1);
        break;
      case Overlaps:
        Require(left == right);
        break;
      case Touches:
        Require(left != 0 || right != 0);
        break;
      default:
        break;
    }
  }

  void Start(const Box& left, const Box& right) noexcept {
    const bool meet = !left.IsEmpty() && !right.IsEmpty() && left.Meets(right);
    if (_relation == Relation::Disjoint) {
      if (!meet) {
        Decide(true);
      }
      return;
    }
    if (_relation == Relation::Equals) {
      if (left.IsEmpty() && right.IsEmpty()) {
        Decide(true);
      }
      Require(left.low == right.low && left.high == right.high);
      return;
    }
    if (RequiresMeeting()) {
      Require(meet);
    }
    if (RequiresCover(true)) {
      Require(left.Covers(right));
    }
    if (RequiresCover(false)) {
      Require(right.Covers(left));
    }
  }

  void Update(Location left, Location right, int8_t dimension) noexcept {
    if (_relation == Relation::Intersects || _relation == Relation::Disjoint) {
      if (left != Exterior && right != Exterior) {
        Decide(_relation == Relation::Intersects);
      }
      return;
    }
    if (dimension <= _matrix.At(left, right)) {
      return;
    }
    _matrix.Set(left, right, dimension);
    if (IsDetermined()) {
      Decide(Evaluate());
    }
  }

  void Finish() noexcept { Decide(Evaluate()); }

  void DecideUnknown() noexcept { Decide(_relation == Relation::Disjoint); }

  void Decide(bool value) noexcept {
    if (!_value) {
      _value = value;
    }
  }

 private:
  void Require(bool condition) noexcept {
    if (!condition) {
      Decide(false);
    }
  }

  bool IsWanted(Location left, Location right) const noexcept {
    const auto cell = _pattern->At(left, right);
    return cell == IntersectionMatrix::kAny || cell >= 0;
  }

  bool Meets(Location left, Location right) const noexcept {
    return _matrix.Meets(left, right);
  }

  bool LeavesFirst() const noexcept {
    return Meets(Exterior, Interior) || Meets(Exterior, Boundary);
  }

  bool LeavesSecond() const noexcept {
    return Meets(Interior, Exterior) || Meets(Boundary, Exterior);
  }

  bool HasCommonPoint() const noexcept {
    return Meets(Interior, Interior) || Meets(Interior, Boundary) ||
           Meets(Boundary, Interior) || Meets(Boundary, Boundary);
  }

  bool Overlap() const noexcept {
    const bool meet = _left == 1 ? _matrix.At(Interior, Interior) == 1
                                 : Meets(Interior, Interior);
    return meet && Meets(Interior, Exterior) && Meets(Exterior, Interior);
  }

  bool Cross() const noexcept {
    if (_left == _right) {
      return _matrix.At(Interior, Interior) == 0;
    }
    return Meets(Interior, Interior) &&
           (_left < _right ? Meets(Interior, Exterior)
                           : Meets(Exterior, Interior));
  }

  bool IsDetermined() const noexcept {
    if (_pattern) {
      return absl::c_any_of(kLocations, [&](Location left) {
        return absl::c_any_of(kLocations, [&](Location right) {
          const auto wanted = _pattern->At(left, right);
          return wanted >= IntersectionMatrix::kNone &&
                 _matrix.At(left, right) > wanted;
        });
      });
    }
    using enum Relation;
    if (!_relation) {
      return false;
    }
    switch (*_relation) {
      case Contains:
      case Covers:
        return LeavesFirst();
      case Within:
      case CoveredBy:
        return LeavesSecond();
      case Crosses:
        return _left == _right ? _matrix.At(Interior, Interior) > 0 : Cross();
      case Equals:
        return LeavesFirst() || LeavesSecond();
      case Overlaps:
        return Overlap();
      case Touches:
        return Meets(Interior, Interior);
      default:
        return false;
    }
  }

  bool Evaluate() const noexcept {
    if (_pattern) {
      return _matrix.Matches(*_pattern);
    }
    using enum Relation;
    if (!_relation) {
      return true;
    }
    switch (*_relation) {
      case Intersects:
        return false;
      case Disjoint:
        return true;
      case Contains:
        return Meets(Interior, Interior) && !LeavesFirst();
      case Within:
        return Meets(Interior, Interior) && !LeavesSecond();
      case Covers:
        return HasCommonPoint() && !LeavesFirst();
      case CoveredBy:
        return HasCommonPoint() && !LeavesSecond();
      case Crosses:
        return Cross();
      case Equals:
        return _left == _right && Meets(Interior, Interior) && !LeavesFirst() &&
               !LeavesSecond();
      case Overlaps:
        return Overlap();
      case Touches:
        return !Meets(Interior, Interior) && HasCommonPoint();
      default:
        return false;
    }
  }

  std::optional<Relation> _relation;
  std::optional<IntersectionMatrix> _pattern;
  IntersectionMatrix _matrix;
  std::optional<bool> _value;
  int8_t _left = -1;
  int8_t _right = -1;
};

class Evaluation {
 public:
  Evaluation(Verdict& verdict, const RelateShape& left,
             const RelateShape& right, Relate::Scratch& scratch) noexcept
    : _verdict{verdict}, _shapes{&left, &right}, _scratch{scratch} {}

  void Decide() {
    const auto& left = Of(true);
    const auto& right = Of(false);
    if (left.Shape().HasNaN() || right.Shape().HasNaN()) {
      _verdict.DecideUnknown();
      return;
    }
    const auto& box = left.Shape().Bounds();
    const auto& other = right.Shape().Bounds();
    if ((_verdict.RequiresCover(true) &&
         (other.IsEmpty() || !box.Covers(other))) ||
        (_verdict.RequiresCover(false) &&
         (box.IsEmpty() || !other.Covers(box))) ||
        (_verdict.RequiresMeeting() && !box.Meets(other))) {
      _verdict.Decide(false);
      return;
    }
    const auto dimension = left.RealDimension();
    const auto other_dimension = right.RealDimension();
    _verdict.Start(dimension, other_dimension);
    if (_verdict.IsKnown()) {
      return;
    }
    _verdict.Start(box, other);
    if (_verdict.IsKnown()) {
      return;
    }
    StartExteriors(dimension, other_dimension);
    if (dimension == 0 && other_dimension == 0) {
      ComparePoints();
      _verdict.Finish();
      return;
    }
    LocatePointsOf(false);
    if (_verdict.IsKnown()) {
      return;
    }
    LocatePointsOf(true);
    if (_verdict.IsKnown()) {
      return;
    }
    if (left.HasEdges() && right.HasEdges()) {
      IntersectEdges();
    }
    _verdict.Finish();
  }

 private:
  const RelateShape& Of(bool first) const noexcept {
    return *_shapes[IndexOf(first)];
  }

  void Update(bool first, Location own, Location other, int8_t dimension) {
    if (first) {
      _verdict.Update(own, other, dimension);
    } else {
      _verdict.Update(other, own, dimension);
    }
  }

  void StartExteriors(int8_t left, int8_t right) {
    for (const bool first : {true, false}) {
      const auto own = first ? left : right;
      const auto other = first ? right : left;
      if (own == other) {
        continue;
      }
      if (other < 0) {
        StartAlone(first);
      } else if (own == 1 && other == 0) {
        Update(first, Interior, Exterior, 1);
      } else if (own == 2 && other >= 0) {
        Update(first, Interior, Exterior, 2);
        if (other == 0) {
          Update(first, Boundary, Exterior, 1);
        }
      }
    }
  }

  void StartAlone(bool first) {
    const auto& shape = Of(first);
    switch (shape.Dimension()) {
      case 0:
        Update(first, Interior, Exterior, 0);
        break;
      case 1:
        if (shape.HasLineEnds()) {
          Update(first, Boundary, Exterior, 0);
        }
        Update(first, Interior, Exterior, 1);
        break;
      case 2:
        Update(first, Boundary, Exterior, 1);
        Update(first, Interior, Exterior, 2);
        break;
      default:
        break;
    }
  }

  void ComparePoints() {
    const auto left = Of(true).UniquePoints();
    const auto right = Of(false).UniquePoints();
    size_t common = 0;
    for (const auto& point : right) {
      if (absl::c_binary_search(left, point)) {
        ++common;
        _verdict.Update(Interior, Interior, 0);
      } else {
        _verdict.Update(Exterior, Interior, 0);
      }
      if (_verdict.IsKnown()) {
        return;
      }
    }
    if (common < left.size()) {
      _verdict.Update(Interior, Exterior, 0);
    }
  }

  void LocatePointsOf(bool first) {
    LocatePoints(first);
    if (_verdict.IsKnown() ||
        (!Of(!first).Has(2) && !_verdict.RequiresExteriorCheck(first))) {
      return;
    }
    LocateLineEnds(first);
    if (!_verdict.IsKnown()) {
      LocateRings(first);
    }
  }

  RelateShape::Place InOther(bool first, const Point& point) const {
    const auto& other = Of(!first);
    auto place = other.Locate(point);
    if (place.location == Exterior) {
      place.dimension = other.Dimension();
    }
    return place;
  }

  void LocatePoints(bool first) {
    const auto& own = Of(first);
    if (!own.Has(0)) {
      return;
    }
    const auto& shape = own.Shape();
    const bool only_points = own.RealDimension() <= 0;
    for (const auto& run : shape.Runs()) {
      if (run.role != Role::Point) {
        continue;
      }
      for (auto at = run.first; at != run.first + run.size; ++at) {
        const auto point = shape.At(at);
        if (!only_points && own.Locate(point).dimension != 0) {
          continue;
        }
        const auto [location, dimension] = InOther(first, point);
        Update(first, Interior, location, 0);
        if (dimension == 2) {
          Update(first, Exterior, Interior, 2);
          Update(first, Exterior, Boundary, 1);
        }
        if (_verdict.IsKnown()) {
          return;
        }
      }
    }
  }

  void LocateLineEnds(bool first) {
    const auto& own = Of(first);
    if (!own.Has(1)) {
      return;
    }
    const auto& shape = own.Shape();
    const auto& box = Of(!first).Shape().Bounds();
    bool interior_leaves = false;
    bool boundary_leaves = false;
    const auto locate = [&](const Point& point) {
      const auto place = own.LocateLineEnd(point);
      if (place.dimension != 1) {
        return;
      }
      const auto [location, dimension] = InOther(first, point);
      Update(first, place.location, location, 0);
      if (dimension == 1 && location == Exterior) {
        Update(first, Interior, Exterior, 1);
      } else if (dimension == 2 && location != Boundary) {
        Update(first, Interior, location, 1);
        Update(first, Exterior, location, 2);
      }
      if (location == Exterior) {
        (place.location == Interior ? interior_leaves : boundary_leaves) = true;
      }
    };
    for (const auto& run : shape.Runs()) {
      if (run.role != Role::Line ||
          (interior_leaves && boundary_leaves && !run.box.Meets(box))) {
        continue;
      }
      const auto start = shape.At(run.first);
      const auto end = shape.At(run.first + run.size - 1);
      locate(start);
      if (!_verdict.IsKnown() && start != end) {
        locate(end);
      }
      if (_verdict.IsKnown()) {
        return;
      }
    }
  }

  void LocateRings(bool first) {
    const auto& own = Of(first);
    const auto& other = Of(!first);
    if (!own.Has(2) || other.Dimension() < 1) {
      return;
    }
    const auto& shape = own.Shape();
    const auto& box = other.Shape().Bounds();
    bool leaves = false;
    for (const auto& run : shape.Runs()) {
      if (!run.IsRing() || (leaves && !run.box.Meets(box))) {
        continue;
      }
      const auto point = shape.At(run.first);
      const auto in_own = own.LocateNode(point, std::nullopt).location;
      const auto [location, dimension] = InOther(first, point);
      AddRingVertex(first, in_own, location, dimension);
      leaves |= location == Exterior;
      if (_verdict.IsKnown()) {
        return;
      }
    }
  }

  void AddRingVertex(bool first, Location own, Location other,
                     int8_t dimension) {
    if (other == Exterior) {
      Update(first, Interior, Exterior, 2);
      if (own == Boundary) {
        Update(first, Boundary, Exterior, 1);
        Update(first, Exterior, Exterior, 2);
      }
      return;
    }
    if (dimension == 0) {
      Update(first, own, Interior, 0);
      Update(first, Interior, Exterior, 2);
      if (own == Boundary) {
        Update(first, Boundary, Exterior, 1);
      }
    } else if (dimension == 1) {
      Update(first, own, other, 0);
      if (own == Interior) {
        Update(first, Interior, Exterior, 2);
      }
    } else if (other == Boundary) {
      if (own == Boundary) {
        Update(first, Boundary, Boundary, 0);
      } else {
        Update(first, Interior, Interior, 2);
        Update(first, Interior, Boundary, 1);
        Update(first, Interior, Exterior, 2);
      }
    } else {
      Update(first, Interior, other, 2);
      if (own == Boundary) {
        Update(first, Boundary, other, 1);
        Update(first, Exterior, other, 2);
      }
    }
  }

  void IntersectEdges() {
    const auto& box = Of(true).Shape().Bounds();
    const auto& other = Of(false).Shape().Bounds();
    if (!box.Meets(other)) {
      return;
    }
    const Box common{
      {std::max(box.low.x, other.low.x), std::max(box.low.y, other.low.y)},
      {std::min(box.high.x, other.high.x), std::min(box.high.y, other.high.y)}};
    _scratch.sections.clear();
    IntersectTrees(true, false, common);
    if (_verdict.RequiresSelfNoding() &&
        (Of(true).NeedsSelfNoding() || Of(false).NeedsSelfNoding())) {
      for (const bool first : {true, false}) {
        if (!_verdict.IsKnown()) {
          IntersectTrees(first, first, common);
        }
      }
    }
    if (!_verdict.IsKnown()) {
      EvaluateNodes();
    }
  }

  void IntersectTrees(bool first, bool second, const Box& common) {
    const auto& tree = Of(first).Shape().Tree();
    const auto& other = Of(second).Shape().Tree();
    const bool same = first == second;
    auto& pairs = _scratch.pairs;
    const auto push = [&](const EdgeTree::Node& left,
                          const EdgeTree::Node& right) {
      const auto& box = tree.BoxOf(left);
      const auto& other_box = other.BoxOf(right);
      if (box.Meets(other_box) && box.Meets(common) &&
          other_box.Meets(common)) {
        pairs.emplace_back(left, right);
      }
    };
    pairs.clear();
    push(tree.Root(), other.Root());
    while (!pairs.empty() && !_verdict.IsKnown()) {
      const auto [left, right] = pairs.back();
      pairs.pop_back();
      if (left.level == 0 && right.level == 0) {
        IntersectLeaves(first, tree.LeafOf(left), second, other.LeafOf(right),
                        same);
      } else if (same && left.at == right.at && left.level == right.level) {
        tree.ForEachChild(left, [&](const EdgeTree::Node& child) {
          tree.ForEachChild(right, [&](const EdgeTree::Node& other_child) {
            if (child.at <= other_child.at) {
              push(child, other_child);
            }
          });
        });
      } else if (left.level >= right.level) {
        tree.ForEachChild(
          left, [&](const EdgeTree::Node& child) { push(child, right); });
      } else {
        other.ForEachChild(
          right, [&](const EdgeTree::Node& child) { push(left, child); });
      }
    }
  }

  void IntersectLeaves(bool first, const EdgeTree::Leaf& left, bool second,
                       const EdgeTree::Leaf& right, bool same) {
    if (!left.connected || !right.connected) {
      return;
    }
    const auto& shape = Of(first).Shape();
    const auto& other = Of(second).Shape();
    const bool same_leaf = same && left.first == right.first;
    for (auto i = left.first; i != left.first + left.edges; ++i) {
      const auto from = shape.At(i);
      const auto to = shape.At(i + 1);
      const auto box = Box::Of(from, to);
      for (auto j = same_leaf ? i + 1 : right.first;
           j < right.first + right.edges; ++j) {
        const auto other_from = other.At(j);
        const auto other_to = other.At(j + 1);
        if (!box.Meets(Box::Of(other_from, other_to))) {
          continue;
        }
        if (same && left.run == right.run && j == i + 1 &&
            Side(from, to, other_to) != 0) {
          continue;
        }
        Intersect({first, left.run, i, from, to},
                  {second, right.run, j, other_from, other_to});
        if (_verdict.IsKnown()) {
          return;
        }
      }
    }
  }

  struct Segment {
    bool first;
    uint32_t run;
    uint32_t at;
    Point from;
    Point to;
  };

  void Intersect(const Segment& left, const Segment& right) {
    if (left.from == left.to || right.from == right.to) {
      return;
    }
    const auto meeting = MeetingOf(left.from, left.to, right.from, right.to);
    for (uint8_t at = 0; at != meeting.count; ++at) {
      const auto& point = meeting.points[at];
      if (!meeting.proper && (!Owns(left, point) || !Owns(right, point))) {
        continue;
      }
      const auto left_section = SectionOf(left, point);
      const auto right_section = SectionOf(right, point);
      if (left.first != right.first) {
        Update(left_section, right_section);
      }
      _scratch.sections.push_back(left_section);
      _scratch.sections.push_back(right_section);
    }
  }

  const Run& RunOf(const Segment& segment) const {
    return Of(segment.first).Shape().Runs()[segment.run];
  }

  bool Owns(const Segment& segment, const Point& point) const {
    if (point == segment.from) {
      return true;
    }
    if (point != segment.to) {
      return true;
    }
    const auto& shape = Of(segment.first).Shape();
    const auto& run = RunOf(segment);
    const auto last = run.first + run.size - 1;
    return segment.at + 1 == last && shape.At(run.first) != shape.At(last);
  }

  NodeSection SectionOf(const Segment& segment, const Point& point) const {
    const auto& shape = Of(segment.first).Shape();
    const auto& run = RunOf(segment);
    const auto last = run.first + run.size - 1;
    const bool closed = shape.At(run.first) == shape.At(last);
    const auto before = [&]() -> std::optional<Point> {
      if (segment.from != point) {
        return segment.from;
      }
      if (segment.at != run.first) {
        return shape.At(segment.at - 1);
      }
      return closed ? std::optional{shape.At(last - 1)} : std::nullopt;
    }();
    const auto after = [&]() -> std::optional<Point> {
      if (segment.to != point) {
        return segment.to;
      }
      if (segment.at + 1 != last) {
        return shape.At(segment.at + 2);
      }
      return closed ? std::optional{shape.At(run.first + 1)} : std::nullopt;
    }();
    const bool ring = run.IsRing();
    const bool reversed = ring && shape.IsCounterClockwise(segment.run) ==
                                    (run.role == Role::Shell);
    return {
      .node = point,
      .ends = reversed ? std::array{after, before} : std::array{before, after},
      .element = run.element,
      .run = segment.run,
      .polygonal = ring ? std::optional{run.polygonal} : std::nullopt,
      .dimension = static_cast<int8_t>(ring ? 2 : 1),
      .first = segment.first,
      .shell = run.role == Role::Shell,
      .at_vertex = point == segment.from || point == segment.to,
    };
  }

  static bool IsCrossing(const NodeSection& left, const NodeSection& right) {
    const auto& node = left.node;
    auto low = *left.ends[0];
    auto high = *left.ends[1];
    if (CompareAngles(node, low, high) > 0) {
      std::swap(low, high);
    }
    const auto between = [&](const Point& point) {
      const auto from_low = CompareAngles(node, point, low);
      const auto from_high = CompareAngles(node, point, high);
      if (from_low == 0 || from_high == 0) {
        return 0;
      }
      return from_low > 0 && from_high < 0 ? 1 : -1;
    };
    const auto start = between(*right.ends[0]);
    const auto end = between(*right.ends[1]);
    return start != 0 && end != 0 && start != end;
  }

  void Update(const NodeSection& left, const NodeSection& right) {
    if (left.dimension == 2 && right.dimension == 2 &&
        ((!left.at_vertex && !right.at_vertex) || IsCrossing(left, right))) {
      _verdict.Update(Interior, Interior, 2);
    }
    _verdict.Update(Of(true).LocateNode(left.node, left.polygonal).location,
                    Of(false).LocateNode(right.node, right.polygonal).location,
                    0);
  }

  void EvaluateNodes() {
    auto& sections = _scratch.sections;
    const auto key = [](const NodeSection& section) {
      return std::tuple{section.node,    !section.first, section.dimension,
                        section.element, section.run,    section.ends[0],
                        section.ends[1]};
    };
    absl::c_sort(sections,
                 [&](const NodeSection& left, const NodeSection& right) {
                   return key(left) < key(right);
                 });
    for (auto rest = std::span{sections};
         !rest.empty() && !_verdict.IsKnown();) {
      const auto end = absl::c_find_if(rest, [&](const NodeSection& section) {
        return section.node != rest.front().node;
      });
      const auto node = rest.first(static_cast<size_t>(end - rest.begin()));
      if (node.front().first && !node.back().first) {
        EvaluateNode(node);
      }
      rest = rest.subspan(node.size());
    }
  }

  void EvaluateNode(std::span<NodeSection> sections) {
    const auto point = sections.front().node;
    std::array<bool, 2> in_area;
    for (const bool first : {true, false}) {
      const auto polygonal =
        absl::c_find_if(sections, [&](const NodeSection& section) {
          return section.first == first && section.polygonal;
        });
      const auto place = Of(first).LocateNode(point, polygonal == sections.end()
                                                       ? std::nullopt
                                                       : polygonal->polygonal);
      in_area[IndexOf(first)] =
        place.dimension == 2 && place.location == Interior;
    }
    NodeBuilder node{point, _scratch.edges};
    node.Add(sections, _scratch.converted);
    node.Finish(true, in_area[0]);
    node.Finish(false, in_area[1]);
    const bool areas = Of(true).Dimension() == 2 && Of(false).Dimension() == 2;
    for (const auto& [_, sides] : _scratch.edges) {
      const auto& [left, right] = sides;
      if (areas) {
        _verdict.Update(*left.left, *right.left, 2);
        _verdict.Update(*left.right, *right.right, 2);
      }
      _verdict.Update(*left.on, *right.on, 1);
    }
  }

  Verdict& _verdict;
  std::array<const RelateShape*, 2> _shapes;
  Relate::Scratch& _scratch;
};

}  // namespace

std::optional<IntersectionMatrix> IntersectionMatrix::Parse(
  std::string_view text) {
  IntersectionMatrix matrix;
  if (text.size() != matrix._cells.size()) {
    return std::nullopt;
  }
  for (size_t at = 0; at != text.size(); ++at) {
    switch (absl::ascii_toupper(text[at])) {
      case 'F':
        matrix._cells[at] = kNone;
        break;
      case 'T':
        matrix._cells[at] = kAny;
        break;
      case '*':
        matrix._cells[at] = kIgnored;
        break;
      case '0':
      case '1':
      case '2':
        matrix._cells[at] = static_cast<int8_t>(text[at] - '0');
        break;
      default:
        return std::nullopt;
    }
  }
  return matrix;
}

bool IntersectionMatrix::Matches(
  const IntersectionMatrix& pattern) const noexcept {
  for (size_t at = 0; at != _cells.size(); ++at) {
    const auto wanted = pattern._cells[at];
    if (wanted == kIgnored) {
      continue;
    }
    if (wanted == kAny ? _cells[at] < 0 : _cells[at] != wanted) {
      return false;
    }
  }
  return true;
}

std::string IntersectionMatrix::ToString() const {
  std::string text;
  text.reserve(_cells.size());
  for (const auto cell : _cells) {
    text.push_back(cell == kNone      ? 'F'
                   : cell == kAny     ? 'T'
                   : cell == kIgnored ? '*'
                                      : static_cast<char>('0' + cell));
  }
  return text;
}

void RelateShape::Read(const GeometryRow& row) {
  _shape.Read(row);
  _has = {};
  _has_points = false;
  _has_line_ends = false;
  _without_length = true;
  for (const auto& run : _shape.Runs()) {
    switch (run.role) {
      case Role::Point:
        _has[0] = true;
        break;
      case Role::Line:
        _has[1] = true;
        _without_length &= run.box.low == run.box.high;
        break;
      default:
        _has[2] = true;
    }
  }
  _dimension = static_cast<int8_t>(_has[2] ? 2 : _has[1] ? 1 : _has[0] - 1);
}

bool RelateShape::NeedsSelfNoding() const noexcept {
  return HasEdges() && (!_has[2] || _shape.Runs().size() != 1);
}

std::span<const Point> RelateShape::UniquePoints() const {
  if (!_has_points) {
    _points.clear();
    for (const auto& run : _shape.Runs()) {
      const auto count = run.role == Role::Point ? run.size : 1;
      for (auto at = run.first; at != run.first + count; ++at) {
        _points.push_back(_shape.At(at));
      }
    }
    absl::c_sort(_points);
    _points.erase(std::ranges::unique(_points).begin(), _points.end());
    _has_points = true;
  }
  return _points;
}

std::span<const Point> RelateShape::LineEnds() const {
  if (!_has_line_ends) {
    _line_ends.clear();
    for (const auto& run : _shape.Runs()) {
      if (run.role == Role::Line) {
        _line_ends.push_back(_shape.At(run.first));
        _line_ends.push_back(_shape.At(run.first + run.size - 1));
      }
    }
    absl::c_sort(_line_ends);
    size_t kept = 0;
    for (size_t at = 0; at != _line_ends.size();) {
      auto end = at + 1;
      while (end != _line_ends.size() && _line_ends[end] == _line_ends[at]) {
        ++end;
      }
      if ((end - at) % 2 != 0) {
        _line_ends[kept++] = _line_ends[at];
      }
      at = end;
    }
    _line_ends.resize(kept);
    _has_line_ends = true;
  }
  return _line_ends;
}

bool RelateShape::HasLineEnds() const { return !LineEnds().empty(); }

bool RelateShape::IsLineEnd(const Point& point) const {
  return absl::c_binary_search(LineEnds(), point);
}

bool RelateShape::IsPoint(const Point& point) const {
  return absl::c_any_of(_shape.Runs(), [&](const Run& run) {
    if (run.role != Role::Point || !run.box.Covers(point)) {
      return false;
    }
    for (auto at = run.first; at != run.first + run.size; ++at) {
      if (_shape.At(at) == point) {
        return true;
      }
    }
    return false;
  });
}

bool RelateShape::IsOnLine(const Point& point) const {
  const auto& tree = _shape.Tree();
  const auto is_on = [&](auto&& self, const EdgeTree::Node& node) -> bool {
    if (!tree.BoxOf(node).Covers(point)) {
      return false;
    }
    if (node.level != 0) {
      bool found = false;
      tree.ForEachChild(node, [&](const EdgeTree::Node& child) {
        found = found || self(self, child);
      });
      return found;
    }
    const auto& leaf = tree.LeafOf(node);
    if (_shape.Runs()[leaf.run].role != Role::Line) {
      return false;
    }
    for (auto at = leaf.first; at != leaf.first + leaf.edges; ++at) {
      const auto from = _shape.At(at);
      const auto to = _shape.At(at + 1);
      if (Box::Of(from, to).Covers(point) && Side(from, to, point) == 0) {
        return true;
      }
    }
    return false;
  };
  return is_on(is_on, tree.Root());
}

Location RelateShape::LocateBetweenAreas(const Point& point) const {
  std::vector<NodeSection> sections;
  const auto runs = _shape.Runs();
  for (uint32_t ring = 0; ring != runs.size(); ++ring) {
    const auto& run = runs[ring];
    if (!run.IsRing() || !run.box.Covers(point)) {
      continue;
    }
    const auto last = run.first + run.size - 1;
    const bool reversed =
      _shape.IsCounterClockwise(ring) == (run.role == Role::Shell);
    for (auto at = run.first; at != last; ++at) {
      const auto from = _shape.At(at);
      const auto to = _shape.At(at + 1);
      if (to == point || !Box::Of(from, to).Covers(point) ||
          Side(from, to, point) != 0) {
        continue;
      }
      const auto before =
        from != point ? from : _shape.At(at == run.first ? last - 1 : at - 1);
      sections.push_back({
        .node = point,
        .ends = reversed ? std::array<std::optional<Point>, 2>{to, before}
                         : std::array<std::optional<Point>, 2>{before, to},
        .element = 0,
        .run = 0,
        .polygonal = std::nullopt,
        .dimension = 2,
        .first = true,
        .shell = true,
        .at_vertex = from == point,
      });
    }
  }
  absl::c_sort(sections, [](const NodeSection& left, const NodeSection& right) {
    return left.ends < right.ends;
  });
  std::vector<NodeEdge> edges;
  std::vector<NodeSection> converted;
  NodeBuilder node{point, edges};
  node.Add(sections, converted);
  return node.HasExteriorEdge(true) ? Boundary : Interior;
}

Location RelateShape::LocateInAreas(const Point& point,
                                    std::optional<uint32_t> polygonal) const {
  auto [inside, boundaries] = _shape.LocateInAreas(point, polygonal);
  if (inside) {
    return Interior;
  }
  boundaries += polygonal.has_value();
  if (boundaries <= 1) {
    return boundaries == 0 ? Exterior : Boundary;
  }
  return LocateBetweenAreas(point);
}

RelateShape::Place RelateShape::LocateIn(
  const Point& point, bool is_node, std::optional<uint32_t> polygonal) const {
  if (_dimension < 0) {
    return {};
  }
  if (is_node && IsPolygonal()) {
    return {Boundary, 2};
  }
  if (_has[2]) {
    if (const auto location = LocateInAreas(point, polygonal);
        location != Exterior) {
      return {location, 2};
    }
  }
  if (_has[1]) {
    if (IsLineEnd(point)) {
      return {Boundary, 1};
    }
    if (is_node || IsOnLine(point)) {
      return {Interior, 1};
    }
  }
  if (_has[0] && IsPoint(point)) {
    return {Interior, 0};
  }
  return {};
}

RelateShape::Place RelateShape::Locate(const Point& point) const {
  return LocateIn(point, /*is_node=*/false, std::nullopt);
}

RelateShape::Place RelateShape::LocateNode(
  const Point& point, std::optional<uint32_t> polygonal) const {
  return LocateIn(point, /*is_node=*/true, polygonal);
}

RelateShape::Place RelateShape::LocateLineEnd(const Point& point) const {
  if (_has[2]) {
    if (const auto location = LocateInAreas(point, std::nullopt);
        location != Exterior) {
      return {location, 2};
    }
  }
  return {IsLineEnd(point) ? Boundary : Interior, 1};
}

bool Relate::Holds(Relation relation, const RelateShape& left,
                   const RelateShape& right) {
  Verdict verdict{relation};
  Evaluation{verdict, left, right, _scratch}.Decide();
  return verdict.Value();
}

bool Relate::Matches(const IntersectionMatrix& pattern, const RelateShape& left,
                     const RelateShape& right) {
  Verdict verdict{pattern};
  Evaluation{verdict, left, right, _scratch}.Decide();
  return verdict.Value();
}

IntersectionMatrix Relate::MatrixOf(const RelateShape& left,
                                    const RelateShape& right) {
  Verdict verdict;
  Evaluation{verdict, left, right, _scratch}.Decide();
  return verdict.Matrix();
}

}  // namespace irs::geo
