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

#include "connector/cartesian_covering.hpp"

#include <absl/algorithm/container.h>

#include <bit>
#include <iresearch/spatial/modules/boost/boost_ops.hpp>
#include <iresearch/spatial/modules/boost/boost_serde.hpp>

namespace sdb::connector {
namespace {

namespace bg = duckdb::bg;
using curve::Cell;
using curve::Code;
using curve::Relation;

inline constexpr uint32_t kTermHeader = 2;
inline constexpr char kAncestorTerm = 'A';
inline constexpr char kLeafTerm = 'L';

inline double DecodeDouble(uint64_t value) noexcept {
  return std::bit_cast<double>(value & curve::kSignBit ? value ^ curve::kSignBit
                                                       : ~value);
}

template<typename Classifier, typename Priority>
std::vector<Cell> Cover(const CartesianOptions& options, Classifier&& classify,
                        Priority&& priority) {
  SDB_ASSERT(options.max_cells && options.max_level <= curve::kMaxLevel);
  struct Pending {
    Cell cell;
    Relation relation;
    uint32_t context;
    long double priority;
    uint64_t order;
  };
  const auto compare = [](const Pending& a, const Pending& b) {
    return a.priority != b.priority ? a.priority < b.priority
                                    : a.order > b.order;
  };
  std::priority_queue<Pending, std::vector<Pending>, decltype(compare)> pending{
    compare};
  uint64_t order = 0;
  std::vector<Cell> result;
  const Cell root;
  uint32_t root_context = 0;
  const auto root_relation = classify(root, root_context);
  if (root_relation == Relation::Outside) {
    return result;
  }
  pending.emplace(root, root_relation, root_context, priority(root), order++);
  std::vector<Pending> children;
  children.reserve(4);
  while (!pending.empty()) {
    const auto top = pending.top();
    pending.pop();
    const auto& cell = top.cell;
    if (cell.level == options.max_level || top.relation == Relation::Inside) {
      result.emplace_back(cell);
      continue;
    }
    const auto room = options.max_cells - pending.size() - result.size();
    children.clear();
    const auto bit = uint64_t{1} << (63 - cell.level);
    for (uint32_t child = 0; child < 4 && children.size() <= room; ++child) {
      Cell next{cell.min, cell.level + 1};
      for (uint32_t axis = 0; axis < 2; ++axis) {
        if (child & (uint32_t{1} << axis)) {
          next.min[axis] |= bit;
        }
      }
      auto context = top.context;
      const auto next_relation = classify(next, context);
      if (next_relation != Relation::Outside) {
        children.emplace_back(next, next_relation, context, 0, 0);
      }
    }
    if (children.size() > room) {
      result.emplace_back(cell);
      continue;
    }
    for (auto& child : children) {
      child.priority = priority(child.cell);
      child.order = order++;
      pending.emplace(child);
    }
  }
  return result;
}

inline uint32_t CommonPrefixBits(const Code& a, const Code& b) noexcept {
  for (size_t i = 0; i < a.size(); ++i) {
    if (a[i] != b[i]) {
      return static_cast<uint32_t>(
        i * 8 + std::countl_zero(static_cast<uint8_t>(a[i] ^ b[i])));
    }
  }
  return static_cast<uint32_t>(a.size() * 8);
}

using Rectangle = bg::model::box<duckdb::BoostPoint>;
using Segment = bg::model::segment<duckdb::BoostPoint>;

inline constexpr size_t kClipBudgetBase = size_t{1} << 16;
inline constexpr size_t kClipBudgetPerEdge = 16;

class ShapeClassifier {
 public:
  ShapeClassifier(const duckdb::BoostGeometry& geometry,
                  const Rectangle& bounds)
    : _areal{!geometry.IsCollection()} {
    for (const auto& part : geometry.Parts()) {
      boost::variant2::visit([&](const auto& shape) { Add(shape); }, part);
    }
    _clips.emplace_back(0, 0);
    _clip_budget = kClipBudgetBase + kClipBudgetPerEdge * _edges.size();
    const auto& lo = bounds.min_corner();
    const auto& hi = bounds.max_corner();
    const auto magnitude = std::max({1., std::abs(lo.x()), std::abs(lo.y()),
                                     std::abs(hi.x()), std::abs(hi.y())});
    constexpr double kEpsilon = std::numeric_limits<double>::epsilon();
    _slack =
      4 * kEpsilon * std::max(magnitude, 1 / std::max(_shortest, kEpsilon));
    _box.min = {curve::EncodeDouble(lo.x() - _slack),
                curve::EncodeDouble(lo.y() - _slack)};
    _box.max = {curve::EncodeDouble(hi.x() + _slack),
                curve::EncodeDouble(hi.y() + _slack)};
  }

  const curve::Box& Bounds() const noexcept { return _box; }

  curve::Relation operator()(const curve::Cell& cell, uint32_t& context) {
    const auto relation = curve::Classify(cell, _box, 2);
    if (relation == curve::Relation::Outside) {
      return curve::Relation::Outside;
    }
    if (cell.min[0] <= _box.min[0] && cell.Max(0) >= _box.max[0] &&
        cell.min[1] <= _box.min[1] && cell.Max(1) >= _box.max[1]) {
      return curve::Relation::Boundary;
    }
    const auto lower = [&](uint32_t axis) {
      return DecodeDouble(std::max(cell.min[axis], _box.min[axis])) - _slack;
    };
    const auto upper = [&](uint32_t axis) {
      return DecodeDouble(std::min(cell.Max(axis), _box.max[axis])) + _slack;
    };
    const Rectangle rectangle{{lower(0), lower(1)}, {upper(0), upper(1)}};
    const auto begin = _clipped.size();
    if (context == 0) {
      for (uint32_t edge = 0; edge < _edges.size(); ++edge) {
        if (Touches(_edges[edge], rectangle)) {
          _clipped.emplace_back(edge);
        }
      }
    } else {
      const auto clip = _clips[context];
      for (auto i = clip.begin; i < clip.end; ++i) {
        if (Touches(_edges[_clipped[i]], rectangle)) {
          _clipped.emplace_back(_clipped[i]);
        }
      }
    }
    const auto end = _clipped.size();
    if (begin == end) {
      if (!absl::c_any_of(_polygons, [&](const auto* polygon) {
            return Locate(rectangle.min_corner(), *polygon) >= 0;
          })) {
        return curve::Relation::Outside;
      }
      if (relation == curve::Relation::Inside && _areal) {
        duckdb::BoostPoint center;
        bg::centroid(rectangle, center);
        if (absl::c_any_of(_polygons, [&](const auto* polygon) {
              return Locate(center, *polygon) == 1;
            })) {
          return curve::Relation::Inside;
        }
      }
    }
    if (end > _clip_budget) {
      _clipped.resize(begin);
      context = 0;
      return curve::Relation::Boundary;
    }
    context = static_cast<uint32_t>(_clips.size());
    _clips.emplace_back(begin, end);
    return curve::Relation::Boundary;
  }

 private:
  struct Edge {
    Segment segment;
    bool point;
  };

  struct Clip {
    size_t begin;
    size_t end;
  };

  bool Touches(const Edge& edge, const Rectangle& rectangle) const {
    const auto& a = edge.segment.first;
    const auto& b = edge.segment.second;
    if (std::max(a.x(), b.x()) < rectangle.min_corner().x() - _slack ||
        std::min(a.x(), b.x()) > rectangle.max_corner().x() + _slack ||
        std::max(a.y(), b.y()) < rectangle.min_corner().y() - _slack ||
        std::min(a.y(), b.y()) > rectangle.max_corner().y() + _slack) {
      return false;
    }
    return edge.point ? bg::covered_by(a, rectangle)
                      : bg::intersects(edge.segment, rectangle);
  }

  template<typename Ring>
  int32_t Locate(const duckdb::BoostPoint& point, const Ring& ring) const {
    using Winding = bg::strategy::within::cartesian_winding<>;
    if (ring.size() < 4) {
      return -1;
    }
    Winding::state_type state;
    for (size_t i = 1; i < ring.size(); ++i) {
      const auto& a = ring[i - 1];
      const auto& b = ring[i];
      if (std::max(a.x(), b.x()) < point.x() - _slack ||
          std::min(a.x(), b.x()) > point.x() + _slack) {
        continue;
      }
      if (!Winding::apply(point, a, b, state)) {
        break;
      }
    }
    return Winding::result(state);
  }

  int32_t Locate(const duckdb::BoostPoint& point,
                 const duckdb::BoostPolygon& polygon) const {
    const auto code = Locate(point, polygon.outer());
    if (code == 1) {
      for (const auto& ring : polygon.inners()) {
        if (const auto inner = Locate(point, ring); inner != -1) {
          return -inner;
        }
      }
    }
    return code;
  }

  void Add(const duckdb::BoostPoint& point) {
    _edges.emplace_back(Segment{point, point}, true);
  }

  template<typename Path>
  void AddPath(const Path& path) {
    if (path.size() == 1) {
      Add(path.front());
    }
    for (size_t i = 1; i < path.size(); ++i) {
      const auto& a = path[i - 1];
      const auto& b = path[i];
      const auto length =
        std::max(std::abs(a.x() - b.x()), std::abs(a.y() - b.y()));
      if (length > 0) {
        _shortest = std::min(_shortest, length);
      }
      _edges.emplace_back(Segment{a, b}, false);
    }
  }

  void Add(const duckdb::BoostLinestring& line) { AddPath(line); }

  void Add(const duckdb::BoostPolygon& polygon) {
    AddPath(polygon.outer());
    for (const auto& ring : polygon.inners()) {
      AddPath(ring);
    }
    _polygons.emplace_back(&polygon);
  }

  template<typename Multi>
  void Add(const Multi& shapes) {
    for (const auto& shape : shapes) {
      Add(shape);
    }
  }

  curve::Box _box;
  double _shortest = 1;
  const bool _areal;
  double _slack;
  size_t _clip_budget;
  std::vector<Edge> _edges;
  std::vector<const duckdb::BoostPolygon*> _polygons;
  std::vector<uint32_t> _clipped;
  std::vector<Clip> _clips;
};

}  // namespace

std::vector<curve::Cell> CoverCartesianGeometry(
  const duckdb::BoostGeometry& geometry, const CartesianOptions& options,
  bool query) {
  if (geometry.IsEmpty()) {
    return {};
  }
  Rectangle bounds;
  bg::assign_inverse(bounds);
  bool finite = true;
  for (const auto& part : geometry.Parts()) {
    boost::variant2::visit(
      [&](const auto& shape) {
        if (bg::is_empty(shape)) {
          return;
        }
        bg::for_each_point(shape, [&](const auto& point) {
          finite &= std::isfinite(point.x()) && std::isfinite(point.y());
        });
        Rectangle box;
        bg::envelope(shape, box);
        bg::expand(bounds, box);
      },
      part);
  }
  const auto x0 = bounds.min_corner().x();
  const auto y0 = bounds.min_corner().y();
  const auto x1 = bounds.max_corner().x();
  const auto y1 = bounds.max_corner().y();
  if (!finite ||
      std::max({std::abs(x0), std::abs(y0), std::abs(x1), std::abs(y1)}) >
        1e100 ||
      !duckdb::IsValid(geometry)) {
    return {curve::Cell{}};
  }
  if (!query && !geometry.IsCollection() &&
      boost::variant2::holds_alternative<duckdb::BoostPoint>(
        geometry.Single())) {
    const auto mask = ~curve::LowBits(options.max_level);
    return {curve::Cell{
      .min = {curve::EncodeDouble(x0) & mask, curve::EncodeDouble(y0) & mask},
      .level = options.max_level}};
  }
  ShapeClassifier classify{geometry, bounds};
  const auto& box = classify.Bounds();
  return Cover(options, classify, [&](const curve::Cell& cell) {
    long double size = 1;
    for (uint32_t axis = 0; axis < 2; ++axis) {
      const long double lo =
        DecodeDouble(std::max(cell.min[axis], box.min[axis]));
      const long double hi =
        DecodeDouble(std::min(cell.Max(axis), box.max[axis]));
      if (box.min[axis] != box.max[axis]) {
        size *= hi - lo;
      }
    }
    return size;
  });
}

std::vector<std::string> CartesianTerms(std::string_view wkb,
                                        CartesianOptions options, bool query) {
  if (!query) {
    options.max_cells = options.shape_cells;
  }
  const auto cells = CoverCartesianGeometry(
    duckdb::BoostSerde::Deserialize(wkb.data(), wkb.size()), options, query);
  return CartesianTerms(cells, options.hilbert, query);
}

std::vector<std::string> CartesianTerms(std::span<const Cell> cells,
                                        bool hilbert, bool query) {
  std::vector<std::string> terms;
  struct Entry {
    Code code;
    uint32_t level;
  };
  std::vector<Entry> entries;
  entries.reserve(cells.size());
  for (const auto& cell : cells) {
    entries.emplace_back(curve::Encode(cell.min, 2, hilbert), cell.level);
  }
  absl::c_sort(entries, [](const Entry& lhs, const Entry& rhs) {
    return lhs.code < rhs.code;
  });
  terms.reserve(entries.size() * 2);
  const auto write = [&](const Entry& entry, uint32_t level, char kind) {
    const auto size = curve::CodeSize(2, level);
    auto& term = terms.emplace_back(kTermHeader + size, 0);
    term[0] = kind;
    term[1] = static_cast<char>(level);
    std::memcpy(term.data() + kTermHeader, entry.code.data(), size);
    if (const auto bits = 2 * level % 8; bits != 0) {
      term.back() &= static_cast<char>(0xff << (8 - bits));
    }
  };
  for (size_t i = 0; i < entries.size(); ++i) {
    const auto& entry = entries[i];
    uint32_t first = 0;
    if (i != 0) {
      const auto& prev = entries[i - 1];
      const auto shared = CommonPrefixBits(prev.code, entry.code) / 2;
      first = query ? std::min(prev.level, shared) + 1
                    : std::min(prev.level, shared + 1);
    }
    for (uint32_t level = first; level < entry.level; ++level) {
      write(entry, level, query ? kLeafTerm : kAncestorTerm);
    }
    if (query && first <= entry.level) {
      write(entry, entry.level, kLeafTerm);
    }
    write(entry, entry.level, query ? kAncestorTerm : kLeafTerm);
  }
  return terms;
}

}  // namespace sdb::connector
