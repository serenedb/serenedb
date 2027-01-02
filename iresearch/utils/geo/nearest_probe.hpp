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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/hilbert.hpp"
#include "iresearch/utils/geo/join_entries.hpp"
#include "iresearch/utils/geo/nearest_walk.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/shape_join.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo::join {

class PlaneRuler {
 public:
  static double Gap(const Point& left, const Point& right) noexcept {
    return SquaredGap(left, right);
  }

  double Gap(const PlaneShape& left, const PlaneShape& right, double limit) {
    const auto distance =
      _distance.Between(left, right, 0, std::sqrt(limit)).distance;
    return distance * distance;
  }

 private:
  PlaneDistance _distance;
};

class GlobeRuler {
 public:
  static double Gap(const S2Point& left, const S2Point& right) noexcept {
    return (left - right).Norm2();
  }

  double Gap(const GlobeShape& left, const GlobeShape& right, double limit) {
    return _distance.GapBetween(left, right, limit);
  }

 private:
  GlobeDistance _distance;
};

template<typename Space, typename Shape>
class NearestProbe final : public ShapeJoin::Probe,
                           private ShapeReader<Space, Shape> {
 public:
  explicit NearestProbe(const Entries<Space, Shape>& entries)
    : ShapeReader<Space, Shape>{entries},
      _wanted{entries.rule.nearest},
      _farthest{entries.space.GapOf(entries.rule.distance)} {}

  const ShapeJoin::Probed& Begin(const duckdb::Vector& shapes,
                                 duckdb::idx_t count, const double*) final {
    auto& probed = _probed.emplace(shapes, count, nullptr);
    probed.batch = ++_batches;
    _boxes.Read(_entries.space, probed, count, /*reach=*/0, KeptRows::All());
    _places = _boxes.Places();
    _confirmed.assign(count, 0);
    _given = 0;
    _pairs.clear();
    _round.clear();
    for (const auto row : _boxes.Rows()) {
      const auto& box = _boxes.Boxes()[row];
      _round.push_back(
        {.row = row,
         .code = HilbertCode(HilbertCell(box.low[0]), HilbertCell(box.low[1])),
         .entries = _wanted});
    }
    ordering::UnstableSort(std::span{_round},
                           [](const Asked& left, const Asked& right) {
                             return left.code < right.code;
                           });
    _at = 0;
    _last = {};
    return probed;
  }

  size_t Next(std::span<ShapePair> pairs, const bool*) final {
    if (_given == _pairs.size()) {
      _given = 0;
      _pairs.clear();
      FindMore(pairs.size());
    }
    const auto size = std::min(pairs.size(), _pairs.size() - _given);
    std::copy_n(_pairs.begin() + _given, size, pairs.begin());
    _given += size;
    return size;
  }

  void Confirm(std::span<const ShapePair> pairs) final {
    for (const auto& pair : pairs) {
      ++_confirmed[pair.row];
    }
  }

 private:
  using Place = typename Space::Place;
  using Ruler =
    std::conditional_t<std::is_same_v<Space, OnPlane>, PlaneRuler, GlobeRuler>;
  using ShapeReader<Space, Shape>::_entries;

  struct Asked {
    uint32_t row;
    uint32_t code;
    size_t entries;
    double above = -1;
    uint32_t passed = 0;
    bool has_place = true;
  };

  struct LastFound {
    const Place* place = nullptr;
    double limit = 0;
  };

  bool HasPlace(uint32_t row) {
    if (!_entries.tree || IsNowhere(_boxes.Boxes()[row])) {
      return false;
    }
    if (_places) {
      return _probed->points.At(row).IsFinite();
    }
    if constexpr (std::is_same_v<Shape, PlaneShape>) {
      return this->ShapeOfRow(*_probed, row).IsFinite();
    } else {
      return true;
    }
  }

  static bool IsNowhere(const FloatBox<Space::kAxes>& box) noexcept {
    return box.low[0] == std::numeric_limits<float>::infinity();
  }

  void FindMore(size_t enough) {
    while (_pairs.size() < enough) {
      if (_at == _round.size()) {
        if (!_pairs.empty()) {
          return;
        }
        std::erase_if(_round, [&](const Asked& asked) {
          return _confirmed[asked.row] >= _wanted || IsExhausted(asked);
        });
        if (_round.empty()) {
          return;
        }
        for (auto& asked : _round) {
          constexpr size_t kGrowth = 4;
          asked.entries *= kGrowth;
        }
        _at = 0;
      }
      Find(_round[_at++]);
    }
  }

  uint32_t CountWithoutDistance(const Asked& asked) const noexcept {
    if (_entries.rule.distance != kInfinity) {
      return 0;
    }
    return asked.has_place
             ? static_cast<uint32_t>(_entries.without_place.size())
             : _entries.count;
  }

  bool IsExhausted(const Asked& asked) const noexcept {
    return asked.above == kInfinity &&
           asked.passed == CountWithoutDistance(asked);
  }

  double GapTo(const Asked& asked, uint32_t entry, double limit) {
    if (_places && _entries.are_points) {
      return Ruler::Gap(_places[asked.row], _entries.places.Data()[entry]);
    }
    return _ruler.Gap(this->ShapeOfRow(*_probed, asked.row),
                      this->ShapeOfEntry(entry), limit);
  }

  void Find(Asked& asked) {
    if (asked.above < 0) {
      asked.has_place = HasPlace(asked.row);
    }
    if (asked.has_place && asked.above != kInfinity) {
      FindByDistance(asked);
      if (asked.above != kInfinity) {
        return;
      }
    } else {
      asked.above = kInfinity;
    }
    AddWithoutDistance(asked);
  }

  void FindByDistance(Asked& asked) {
    const auto& space = _entries.space;
    const auto gap_to = [&](uint32_t entry, double limit) {
      return GapTo(asked, entry, limit);
    };
    const auto widen = [&](double gap) { return space.Widened(gap); };
    NearestAsk ask{
      .entries = asked.entries, .above = asked.above, .farthest = _farthest};
    const auto& box = _boxes.Boxes()[asked.row];
    const bool guesses = _places && asked.above < 0 && _last.place;
    if (guesses) {
      const auto moved = Ruler::Gap(_places[asked.row], *_last.place);
      const auto gap = std::sqrt(moved) + std::sqrt(_last.limit);
      ask.farthest = std::min(_farthest, space.Widened(gap * gap));
    }
    _walk.Find(*_entries.tree, box, ask, gap_to, widen);
    if (!_walk.FoundEnough(ask) && ask.farthest != _farthest) {
      ask.farthest = _farthest;
      _walk.Find(*_entries.tree, box, ask, gap_to, widen);
    }
    for (const auto& found : _walk.Found()) {
      _pairs.push_back({asked.row, found.entry});
    }
    if (!_walk.FoundEnough(ask)) {
      asked.above = kInfinity;
      return;
    }
    if (_places && asked.above < 0) {
      _last = {&_places[asked.row], _walk.Limit()};
    }
    asked.above = _walk.Limit();
  }

  void AddWithoutDistance(Asked& asked) {
    const auto count = CountWithoutDistance(asked);
    const auto last = _entries.rule.wants_all_ties
                        ? count
                        : static_cast<uint32_t>(std::min<size_t>(
                            count, asked.passed + asked.entries));
    for (; asked.passed != last; ++asked.passed) {
      const auto entry =
        asked.has_place ? _entries.without_place[asked.passed] : asked.passed;
      if (!asked.has_place || IsNowhere(_entries.tree->BoxOf(entry)) ||
          !(GapTo(asked, entry, kInfinity) < kInfinity)) {
        _pairs.push_back({asked.row, entry});
      }
    }
  }

  static constexpr auto kInfinity = std::numeric_limits<double>::infinity();

  size_t _wanted;
  double _farthest;
  uint64_t _batches = 0;
  std::optional<ShapeJoin::Probed> _probed;
  ShapeBoxes<Space> _boxes;
  const Place* _places = nullptr;
  std::vector<Asked> _round;
  size_t _at = 0;
  std::vector<uint32_t> _confirmed;
  std::vector<ShapePair> _pairs;
  size_t _given = 0;
  LastFound _last;
  NearestWalk<Space::kAxes> _walk;
  Ruler _ruler;
};

}  // namespace irs::geo::join
