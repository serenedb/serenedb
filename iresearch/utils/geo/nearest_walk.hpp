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
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/geo/box_tree.hpp"
#include "iresearch/utils/geo/float_box.hpp"

namespace irs::geo {

struct NearEntry {
  double gap;
  uint32_t entry;
};

struct NearestAsk {
  size_t entries = 1;
  double above = -1;
  double farthest = std::numeric_limits<double>::infinity();
};

template<size_t Axes>
class NearestWalk {
 public:
  using Tree = BoxTree<Axes>;
  using Box = typename Tree::Box;

  template<typename GapTo, typename Widen>
  void Find(const Tree& tree, const Box& box, const NearestAsk& ask,
            GapTo&& gap_to, Widen&& widen) {
    _found.clear();
    _least.clear();
    _limit = ask.farthest;
    _reach = ReachOf(_limit);
    const auto add = [&](uint32_t entry) {
      const double gap = gap_to(entry, _limit);
      if (!(gap <= _limit) || gap <= ask.above) {
        return;
      }
      _found.push_back({gap, entry});
      if (_least.size() == ask.entries && gap < _least.front()) {
        absl::c_pop_heap(_least);
        _least.pop_back();
      }
      if (_least.size() != ask.entries) {
        _least.push_back(gap);
        absl::c_push_heap(_least);
      }
      if (_least.size() == ask.entries && widen(_least.front()) < _limit) {
        _limit = widen(_least.front());
        _reach = ReachOf(_limit);
      }
    };
    _open.assign(1, {0, 0, static_cast<uint32_t>(tree.Levels()) - 1});
    while (!_open.empty()) {
      const auto node = _open.back();
      _open.pop_back();
      if (node.gap > _reach) {
        continue;
      }
      const auto gaps = tree.Level(node.level)[node.at].SquaredGapsTo(box);
      std::array<Open, Tree::kFanout> children;
      size_t count = 0;
      for (uint32_t child = 0; child != Tree::kFanout; ++child) {
        if (gaps[child] <= _reach) {
          auto at = count++;
          for (; at != 0 && children[at - 1].gap < gaps[child]; --at) {
            children[at] = children[at - 1];
          }
          children[at] = {gaps[child], node.at * Tree::kFanout + child,
                          node.level - 1};
        }
      }
      if (node.level != 0) {
        _open.insert(_open.end(), children.begin(), children.begin() + count);
        continue;
      }
      for (auto at = count; at != 0 && children[at - 1].gap <= _reach; --at) {
        add(children[at - 1].at);
      }
    }
    std::erase_if(_found,
                  [&](const NearEntry& found) { return found.gap > _limit; });
  }

  std::span<const NearEntry> Found() const noexcept { return _found; }
  double Limit() const noexcept { return _limit; }
  bool FoundEnough(const NearestAsk& ask) const noexcept {
    return _least.size() == ask.entries;
  }

 private:
  struct Open {
    float gap;
    uint32_t at;
    uint32_t level;
  };

  static float ReachOf(double limit) noexcept {
    constexpr double kRounding = 1 + 1e-6;
    return std::min(RoundedUp(limit * kRounding),
                    std::numeric_limits<float>::max());
  }

  std::vector<Open> _open;
  std::vector<NearEntry> _found;
  std::vector<double> _least;
  double _limit = 0;
  float _reach = 0;
};

}  // namespace irs::geo
