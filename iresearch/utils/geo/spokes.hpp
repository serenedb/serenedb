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

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

struct Spoke {
  Point origin;
  Point toward;
  uint32_t half;
};

inline void SortByAngle(std::span<Spoke> around) {
  const auto origin = around.front().origin;
  ordering::UnstableSort(around, [&](const Spoke& left, const Spoke& right) {
    const auto order = CompareAngles(origin, left.toward, right.toward);
    return order != 0 ? order < 0 : left.half < right.half;
  });
}

class Spokes {
 public:
  void Clear(size_t count) {
    _spokes.clear();
    _spokes.reserve(count);
  }

  void Add(const Spoke& spoke) { _spokes.push_back(spoke); }

  void SortByPlace() {
    ordering::UnstableSort(std::span{_spokes},
                           [](const Spoke& left, const Spoke& right) {
                             return left.origin < right.origin;
                           });
  }

  template<typename Keep>
  void KeepIf(Keep&& keep) {
    std::erase_if(_spokes, [&](Spoke& spoke) { return !keep(spoke); });
  }

  size_t Size() const noexcept { return _spokes.size(); }

  template<typename OnNode>
  bool ForEachNode(OnNode&& on_node) {
    for (size_t at = 0; at != _spokes.size();) {
      auto end = at + 1;
      while (end != _spokes.size() &&
             _spokes[end].origin == _spokes[at].origin) {
        ++end;
      }
      if (!on_node(std::span{_spokes}.subspan(at, end - at))) {
        return false;
      }
      at = end;
    }
    return true;
  }

 private:
  std::vector<Spoke> _spokes;
};

}  // namespace irs::geo
