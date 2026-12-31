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
#include <functional>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/utils/sort/select.hpp"

namespace irs {

struct LoadRange {
  uint64_t low;
  uint64_t high;
  bool drops_lower;
};

template<typename Word>
class HeaviestFirst {
 public:
  bool Start(std::span<const Word> loads, size_t bins, uint64_t least,
             uint64_t slack = 0) {
    _heavy.resize(loads.size());
    size_t count = 0;
    for (const Word load : loads) {
      _heavy[count] = load;
      count += load > least;
    }
    if (count < bins) {
      return false;
    }
    ordering::Select(_heavy.data(), count, bins - 1, std::greater{});
    _heaviest = _heavy[bins - 1] - slack;
    _round = Round::Heaviest;
    return true;
  }
  void TakeRest() { _round = Round::Rest; }
  void TakeAll() { _round = Round::All; }

  bool TakesAll() const { return _round == Round::All; }
  LoadRange Taken(uint64_t least) const {
    static constexpr uint64_t kUnbounded = std::numeric_limits<uint64_t>::max();
    return _round == Round::Heaviest
             ? LoadRange{_heaviest, kUnbounded, false}
             : LoadRange{least, TakesAll() ? kUnbounded : _heaviest, true};
  }

 private:
  enum class Round : uint8_t {
    All,
    Heaviest,
    Rest,
  };

  Round _round = Round::All;
  uint64_t _heaviest = 0;
  std::vector<Word> _heavy;
};

}  // namespace irs
