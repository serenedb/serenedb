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

#include <string_view>

#include "iresearch/common/types/timestamp_base.hpp"

namespace duckdb {

struct CoarsenTimestamp {
  static constexpr std::string_view kOutOfRange = "timestamp out of range";

  template<typename SRC, typename DST>
  static constexpr int64_t kFarthest = [] {
    constexpr int64_t last = timestamp_t::infinity().value - 1;
    if constexpr (SRC::PRECISION > timestamp_t::PRECISION) {
      return last;
    } else {
      constexpr int64_t unit = SRC::PRECISION / DST::PRECISION;
      return last / (timestamp_t::PRECISION / DST::PRECISION) * unit +
             unit / 2 - 1;
    }
  }();

  template<typename SRC, typename DST>
  static DST Round(SRC input) {
    static_assert(SRC::PRECISION > DST::PRECISION,
                  "CoarsenTimestamp only coarsens");
    // Round away from the epoch.
    // Scale first so we don't overflow.
    constexpr int64_t scaling = SRC::PRECISION / DST::PRECISION / 2;
    auto value = input.value / scaling;
    value += value < 0 ? -1 : 1;
    return DST(value / 2);
  }

  template<typename SRC, typename DST>
  static bool Fits(SRC input) {
    if constexpr (SRC::PRECISION > timestamp_t::PRECISION) {
      return input.IsFinite();
    } else {
      constexpr auto farthest = kFarthest<SRC, DST>;
      return input.value >= -farthest && input.value <= farthest;
    }
  }

  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result) {
    if (Fits<SRC, DST>(input)) [[likely]] {
      result = Round<SRC, DST>(input);
      return true;
    }
    result.value = input.value;
    return !input.IsFinite();
  }
};

}  // namespace duckdb
