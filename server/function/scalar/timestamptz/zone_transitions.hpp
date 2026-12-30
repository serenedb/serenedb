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
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/zone_lut_cache.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

struct LocalTimes {
  bool HaveGap() const { return gap != gap_end; }

  int64_t begin = 0;
  int64_t gap = 0;
  int64_t gap_end = 0;
};

struct ICUZoneTransitions {
  static std::optional<LocalTimes> NotBefore(ClientContext& context,
                                             int64_t instant) {
    const auto zone = SessionZone(context);
    int64_t offset;
    std::vector<int64_t> transitions;
    if (!zone || !zone->TryOffset(instant, offset) ||
        !Collect(zone, instant - Interval::MICROS_PER_DAY,
                 instant + Interval::MICROS_PER_DAY, transitions) ||
        transitions.size() > 1) {
      return std::nullopt;
    }
    if (transitions.empty()) {
      return LocalTimes{.begin = instant + offset};
    }
    const auto transition = transitions.front();
    int64_t before;
    int64_t after;
    if (!zone->TryOffset(transition - 1, before) ||
        !zone->TryOffset(transition, after)) {
      return std::nullopt;
    }
    const auto first_after = transition + after;
    if (instant <= transition) {
      return LocalTimes{.begin = std::min(instant + before, first_after)};
    }
    if (instant + before >= first_after) {
      return LocalTimes{.begin = instant + after};
    }
    return LocalTimes{
      .begin = instant + before,
      .gap = first_after,
      .gap_end = instant + after,
    };
  }

  static bool Collect(ClientContext& context,
                      const std::vector<std::string>& zones, int64_t from,
                      int64_t to, std::vector<int64_t>& transitions) {
    return Collect(SessionZone(context), from, to, transitions) &&
           absl::c_all_of(zones, [&](const std::string& name) {
             const auto zone = ICUHelpers::TryGetInputTimeZone(name);
             return zone && Collect(ZoneLUT::Get(*zone), from, to, transitions);
           });
  }

 private:
  static std::shared_ptr<const ZoneLUT> SessionZone(ClientContext& context) {
    Value zone;
    if (!sdb::ConnectionContext::Get(context).TryGetCurrentSetting("TimeZone",
                                                                   zone) ||
        zone.IsNull()) {
      return nullptr;
    }
    auto name = zone.ToString();
    return ZoneLUT::Get(name);
  }

  static bool Collect(const std::shared_ptr<const ZoneLUT>& lut, int64_t from,
                      int64_t to, std::vector<int64_t>& transitions) {
    if (!lut) {
      return false;
    }
    if (lut->HasFixedOffset()) {
      return true;
    }
    const int64_t first = DateTrunc::FloorDiv(from, Interval::MICROS_PER_DAY) -
                          DateTruncTable::FIRST_DAY;
    const int64_t last = DateTrunc::FloorDiv(to, Interval::MICROS_PER_DAY) -
                         DateTruncTable::FIRST_DAY;
    if (first < 0 || last >= DateTruncTable::DAY_COUNT) {
      return false;
    }
    for (int64_t day = first; day <= last; day++) {
      const auto& entry = lut->InstantEntry(day);
      if (entry.transition == ZoneLUT::MULTIPLE_TRANSITIONS) {
        return false;
      }
      if (entry.transition != ZoneLUT::NO_TRANSITION) {
        transitions.push_back(entry.transition);
      }
    }
    return true;
  }
};

}  // namespace duckdb
