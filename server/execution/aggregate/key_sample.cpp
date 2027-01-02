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

#include "server/execution/aggregate/key_sample.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <span>

#include "iresearch/utils/hash/probe.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "server/execution/aggregate/hashtable.hpp"

namespace irs {
namespace {

struct RowsTogether {
  void Add(double rows) {
    in_three += in_two * rows;
    in_two += in_one * rows;
    in_one += rows;
  }

  double in_one = 0;
  double in_two = 0;
  double in_three = 0;
};

double LeastGroups(double known, const TimesDrawn& met,
                   const RowsTogether& looked_at) {
  const double most_twice = std::pow(std::sqrt(met.twice) + 1, 2);
  const double once = met.once / looked_at.in_one;
  return known + once * once * looked_at.in_two / most_twice;
}

double RarerThanTwice(const TimesDrawn& met, const RowsTogether& looked_at) {
  const double least_thrice =
    std::pow(std::max(std::sqrt(met.thrice) - 1, 0.0), 2);
  const double twice = met.twice / looked_at.in_two;
  const double met_again =
    looked_at.in_one * looked_at.in_three * twice * twice;
  return least_thrice * met.once > met_again
           ? met.once - met_again / least_thrice
           : 0;
}

}  // namespace

void KeySampler::Add(size_t look, duckdb::DataChunk& rows, size_t read_rows) {
  auto& seen = _looks[look];
  seen.read_rows += read_rows;
  seen.passed_rows += rows.size();
  if (rows.size() == 0) {
    return;
  }
  KeyReader reader{_context, _keys};
  auto& keys = reader.Read(rows);
  KeyRuns runs;
  const size_t known = seen.key_runs.size();
  seen.key_runs.resize(known + runs.Find(keys, rows.size()));
  const size_t found = known + runs.Write(seen.key_runs.data() + known);
  seen.key_runs.resize(std::min(found, _runs_per_look));
  for (size_t i = known; i < seen.key_runs.size(); ++i) {
    seen.rows += HashRun::LengthOf(seen.key_runs[i]);
  }
}

KeySample KeySampler::Summarize(size_t limit) const {
  static constexpr size_t kFrequentKeys = 256;
  static constexpr size_t kSlotsOfTable = size_t{1} << 16;
  size_t looks = 0;
  size_t runs = 0;
  size_t read_rows = 0;
  size_t passed_rows = 0;
  size_t places = 0;
  double least_passing = 1;
  double most_passing = 0;
  RowsTogether looked_at;
  for (const auto& look : _looks) {
    if (look.read_rows == 0) {
      continue;
    }
    ++places;
    looks += look.rows != 0;
    runs += look.key_runs.size();
    read_rows += look.read_rows;
    passed_rows += look.passed_rows;
    const double passing = static_cast<double>(look.passed_rows) /
                           static_cast<double>(look.read_rows);
    least_passing = std::min(least_passing, passing);
    most_passing = std::max(most_passing, passing);
    looked_at.Add(static_cast<double>(look.rows));
  }
  if (looks == 0) {
    return {};
  }
  std::vector<Key> slots(std::bit_ceil(2 * runs));
  std::vector<int64_t> keys_in(std::max<size_t>(looks, 3) + 1);
  std::vector<const Key*> frequent;
  const size_t runs_of_frequent = runs / kFrequentKeys + 2;
  for (size_t look = 0; look < _looks.size(); ++look) {
    for (const uint64_t run : _looks[look].key_runs) {
      const uint64_t own = HashRun::KeyOf(run);
      Key& key =
        slots[ProbeSlots(slots.size(), HashRun::PartOf(own), [&](size_t at) {
          return slots[at].key == own || slots[at].key == 0;
        })];
      key.key = own;
      key.rows += HashRun::LengthOf(run);
      if (++key.runs == runs_of_frequent) {
        frequent.push_back(&key);
      }
      if (key.last_look != look + 1) {
        key.last_look = look + 1;
        --keys_in[key.looks];
        ++keys_in[++key.looks];
      }
    }
  }
  std::erase_if(
    frequent, [&](const Key* key) { return 2 * size_t{key->looks} <= looks; });
  if (frequent.size() > limit) {
    absl::c_nth_element(
      frequent, frequent.begin() + limit,
      [](const Key* l, const Key* r) { return l->rows > r->rows; });
    frequent.resize(limit);
  }
  const TimesDrawn met{.once = static_cast<double>(keys_in[1]),
                       .twice = static_cast<double>(keys_in[2]),
                       .thrice = static_cast<double>(keys_in[3])};
  const auto different = static_cast<double>(-keys_in[0]);
  const auto fit_into_table = static_cast<double>(
    duckdb::GroupedAggregateHashTable::ResizeThreshold(kSlotsOfTable));
  const bool has_many_groups =
    LeastGroups(different, met, looked_at) >= fit_into_table;
  const double rarer =
    places == _looks.size() ? RarerThanTwice(met, looked_at) : 0;
  KeySample sample{
    .rows = looked_at.in_one,
    .runs = static_cast<double>(runs),
    .rare_keys = has_many_groups ? met.once : rarer,
    .most_rare_keys = met.once,
    .passing =
      static_cast<double>(passed_rows) / static_cast<double>(read_rows),
    .least_passing = least_passing,
    .most_passing = std::min(1.0, most_passing *
                                    static_cast<double>(_looks.size()) /
                                    static_cast<double>(places)),
  };
  for (const Key* const key : frequent) {
    sample.rows_of_winners += key->rows;
  }
  return sample;
}

}  // namespace irs
