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
#include "iresearch/vector/dictionary.hpp"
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

KeySampler::Key& KeySampler::KeyTable::Of(uint64_t key) {
  Key& slot =
    _slots[ProbeSlots(_slots.size(), HashRun::PartOf(key), [&](size_t at) {
      return _slots[at].key == key || _slots[at].key == 0;
    })];
  slot.key = key;
  return slot;
}

void KeySampler::Look(size_t place, duckdb::DataChunk& rows, size_t read_rows) {
  auto& seen = _places[place];
  seen.read_rows = read_rows;
  if (rows.size() == 0) {
    return;
  }
  KeyReader reader{_context, _keys};
  KeyRuns key_runs;
  auto& keys = reader.Read(rows);
  seen.passed_rows = keys.size();
  if (keys.size() > _rows_per_place) {
    keys.Slice(keys, 0, _rows_per_place);
  }
  seen.rows = keys.size();
  for (auto& column : keys.data) {
    if (duckdb::DictionaryVector::View(column).size > seen.rows) {
      column.Flatten();
    }
  }
  std::vector<uint64_t> runs(key_runs.Find(keys));
  runs.resize(key_runs.Write(runs.data()));
  KeyTable table{runs.size()};
  for (const uint64_t run : runs) {
    Key& key = table.Of(HashRun::KeyOf(run));
    key.rows += HashRun::LengthOf(run);
    ++key.runs;
  }
  absl::c_copy_if(table.Slots(), std::back_inserter(seen.keys),
                  [](const Key& key) { return key.key != 0; });
}

KeySample KeySampler::Summarize(size_t rows_of_table, size_t limit) const {
  static constexpr size_t kFrequentKeys = 256;
  static constexpr size_t kSlotsOfTable = size_t{1} << 16;
  size_t places = 0;
  size_t known = 0;
  size_t runs = 0;
  size_t passed_rows = 0;
  size_t read_rows = 0;
  RowsTogether looked_at;
  for (const auto& place : _places) {
    places += place.rows != 0;
    known += place.keys.size();
    for (const Key& key : place.keys) {
      runs += key.runs;
    }
    passed_rows += place.passed_rows;
    read_rows += place.read_rows;
    looked_at.Add(static_cast<double>(place.rows));
  }
  if (places == 0) {
    return {};
  }
  KeyTable table{known};
  std::vector<int64_t> keys_in(std::max<size_t>(places, 3) + 1);
  std::vector<const Key*> frequent;
  const size_t runs_of_frequent = runs / kFrequentKeys + 2;
  for (const auto& place : _places) {
    for (const Key& own : place.keys) {
      Key& key = table.Of(own.key);
      const bool is_known = key.runs >= runs_of_frequent;
      key.rows += own.rows;
      key.runs += own.runs;
      if (!is_known && key.runs >= runs_of_frequent) {
        frequent.push_back(&key);
      }
      --keys_in[key.places];
      ++keys_in[++key.places];
    }
  }
  std::erase_if(frequent, [&](const Key* key) {
    return 2 * size_t{key->places} <= places;
  });
  if (frequent.size() > limit) {
    absl::c_nth_element(
      frequent, frequent.begin() + limit,
      [](const Key* l, const Key* r) { return l->rows > r->rows; });
    frequent.resize(limit);
  }
  const auto keys_met_in = [&](size_t count) {
    return static_cast<double>(std::max<int64_t>(keys_in[count], 1));
  };
  const TimesDrawn met{.once = static_cast<double>(keys_in[1]),
                       .twice = keys_met_in(2),
                       .thrice = keys_met_in(3)};
  const auto different = static_cast<double>(-keys_in[0]);
  const auto fit_into_table = static_cast<double>(
    duckdb::GroupedAggregateHashTable::ResizeThreshold(kSlotsOfTable));
  KeySample sample{
    .rows = looked_at.in_one,
    .runs = static_cast<double>(runs),
    .rare_keys = LeastGroups(different, met, looked_at) >= fit_into_table
                   ? met.once
                   : RarerThanTwice(met, looked_at),
    .rows_of_table = static_cast<double>(passed_rows) /
                     static_cast<double>(read_rows) *
                     static_cast<double>(rows_of_table),
  };
  for (const Key* const key : frequent) {
    sample.rows_of_winners += key->rows;
  }
  return sample;
}

}  // namespace irs
