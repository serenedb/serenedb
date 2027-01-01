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
#include <functional>
#include <span>

#include "iresearch/utils/hash/probe.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "server/execution/aggregate/hashtable.hpp"

namespace irs {
namespace {

struct SampledKey {
  uint64_t key;
  uint32_t rows;
  uint16_t runs;
  uint8_t places;
  uint8_t last_place;
};

double RarerThanTwice(const TimesDrawn& met, double places) {
  const double least_thrice = std::sqrt(met.thrice) - 1;
  if (least_thrice <= 0) {
    return 0;
  }
  const double twice_for_thrice = met.twice / least_thrice;
  return std::max(met.once - 2 * (places - 2) / (3 * (places - 1)) *
                               twice_for_thrice * twice_for_thrice,
                  0.0);
}

}  // namespace

bool KeyLook::Add(duckdb::DataChunk& rows) {
  auto& read = _keys.Read(rows);
  _passed_rows += read.size();
  if (const size_t left = _most_rows - _rows; read.size() > left) {
    read.Slice(read, 0, left);
  }
  _rows += read.size();
  const size_t known = _found.size();
  _found.resize(known + _runs.Find(read));
  _found.resize(known + _runs.Write(_found.data() + known));
  return _rows == _most_rows;
}

bool KeySampler::Look(size_t place, duckdb::DataChunk& rows) {
  auto& look = _places[place].look;
  if (!look) {
    look = std::make_unique<KeyLook>(_context, _keys, _rows_per_look);
  }
  return look->Add(rows);
}

bool KeySampler::Leave(size_t place, size_t read_rows) {
  _places[place].read_rows = read_rows;
  return _open_places.fetch_sub(1, std::memory_order_acq_rel) == 1;
}

KeySample KeySampler::Summarize(size_t rows_of_table, size_t limit) const {
  static constexpr size_t kFrequentKeys = 256;
  static constexpr size_t kSlotsOfTable = size_t{1} << 16;
  KeySample sample;
  std::vector<const KeyLook*> looks;
  size_t runs = 0;
  double passed_shares = 0;
  for (const auto& [look, read_rows] : _places) {
    if (look) {
      looks.push_back(look.get());
      runs += look->Runs().size();
      sample.rows += static_cast<double>(look->Rows());
      passed_shares += static_cast<double>(look->PassedRows()) /
                       static_cast<double>(read_rows);
    }
  }
  if (looks.size() < std::min(_count, kEnoughPlaces)) {
    return sample;
  }
  sample.runs = static_cast<double>(runs);
  std::vector<SampledKey> keys(std::bit_ceil(2 * runs));
  std::array<int64_t, kMostPlaces + 1> keys_in{};
  std::vector<const SampledKey*> frequent;
  const size_t runs_of_frequent = runs / kFrequentKeys + 2;
  uint8_t place = 0;
  for (const auto* const look : looks) {
    ++place;
    for (const uint64_t run : look->Runs()) {
      const uint64_t key_of_run = HashRun::KeyOf(run);
      auto& key =
        keys[ProbeSlots(keys.size(), HashRun::PartOf(run), [&](size_t at) {
          return keys[at].key == key_of_run || keys[at].key == 0;
        })];
      key.key = key_of_run;
      key.rows += HashRun::LengthOf(run);
      if (++key.runs == runs_of_frequent) {
        frequent.push_back(&key);
      }
      if (key.last_place != place) {
        key.last_place = place;
        --keys_in[key.places];
        ++keys_in[++key.places];
      }
    }
  }
  std::erase_if(frequent, [&](const SampledKey* key) {
    return 2 * size_t{key->places} <= looks.size();
  });
  if (frequent.size() > limit) {
    std::ranges::nth_element(frequent, frequent.begin() + limit, std::greater{},
                             &SampledKey::rows);
    frequent.resize(limit);
  }
  const auto keys_met_in = [&](size_t count) {
    return static_cast<double>(std::max<int64_t>(keys_in[count], 1));
  };
  const TimesDrawn met{.once = static_cast<double>(keys_in[1]),
                       .twice = keys_met_in(2),
                       .thrice = keys_met_in(3)};
  const auto met_in = static_cast<double>(looks.size());
  const auto known = static_cast<double>(
    absl::c_accumulate(std::span{keys_in}.subspan(1), int64_t{0}));
  const double groups =
    known + (met_in - 1) / met_in * met.once * met.once / (2 * met.twice);
  if (groups >= static_cast<double>(
                  duckdb::GroupedAggregateHashTable::ResizeThreshold(
                    kSlotsOfTable))) {
    sample.rare_keys = met.once;
  } else if (looks.size() > 2) {
    sample.rare_keys = RarerThanTwice(met, met_in);
  }
  for (const auto* const key : frequent) {
    sample.rows_of_winners += key->rows;
  }
  sample.rows_of_table = passed_shares / static_cast<double>(_count) *
                         static_cast<double>(rows_of_table);
  return sample;
}

}  // namespace irs
