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
#include <cstdlib>
#include <functional>
#include <span>

#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs {
namespace {

size_t RowsOfLook() {
  static const char* const kRows = std::getenv("LOOK_ROWS");
  static const size_t kLook = kRows ? std::atoi(kRows) : STANDARD_VECTOR_SIZE;
  return kLook;
}

struct SampledKey {
  uint64_t key;
  uint32_t rows;
  uint16_t runs;
  uint8_t places;
  uint8_t last_place;
};

struct KeyEstimate {
  double groups;
  double rare_keys;
};

KeyEstimate EstimateKeys(std::span<const int64_t> keys_in, size_t looks) {
  static constexpr double kGroupsOfTable = 43690;
  const auto places = static_cast<double>(looks);
  const auto once = static_cast<double>(keys_in[1]);
  const auto twice = static_cast<double>(std::max<int64_t>(keys_in[2], 1));
  const auto thrice = static_cast<double>(std::max<int64_t>(keys_in[3], 1));
  const auto known =
    static_cast<double>(absl::c_accumulate(keys_in.subspan(1), int64_t{0}));
  const double groups =
    known + (places - 1) / places * once * once / (2 * twice);
  if (groups >= kGroupsOfTable) {
    return {.groups = groups, .rare_keys = once};
  }
  const double as_rare_as_twice = 2 * (places - 2) / (3 * (places - 1)) *
                                  twice * twice / thrice *
                                  (1 + 2 / std::sqrt(thrice));
  return {.groups = groups,
          .rare_keys = std::max(once - as_rare_as_twice, 0.0)};
}

}  // namespace

bool KeyLook::Add(duckdb::DataChunk& rows) {
  auto& read = _keys.Read(rows);
  _passed_rows += read.size();
  if (const size_t left = RowsOfLook() - _rows; read.size() > left) {
    read.Slice(0, left);
  }
  auto& keys = _runs.Reduce(read);
  for (auto& key : keys.data) {
    if (key.GetVectorType() == duckdb::VectorType::DICTIONARY_VECTOR) {
      key.Flatten();
    }
  }
  keys.Hash(_hashes);
  const size_t count = read.size();
  _rows += count;
  if (_hashes.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    _words.push_back(HashRun::Of(
      *duckdb::ConstantVector::GetData<duckdb::hash_t>(_hashes), count));
    return _rows == RowsOfLook();
  }
  const auto* const hashes =
    duckdb::FlatVector::GetData<duckdb::hash_t>(_hashes);
  const auto* const starts = _runs.starts.data();
  const bool has_single_rows = _runs.count == count;
  const size_t known = _words.size();
  _words.resize(known + _runs.count);
  for (size_t i = 0; i < _runs.count; ++i) {
    _words[known + i] =
      HashRun::Of(hashes[i], has_single_rows ? 1 : starts[i + 1] - starts[i]);
  }
  return _rows == RowsOfLook();
}

bool KeySampler::Look(size_t place, duckdb::DataChunk& rows) {
  auto& look = _places[place].look;
  if (!look) {
    look = std::make_unique<KeyLook>(_context, _keys);
  }
  return look->Add(rows);
}

bool KeySampler::Leave(size_t place, size_t read_rows) {
  _places[place].read_rows = read_rows;
  return _open_places.fetch_sub(1, std::memory_order_acq_rel) == 1;
}

KeySample KeySampler::Summarize(size_t rows_of_table, size_t limit) const {
  static constexpr size_t kSlotsPerRun = 2;
  static constexpr size_t kFrequentKeys = 256;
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
  if (looks.size() < kLeastPlaces) {
    return sample;
  }
  std::vector<SampledKey> keys(std::bit_ceil(kSlotsPerRun * runs));
  std::array<int64_t, kMostPlaces + 1> keys_in{};
  std::vector<const SampledKey*> frequent;
  const size_t runs_of_frequent = runs / kFrequentKeys + 2;
  uint8_t place = 0;
  for (const auto* const look : looks) {
    ++place;
    for (const uint64_t run : look->Runs()) {
      const uint64_t key_of_run = HashRun::KeyOf(run);
      size_t slot = HashRun::PartOf(run) & (keys.size() - 1);
      while (keys[slot].key != key_of_run && keys[slot].key != 0) {
        slot = (slot + 1) & (keys.size() - 1);
      }
      auto& key = keys[slot];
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
  sample.runs = static_cast<double>(runs);
  const auto [groups, rare_keys] = EstimateKeys(keys_in, looks.size());
  sample.rare_keys = rare_keys;
  sample.rows_of_winners =
    sample.rows * std::min(static_cast<double>(limit) / groups, 1.0);
  double rows_of_frequent = 0;
  for (const auto* const key : frequent) {
    rows_of_frequent += key->rows;
  }
  sample.rows_of_winners = std::max(sample.rows_of_winners, rows_of_frequent);
  for (size_t i = 0; i < 3; ++i) {
    sample.raw[i] = static_cast<double>(keys_in[i + 1]);
  }
  sample.raw[3] = static_cast<double>(looks.size());
  sample.rows_of_table = passed_shares / static_cast<double>(_count) *
                         static_cast<double>(rows_of_table);
  return sample;
}

}  // namespace irs
