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

#include <algorithm>
#include <bit>
#include <cmath>

#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs {
namespace {

struct Met {
  uint8_t last_place = 0;
  uint8_t places = 0;

  void In(uint8_t place) {
    places += last_place != place;
    last_place = place;
  }
};

struct Key {
  uint64_t key = 0;
  Met met;
};

struct Load {
  uint32_t rows = 0;
  uint32_t runs = 0;
  Met met;
};

}  // namespace

void KeyLook::Add(duckdb::DataChunk& rows) {
  auto& keys = _runs.Reduce(_keys.Read(rows));
  for (auto& key : keys.data) {
    if (key.GetVectorType() == duckdb::VectorType::DICTIONARY_VECTOR) {
      key.Flatten();
    }
  }
  keys.Hash(_hashes);
  _rows += rows.size();
  if (_hashes.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    _words.push_back(HashRun::Of(
      *duckdb::ConstantVector::GetData<duckdb::hash_t>(_hashes), rows.size()));
    return;
  }
  const auto* const hashes =
    duckdb::FlatVector::GetData<duckdb::hash_t>(_hashes);
  const bool has_single_rows = _runs.count == rows.size();
  const auto* const starts = _runs.starts.data();
  for (size_t i = 0; i < _runs.count; ++i) {
    _words.push_back(
      HashRun::Of(hashes[i], has_single_rows ? 1 : starts[i + 1] - starts[i]));
  }
}

double KeySample::Groups() const {
  return keys + (places - 1) / places * once * (once - 1) / (2 * (twice + 1));
}

bool KeySampler::Look(size_t place, duckdb::DataChunk& rows) {
  auto& look = _looks[place].look;
  if (!look) {
    look = std::make_unique<KeyLook>(_context, _keys);
  }
  look->Add(rows);
  return look->Rows() >= STANDARD_VECTOR_SIZE;
}

std::optional<KeySample> KeySampler::Leave(size_t place, size_t windows,
                                           size_t top) {
  _looks[place].windows = windows;
  _looks[place].is_over.store(true, std::memory_order_release);
  const size_t over = _over.fetch_add(1, std::memory_order_acq_rel) + 1;
  if (over != _places && (over < kLeastPlaces || !std::has_single_bit(over))) {
    return std::nullopt;
  }
  return Summarize(top);
}

KeySample KeySampler::Summarize(size_t top) const {
  static constexpr size_t kLoads = size_t{1} << 11;
  static constexpr size_t kSlotsPerRun = 2;
  static constexpr double kFrequentKeys = 256;
  KeySample sample;
  std::vector<const KeyLook*> looks;
  size_t runs = 0;
  double rows_per_window = 0;
  size_t places = 0;
  for (const auto& place : _looks) {
    if (!place.is_over.load(std::memory_order_acquire)) {
      continue;
    }
    ++places;
    if (!place.look) {
      continue;
    }
    looks.push_back(place.look.get());
    runs += place.look->Runs().size();
    rows_per_window += static_cast<double>(place.look->Rows()) /
                       static_cast<double>(place.windows);
    sample.rows += static_cast<double>(place.look->Rows());
  }
  if (runs == 0) {
    return sample;
  }
  sample.places = static_cast<double>(looks.size());
  sample.runs = static_cast<double>(runs);
  sample.rows_of_table = rows_per_window / static_cast<double>(places) *
                         static_cast<double>(_windows);
  std::vector<Key> keys(std::bit_ceil(kSlotsPerRun * runs));
  const size_t mask = keys.size() - 1;
  std::array<Load, kLoads> loads{};
  uint8_t number = 0;
  for (const auto* const look : looks) {
    ++number;
    for (const uint64_t run : look->Runs()) {
      const uint64_t key = HashRun::KeyOf(run);
      size_t slot = HashRun::PartOf(run) & mask;
      while (keys[slot].met.places != 0 && keys[slot].key != key) {
        slot = (slot + 1) & mask;
      }
      keys[slot].key = key;
      keys[slot].met.In(number);
      auto& load = loads[HashRun::BinOf(run) % kLoads];
      load.rows += HashRun::LengthOf(run);
      load.runs += 1;
      load.met.In(number);
    }
  }
  std::array<size_t, kMostPlaces> once{};
  for (const auto& key : keys) {
    sample.keys += key.met.places != 0;
    sample.twice += key.met.places == 2;
    if (key.met.places == 1) {
      sample.once += 1;
      ++once[key.met.last_place - 1];
    }
  }
  double squares = 0;
  for (size_t i = 0; i < looks.size(); ++i) {
    const double expected =
      sample.once / sample.rows * static_cast<double>(looks[i]->Rows());
    squares += std::pow(static_cast<double>(once[i]) - expected, 2);
  }
  if (looks.size() > 1) {
    sample.error_of_once =
      std::sqrt(squares * sample.places / (sample.places - 1));
  }
  const auto last =
    std::partition(loads.begin(), loads.end(), [&](const Load& load) {
      return static_cast<double>(load.runs) * kFrequentKeys >= sample.runs &&
             static_cast<double>(2 * load.met.places) > sample.places;
    });
  const size_t frequent = last - loads.begin();
  if (frequent > top) {
    std::nth_element(
      loads.begin(), loads.begin() + top - 1, last,
      [](const Load& l, const Load& r) { return l.rows > r.rows; });
  }
  for (const auto& load : std::span{loads}.first(std::min(frequent, top))) {
    sample.runs_of_top += load.runs;
    sample.rows_of_top += load.rows;
  }
  return sample;
}

}  // namespace irs
