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

#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs {
namespace {

struct Key {
  uint64_t key;
  uint32_t rows;
  uint16_t runs;
  uint8_t places;
  uint8_t last_place;
};

}  // namespace

static size_t RowsOfLook() {
  static const char* const kRows = std::getenv("LOOK_ROWS");
  return kRows ? std::atoi(kRows) : 1024;
}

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
  const bool has_single_rows = _runs.count == count;
  const auto* const starts = _runs.starts.data();
  for (size_t i = 0; i < _runs.count; ++i) {
    _words.push_back(
      HashRun::Of(hashes[i], has_single_rows ? 1 : starts[i + 1] - starts[i]));
  }
  return _rows == RowsOfLook();
}

double KeySample::Groups() const {
  return keys + (places - 1) / places * once * (once - 1) / (2 * (twice + 1));
}

bool KeySampler::Look(size_t place, duckdb::DataChunk& rows) {
  auto& look = _looks[place].look;
  if (!look) {
    look = std::make_unique<KeyLook>(_context, _keys);
  }
  return look->Add(rows);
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
  static constexpr size_t kSlotsPerRun = 2;
  static constexpr size_t kFrequentKeys = 256;
  std::vector<const KeyLook*> looks;
  size_t places = 0;
  size_t runs = 0;
  double rows_per_window = 0;
  KeySample sample;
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
    sample.rows += static_cast<double>(place.look->Rows());
    rows_per_window += static_cast<double>(place.look->PassedRows()) /
                       static_cast<double>(place.windows);
  }
  sample.places = static_cast<double>(looks.size());
  sample.runs = static_cast<double>(runs);
  sample.rows_of_table = rows_per_window / static_cast<double>(places) *
                         static_cast<double>(_windows);
  std::vector<Key> keys(std::bit_ceil(kSlotsPerRun * runs + 1));
  const size_t mask = keys.size() - 1;
  const size_t runs_of_frequent = runs / kFrequentKeys + 2;
  std::vector<const Key*> frequent;
  std::array<size_t, kMostPlaces + 1> once{};
  uint8_t number = 0;
  for (const auto* const look : looks) {
    ++number;
    for (const uint64_t run : look->Runs()) {
      const uint64_t of_run = HashRun::KeyOf(run);
      size_t slot = HashRun::PartOf(run) & mask;
      while (keys[slot].runs != 0 && keys[slot].key != of_run) {
        slot = (slot + 1) & mask;
      }
      auto& key = keys[slot];
      key.key = of_run;
      key.rows += HashRun::LengthOf(run);
      if (++key.runs == runs_of_frequent) {
        frequent.push_back(&key);
      }
      if (key.last_place == number) {
        continue;
      }
      switch (++key.places) {
        case 1:
          sample.keys += 1;
          ++once[number];
          break;
        case 2:
          sample.twice += 1;
          --once[key.last_place];
          break;
        case 3:
          sample.twice -= 1;
          sample.thrice += 1;
          break;
        case 4:
          sample.thrice -= 1;
          break;
        default:
          break;
      }
      key.last_place = number;
    }
  }
  double squares = 0;
  sample.once = static_cast<double>(absl::c_accumulate(once, size_t{0}));
  for (size_t i = 0; i < looks.size(); ++i) {
    const double expected =
      sample.once / sample.rows * static_cast<double>(looks[i]->Rows());
    squares += std::pow(static_cast<double>(once[i + 1]) - expected, 2);
  }
  if (looks.size() > 1) {
    sample.error_of_once =
      std::sqrt(squares * sample.places / (sample.places - 1));
  }
  std::erase_if(frequent, [&](const Key* key) {
    return 2 * size_t{key->places} <= looks.size();
  });
  if (frequent.size() > top) {
    std::ranges::nth_element(frequent, frequent.begin() + top, std::greater{},
                             &Key::rows);
    frequent.resize(top);
  }
  for (const auto* const key : frequent) {
    sample.runs_of_top += key->runs;
    sample.rows_of_top += key->rows;
  }
  return sample;
}

}  // namespace irs
