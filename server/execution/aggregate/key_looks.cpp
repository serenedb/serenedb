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

#include "server/execution/aggregate/key_looks.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <functional>
#include <numeric>

#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs {

KeyLook::KeyLook(duckdb::ClientContext& context, const GroupKeys& keys,
                 size_t top)
  : _top{top}, _keys{context, keys} {}

size_t KeyLook::Add(duckdb::DataChunk& chunk) {
  _runs.Hash(_keys.Read(chunk), _hashes);
  const bool is_constant =
    _hashes.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  const auto* const hashes =
    is_constant ? duckdb::ConstantVector::GetData<duckdb::hash_t>(_hashes)
                : duckdb::FlatVector::GetData<duckdb::hash_t>(_hashes);
  const size_t rows = chunk.size();
  const size_t runs = is_constant ? 1 : _runs.count;
  const auto* const starts = _runs.starts.data();
  for (size_t i = 0; i < runs; ++i) {
    const size_t key = hashes[i] % kKeys;
    _met[key / 64] |= uint64_t{1} << (key % 64);
    _loads[key % kLoads] +=
      static_cast<uint32_t>(is_constant    ? rows
                            : runs == rows ? 1
                                           : starts[i + 1] - starts[i]);
  }
  _row_count += rows;
  _run_count += runs;
  return _row_count;
}

void KeyLook::Restart() {
  _met.fill(0);
  _loads.fill(0);
  _row_count = 0;
  _run_count = 0;
}

double KeysMet::Groups() const {
  static constexpr double kKeys = KeyLook::kKeys;
  const double unmet =
    (looks - 1) / looks * once * (once - 1) / (2 * (twice + 1));
  return DrawsForDistinct(std::min(keys + unmet, kKeys - 1), kKeys);
}

size_t KeyLooks::RowsOfTop(const KeyLook& look, const KeysMet& met) {
  static constexpr uint64_t kOneLook = uint64_t{1} << 40;
  static constexpr double kFrequentKeys = 256;
  std::array<uint64_t, KeyLook::kLoads> frequent;
  size_t count = 0;
  for (size_t i = 0; i < _loads.size(); ++i) {
    uint64_t sum = _loads[i].load(std::memory_order_relaxed);
    if (const uint64_t load = look._loads[i]; load != 0) {
      const uint64_t more = kOneLook + load;
      sum = _loads[i].fetch_add(more, std::memory_order_relaxed) + more;
    }
    const uint64_t rows = sum % kOneLook;
    const uint64_t looks = sum / kOneLook;
    frequent[count] = rows;
    count += static_cast<double>(rows) * kFrequentKeys >= met.rows &&
             static_cast<double>(2 * looks) > met.looks;
  }
  if (count > look._top) {
    ordering::Select(frequent.data(), count, look._top - 1, std::greater{});
    count = look._top;
  }
  return std::accumulate(frequent.begin(), frequent.begin() + count, size_t{0});
}

KeysMet KeyLooks::Add(KeyLook& look) {
  for (size_t word = 0; word < look._met.size(); ++word) {
    uint64_t keys = look._met[word];
    for (size_t times = 0; keys != 0 && times < _met.size(); ++times) {
      keys &= _met[times][word].fetch_or(keys, std::memory_order_relaxed);
    }
  }
  const auto add = [](std::atomic<size_t>& sum, size_t more) {
    return static_cast<double>(sum.fetch_add(more, std::memory_order_acq_rel) +
                               more);
  };
  KeysMet met;
  met.rows = add(_rows, look._row_count);
  met.runs = add(_runs, look._run_count);
  met.looks = add(_looks, 1);
  for (size_t word = 0; word < look._met.size(); ++word) {
    const uint64_t once = _met[0][word].load(std::memory_order_relaxed);
    const uint64_t twice = _met[1][word].load(std::memory_order_relaxed);
    const uint64_t often = _met[2][word].load(std::memory_order_relaxed);
    met.keys += std::popcount(once);
    met.once += std::popcount(once & ~twice);
    met.twice += std::popcount(twice & ~often);
  }
  met.rows_of_top = static_cast<double>(RowsOfTop(look, met));
  look.Restart();
  return met;
}

}  // namespace irs
