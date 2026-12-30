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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/group_runs.hpp"

namespace irs {

class KeyLook {
 public:
  static constexpr size_t kKeys = size_t{1} << 17;
  static constexpr size_t kRows = STANDARD_VECTOR_SIZE;

  KeyLook(duckdb::ClientContext& context, const GroupKeys& keys, size_t top);

  size_t Add(duckdb::DataChunk& chunk);
  void Restart();

 private:
  friend class KeyLooks;

  static constexpr size_t kLoads = size_t{1} << 11;

  const size_t _top;
  KeyReader _keys;
  duckdb::GroupRuns _runs;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  std::array<uint64_t, kKeys / 64> _met{};
  std::array<uint32_t, kLoads> _loads{};
  size_t _row_count = 0;
  size_t _run_count = 0;
};

struct KeysMet {
  double Groups() const;

  double looks = 0;
  double rows = 0;
  double runs = 0;
  double runs_of_top = 0;
  double keys = 0;
  double once = 0;
  double twice = 0;
};

class KeyLooks {
 public:
  KeysMet Add(const KeyLook& look);
  size_t Count() const { return _looks.load(std::memory_order_relaxed); }

 private:
  static constexpr uint64_t kOneLook = uint64_t{1} << 40;

  size_t RunsOfTop(size_t top, const KeysMet& met) const;

  std::array<std::array<std::atomic<uint64_t>, KeyLook::kKeys / 64>, 3> _met{};
  std::array<std::atomic<uint64_t>, KeyLook::kLoads> _loads{};
  std::atomic<size_t> _rows{0};
  std::atomic<size_t> _runs{0};
  std::atomic<size_t> _looks{0};
};

}  // namespace irs
