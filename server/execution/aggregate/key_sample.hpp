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
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/group_runs.hpp"

namespace irs {

class KeyLook {
 public:
  KeyLook(duckdb::ClientContext& context, const GroupKeys& keys)
    : _keys{context, keys} {}

  bool Add(duckdb::DataChunk& rows);

  size_t Rows() const { return _rows; }
  size_t PassedRows() const { return _passed_rows; }
  HashRuns Runs() const { return _words; }

 private:
  KeyReader _keys;
  duckdb::GroupRuns _runs;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  std::vector<uint64_t> _words;
  size_t _rows = 0;
  size_t _passed_rows = 0;
};

struct KeySample {
  double Groups() const;

  double places = 0;
  double rows = 0;
  double runs = 0;
  double keys = 0;
  double once = 0;
  double error_of_once = 0;
  double twice = 0;
  double thrice = 0;
  double runs_of_top = 0;
  double rows_of_top = 0;
  double rows_of_table = 0;
};

class KeySampler {
 public:
  static constexpr size_t kMostPlaces = 16;
  static constexpr size_t kLeastPlaces = 4;

  KeySampler(duckdb::ClientContext& context, const GroupKeys& keys,
             size_t places, size_t windows)
    : _context{context}, _keys{keys}, _places{places}, _windows{windows} {}

  bool IsOver() const { return _is_over.load(std::memory_order_relaxed); }
  void Stop() { _is_over.store(true, std::memory_order_relaxed); }
  bool Look(size_t place, duckdb::DataChunk& rows);
  std::optional<KeySample> Leave(size_t place, size_t windows, size_t top);

 private:
  struct Place {
    std::unique_ptr<KeyLook> look;
    size_t windows = 0;
    std::atomic<bool> is_over{false};
  };

  KeySample Summarize(size_t top) const;

  duckdb::ClientContext& _context;
  const GroupKeys& _keys;
  const size_t _places;
  const size_t _windows;
  std::array<Place, kMostPlaces> _looks;
  std::atomic<size_t> _over{0};
  std::atomic<bool> _is_over{false};
};

}  // namespace irs
