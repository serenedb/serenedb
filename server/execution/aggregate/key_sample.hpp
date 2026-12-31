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
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/group_runs.hpp"

namespace irs {

class KeyLook {
 public:
  KeyLook(duckdb::ClientContext& context, const GroupKeys& keys, size_t rows)
    : _keys{context, keys}, _most_rows{rows} {}

  bool Add(duckdb::DataChunk& rows);

  size_t Rows() const { return _rows; }
  size_t PassedRows() const { return _passed_rows; }
  HashRuns Runs() const { return _words; }

 private:
  KeyReader _keys;
  duckdb::GroupRuns _runs;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  std::vector<uint64_t> _words;
  const size_t _most_rows;
  size_t _rows = 0;
  size_t _passed_rows = 0;
};

struct KeySample {
  double rows = 0;
  double runs = 0;
  double rare_keys = 0;
  double rows_of_winners = 0;
  double rows_of_table = 0;
  double raw[4]{};
};

class KeySampler {
 public:
  static constexpr size_t kMostPlaces = 16;
  static constexpr size_t kEnoughPlaces = 4;

  KeySampler(duckdb::ClientContext& context, const GroupKeys& keys,
             size_t places, size_t rows_per_look)
    : _context{context},
      _keys{keys},
      _count{places},
      _rows_per_look{rows_per_look},
      _open_places{places} {}

  bool Look(size_t place, duckdb::DataChunk& rows);
  bool Leave(size_t place, size_t read_rows);
  KeySample Summarize(size_t rows_of_table, size_t limit) const;

 private:
  struct Place {
    std::unique_ptr<KeyLook> look;
    size_t read_rows = 0;
  };

  duckdb::ClientContext& _context;
  const GroupKeys& _keys;
  const size_t _count;
  const size_t _rows_per_look;
  std::array<Place, kMostPlaces> _places;
  std::atomic<size_t> _open_places;
};

}  // namespace irs
