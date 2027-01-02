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

#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/aggregate/group_counts.hpp"

namespace irs {

struct KeySample {
  double rows = 0;
  double runs = 0;
  double rare_keys = 0;
  double most_rare_keys = 0;
  double rows_of_winners = 0;
  double passing = 0;
  double least_passing = 0;
  double most_passing = 0;
};

struct LookedAt {
  size_t read_rows = 0;
  size_t passed_rows = 0;
  size_t rows = 0;
  std::vector<uint64_t> key_runs;
};

class KeySampler {
 public:
  KeySampler(duckdb::ClientContext& context, const GroupKeys& keys,
             size_t looks, size_t runs_per_look)
    : _context{context},
      _keys{keys},
      _runs_per_look{runs_per_look},
      _looks(looks) {}

  const LookedAt& Seen(size_t look) const { return _looks[look]; }
  size_t RunsPerLook() const { return _runs_per_look; }
  void Add(size_t look, duckdb::DataChunk& rows, size_t read_rows);
  KeySample Summarize(size_t limit) const;

 private:
  struct Key {
    uint64_t key = 0;
    uint32_t rows = 0;
    uint16_t runs = 0;
    uint8_t looks = 0;
    uint8_t last_look = 0;
  };

  duckdb::ClientContext& _context;
  const GroupKeys& _keys;
  const size_t _runs_per_look;
  std::vector<LookedAt> _looks;
};

}  // namespace irs
