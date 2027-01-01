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

#include <cstddef>
#include <cstdint>
#include <vector>

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/aggregate/group_counts.hpp"

namespace irs {

struct KeySample {
  double rows = 0;
  double runs = 0;
  double rare_keys = 0;
  double rows_of_winners = 0;
  double rows_of_table = 0;
};

class KeySampler {
 public:
  static constexpr size_t kFewestLooks = 4;
  static constexpr size_t kMostLooks = 16;

  KeySampler(duckdb::ClientContext& context, const GroupKeys& keys,
             size_t looks, size_t rows_per_look)
    : _context{context},
      _keys{keys},
      _rows_per_look{rows_per_look},
      _looks(looks) {}

  size_t Looks() const { return _looks.size(); }
  duckdb::SharedSteps& Steps() { return _steps; }
  void Look(size_t look, duckdb::DataChunk& rows, size_t read_rows);
  KeySample Summarize(size_t rows_of_table, size_t limit) const;

 private:
  struct LookedAt {
    std::vector<uint64_t> runs;
    size_t rows = 0;
    double passed_share = 0;
  };

  duckdb::ClientContext& _context;
  const GroupKeys& _keys;
  const size_t _rows_per_look;
  std::vector<LookedAt> _looks;
  duckdb::SharedSteps _steps{2};
};

}  // namespace irs
