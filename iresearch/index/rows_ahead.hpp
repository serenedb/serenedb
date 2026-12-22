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

#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <limits>
#include <span>
#include <vector>

namespace irs {

bool InMemory(const duckdb::InputFile& file,
              std::span<const duckdb::FileRange> ranges) noexcept;

struct RowsToCome {
  absl::AnyInvocable<bool(uint64_t& row)> next;
  uint64_t end = 0;
  uint64_t bytes = 0;
  uint64_t max_bytes = 0;
};

class RowsAhead {
 public:
  using CollectBlocks =
    absl::FunctionRef<uint64_t(uint64_t, std::vector<duckdb::FileRange>&)>;

  void Reset() noexcept;
  void Start(const duckdb::InputFile& file, RowsToCome rows = {});

  bool Passed(uint64_t row) const noexcept { return row >= _next; }

  void Ask(uint64_t anchor, const duckdb::SelectionVector& sel,
           duckdb::idx_t rows, CollectBlocks collect);

 private:
  const duckdb::InputFile* _file = nullptr;
  RowsToCome _rows;
  std::vector<duckdb::FileRange> _extents;
  uint64_t _bytes = 0;
  uint64_t _asked = 0;
  uint64_t _next = std::numeric_limits<uint64_t>::max();
};

}  // namespace irs
