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
#include <span>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"

namespace irs {

class JoinRuns {
 public:
  static bool CanStore(const duckdb::TupleDataLayout& layout,
                       std::span<const size_t> columns);
  static size_t Bytes(const duckdb::TupleDataLayout& layout,
                      std::span<const size_t> columns, size_t rows);

  JoinRuns(duckdb::Allocator& allocator, const duckdb::TupleDataLayout& layout,
           std::span<const size_t> columns, size_t rows);

  void Store(std::span<const duckdb::data_ptr_t> rows,
             const uint32_t* positions);
  void Load(std::span<const uint32_t> positions,
            std::span<duckdb::Vector> result) const;
  void Expect(uint32_t position) const;

 private:
  struct Column {
    size_t index;
    size_t offset;
    size_t width;
    duckdb::AllocatedData values;
    duckdb::AllocatedData validity;
    bool has_null = false;
  };

  std::vector<Column> _columns;
};

}  // namespace irs
