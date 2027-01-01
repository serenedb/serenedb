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

#include <algorithm>
#include <memory>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace tests {

template<typename ValueOf>
std::vector<std::unique_ptr<duckdb::DataChunk>> ValueChunks(
  const std::vector<duckdb::LogicalType>& types, uint64_t rows,
  const ValueOf& value_of) {
  std::vector<std::unique_ptr<duckdb::DataChunk>> chunks;
  for (uint64_t first = 0; first < rows; first += STANDARD_VECTOR_SIZE) {
    auto& chunk = *chunks.emplace_back(std::make_unique<duckdb::DataChunk>());
    chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
    const auto count = std::min<uint64_t>(rows - first, STANDARD_VECTOR_SIZE);
    for (size_t column = 0; column != types.size(); ++column) {
      for (uint64_t row = 0; row != count; ++row) {
        chunk.data[column].Append(
          value_of(column, static_cast<int64_t>(first + row)));
      }
    }
    chunk.CheckCardinality(count);
  }
  return chunks;
}

}  // namespace tests
