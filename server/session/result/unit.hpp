////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace duckdb {

//! A piece of query output: what the buffer holds and what the consumer pops.
//! Its concrete type is fixed by the format that produced it, which the
//! consumer checks by name before casting
class ResultUnit {
 public:
  ResultUnit(idx_t row_count_p, idx_t byte_size_p)
    : row_count(row_count_p), byte_size(byte_size_p) {}
  virtual ~ResultUnit() = default;

 public:
  //! The rows in this unit
  const idx_t row_count;
  //! The bytes this unit counts against the buffer's cap
  const idx_t byte_size;

 private:
  ResultUnit(const ResultUnit&) = delete;
  ResultUnit& operator=(const ResultUnit&) = delete;
};

//! A unit holding a single buffered chunk.
class ChunkUnit : public ResultUnit {
 public:
  explicit ChunkUnit(std::unique_ptr<DataChunk> chunk);

 public:
  std::unique_ptr<DataChunk> chunk;
};

}  // namespace duckdb
