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

#include <vector>

#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct MemoryInformation {
  MemoryTag tag;
  idx_t size;
  idx_t evicted_data;
  //! Blocks evicted, buffers written to temporary files and buffers read back
  //! from them since start
  idx_t evictions = 0;
  idx_t temporary_writes = 0;
  idx_t temporary_reads = 0;
};

struct TemporaryFileInformation {
  std::string path;
  idx_t size;
};

struct CachedFileInformation {
  std::string path;
  idx_t nr_bytes;
  idx_t location;
  bool loaded;
  bool spilled;
};

struct EvictionQueueInformation {
  idx_t queue_index;
  std::string queue_type;
  idx_t approximate_size;
  idx_t total_insertions;
};

}  // namespace duckdb
