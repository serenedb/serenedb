////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/typedefs.hpp"

namespace duckdb {

struct Heap {
  static bool SupportsFlush();
  static optional_idx DecayDelay();
  static void ThreadFlush(bool allocator_background_threads, idx_t threshold,
                          idx_t thread_count);
  static void ThreadIdle();
  static void FlushAll();
  static optional_idx UnpurgedBytes();
  static void SetBackgroundThreads(bool enable);
};

}  // namespace duckdb
