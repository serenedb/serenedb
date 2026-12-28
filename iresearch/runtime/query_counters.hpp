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

#include <absl/base/optimization.h>

#include <atomic>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct ABSL_CACHELINE_ALIGNED QueryCounters {
  void Read(idx_t bytes, idx_t elapsed_us) noexcept {
    bytes_read += bytes;
    read_operations++;
    read_time_us += elapsed_us;
  }

  void Wrote(idx_t bytes, idx_t elapsed_us) noexcept {
    bytes_written += bytes;
    write_operations++;
    write_time_us += elapsed_us;
  }

  void Reset() noexcept {
    bytes_read = 0;
    read_operations = 0;
    read_time_us = 0;
    bytes_written = 0;
    write_operations = 0;
    write_time_us = 0;
    bytes_spilled = 0;
    total_memory_allocated = 0;
  }

  std::atomic<idx_t> bytes_read{0};
  std::atomic<idx_t> read_operations{0};
  std::atomic<idx_t> read_time_us{0};
  std::atomic<idx_t> bytes_written{0};
  std::atomic<idx_t> write_operations{0};
  std::atomic<idx_t> write_time_us{0};
  std::atomic<idx_t> bytes_spilled{0};
  std::atomic<idx_t> total_memory_allocated{0};
};

}  // namespace duckdb
