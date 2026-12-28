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

#include <cstdint>
#include <cstring>

#include "iresearch/common/typedefs.hpp"

#if defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(memory_sanitizer) || \
  __has_feature(thread_sanitizer)
#define DUCKDB_READS_PAST_OBJECTS 0
#endif
#endif
#if !defined(DUCKDB_READS_PAST_OBJECTS) && \
  (defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__))
#define DUCKDB_READS_PAST_OBJECTS 0
#endif
#if !defined(DUCKDB_READS_PAST_OBJECTS) && !defined(__GNUC__)
#define DUCKDB_READS_PAST_OBJECTS 0
#endif
#ifndef DUCKDB_READS_PAST_OBJECTS
#define DUCKDB_READS_PAST_OBJECTS 1
#endif

namespace duckdb {

static constexpr idx_t READ_WITHIN_PAGE_BYTES = 4096;

inline const char* ReadableWithinPage(const char* data, idx_t count) {
#if DUCKDB_READS_PAST_OBJECTS
  if (count <= READ_WITHIN_PAGE_BYTES &&
      (reinterpret_cast<uintptr_t>(data) & (READ_WITHIN_PAGE_BYTES - 1)) <=
        READ_WITHIN_PAGE_BYTES - count) {
    asm("" : "+r"(data) : "m"(*data));
    return data;
  }
#endif
  return nullptr;
}

}  // namespace duckdb
