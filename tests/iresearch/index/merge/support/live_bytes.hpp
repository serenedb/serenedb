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

#ifdef SERENEDB_HAVE_JEMALLOC
#include <jemalloc/jemalloc.h>

namespace tests::merge {

inline int64_t LiveBytes() {
  uint64_t epoch = 1;
  size_t epoch_size = sizeof(epoch);
  mallctl("epoch", &epoch, &epoch_size, &epoch, sizeof(epoch));
  uint64_t allocated = 0;
  uint64_t deallocated = 0;
  size_t size = sizeof(uint64_t);
  mallctl("thread.allocated", &allocated, &size, nullptr, 0);
  mallctl("thread.deallocated", &deallocated, &size, nullptr, 0);
  return static_cast<int64_t>(allocated - deallocated);
}

}  // namespace tests::merge
#endif
