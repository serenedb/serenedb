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

#include <fsst_allocator.h>

#include <cstddef>
#include <duckdb/common/exception.hpp>

#include "iresearch/utils/tracked.hpp"

namespace irs::codecs::text::fsst {

inline duckdb_fsst_allocator_t TrackedFsst(TrackedAllocator<> alloc) noexcept {
  return {
    .alloc =
      [](void* opaque, size_t size) {
        return TrackedMalloc(
          TrackedAllocator<>{*static_cast<LocalBudget*>(opaque)}, size);
      },
    .free =
      [](void* opaque, void* p) {
        TrackedFree(TrackedAllocator<>{*static_cast<LocalBudget*>(opaque)}, p);
      },
    .opaque = &alloc.Budget(),
  };
}

template<typename Encoding>
Encoding* Created(Encoding* encoder) {
  if (!encoder) {
    throw duckdb::OutOfMemoryException("fsst: cannot allocate a symbol table");
  }
  return encoder;
}

}  // namespace irs::codecs::text::fsst
