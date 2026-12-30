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

#include "iresearch/utils/memory/huge_page_allocator.hpp"

#ifdef __linux__

#include <sys/mman.h>

#include "iresearch/utils/memory/tracked.hpp"

namespace irs {
namespace {

constexpr size_t kHugePage = size_t{2} << 20;

}  // namespace

void* AllocateHugePages(size_t bytes) {
  if (bytes < kHugePage) {
    return AllocateTracked(nullptr, bytes);
  }
  auto* p = AllocateTracked(nullptr, bytes, kHugePage);
  ::madvise(p, bytes, MADV_HUGEPAGE);
  return p;
}

void FreeHugePages(void* p, size_t bytes) noexcept {
  if (bytes < kHugePage) {
    FreeTracked(nullptr, p, bytes);
    return;
  }
  FreeTracked(nullptr, p, bytes, kHugePage);
}

}  // namespace irs

#endif
