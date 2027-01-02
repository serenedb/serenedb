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
#include <memory>
#include <new>

#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs::count {

struct Root;

struct Context {
  using Root = count::Root;

  detail::TableFilter* table = nullptr;
  detail::FoldReach span = 0;
  bool partial = false;
};

struct Root {
  using ptr = std::unique_ptr<Root>;

  static void* operator new(size_t bytes) {
    return AllocateTracked(nullptr, bytes);
  }
  static void* operator new(size_t bytes, std::align_val_t alignment) {
    return AllocateTracked(nullptr, bytes, static_cast<size_t>(alignment));
  }
  static void operator delete(void* memory, size_t bytes) noexcept {
    FreeTracked(nullptr, memory, bytes);
  }
  static void operator delete(void* memory, size_t bytes,
                              std::align_val_t alignment) noexcept {
    FreeTracked(nullptr, memory, bytes, static_cast<size_t>(alignment));
  }

  virtual ~Root() = default;

  virtual uint64_t Run(doc_id_t min, doc_id_t max) = 0;

  virtual uint64_t Finish() { return 0; }
};

}  // namespace irs::count
