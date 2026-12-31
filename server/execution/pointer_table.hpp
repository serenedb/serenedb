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
#include <bit>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/execution/aggregate/ht_entry.hpp"

namespace duckdb {

class PointerTable {
 public:
  void Allocate(Allocator& allocator, idx_t capacity) {
    SDB_ASSERT(std::has_single_bit(capacity));
    const auto bytes = capacity * sizeof(ht_entry_t);
    if (_memory.GetSize() < bytes) {
      _memory = allocator.TryAllocateHuge(bytes);
    }
    // A larger buffer is reused in place. Entries beyond the capacity are
    // unreachable (the mask limits all accesses), so leaving them uncleared is
    // safe.
    _entries = reinterpret_cast<ht_entry_t*>(_memory.get());
    _capacity = capacity;
    _mask = capacity - 1;
  }

  void Free() { *this = {}; }

  void Clear() { Clear(0, _capacity); }

  void Clear(idx_t begin, idx_t end) {
    SDB_ASSERT(begin <= end && end <= _capacity);
    std::fill_n(_entries + begin, end - begin, ht_entry_t());
  }

  ht_entry_t* Entries() const { return _entries; }
  idx_t Capacity() const { return _capacity; }
  hash_t Mask() const { return _mask; }

 private:
  AllocatedData _memory;
  ht_entry_t* _entries = nullptr;
  idx_t _capacity = 0;
  hash_t _mask = 0;
};

}  // namespace duckdb
