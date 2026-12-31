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
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"

namespace duckdb {

class DictionaryAddresses {
 public:
  bool Start(std::string_view id, idx_t size) {
    if (!id.empty() && id == _id && size == _size) {
      return false;
    }
    // new dictionary - initialize the per-id cache
    if (size > _capacity) {
      _addresses = std::make_unique_for_overwrite<uint64_t[]>(size);
      _is_new = std::make_unique_for_overwrite<bool[]>(size);
      _capacity = size;
    }
    std::fill_n(_addresses.get(), size, uint64_t{0});
    std::fill_n(_is_new.get(), size, true);
    _id = id;
    _size = size;
    _new_count = size;
    return true;
  }

  void Forget() { _id.clear(); }

  void LeaveOut(idx_t entry) {
    SDB_ASSERT(entry < _size && _is_new[entry]);
    _is_new[entry] = false;
    --_new_count;
  }

  idx_t CollectNew(const SelectionVector& rows, idx_t begin, idx_t end) {
    // collect each dict slot once - skip the walk entirely once every slot is
    // resolved
    if (_new_count == 0) {
      return 0;
    }
    auto* const is_new = _is_new.get();
    idx_t collected = 0;
    for (idx_t row = begin; row < end; ++row) {
      const auto entry = rows.get_index(row);
      SDB_ASSERT(entry < _size);
      _new_entries.set_index(collected, entry);
      collected += is_new[entry];
      is_new[entry] = false;
    }
    _new_count -= collected;
    return collected;
  }

  const SelectionVector& NewEntries() const { return _new_entries; }

  uint64_t* Data() { return _addresses.get(); }

 private:
  //! The current dictionary vector id (if any)
  std::string _id;
  //! Row pointers; zero marks a miss or an entry that is not resolved yet
  std::unique_ptr<uint64_t[]> _addresses;
  std::unique_ptr<bool[]> _is_new;
  idx_t _capacity = 0;
  idx_t _size = 0;
  idx_t _new_count = 0;
  SelectionVector _new_entries{STANDARD_VECTOR_SIZE};
};

}  // namespace duckdb
