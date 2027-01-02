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

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"

namespace duckdb {

class DictionaryAddresses {
 public:
  bool Affords(std::string_view id, idx_t size, idx_t rows) {
    _rows += rows;
    if (size <= _capacity || IsSame(id, size)) {
      return true;
    }
    const auto price = size / kEntriesPerRow;
    if (_rows < price) {
      return false;
    }
    _rows -= price;
    return true;
  }

  bool Start(std::string_view id, idx_t size) {
    if (IsSame(id, size)) {
      return false;
    }
    _tag += kFirstTag;
    if (size > _capacity) {
      _addresses = std::make_unique<uint64_t[]>(size);
      _capacity = size;
      _tag = kFirstTag;
    } else if (_tag == 0) {
      std::fill_n(_addresses.get(), _capacity, uint64_t{0});
      _tag = kFirstTag;
    }
    _id = id;
    _size = size;
    _new_count = size;
    _last_new.clear();
    return true;
  }

  void Forget() { _id.clear(); }

  void LeaveOut(idx_t entry) {
    SDB_ASSERT(entry < _size && IsNew(entry) && _last_new.empty());
    _addresses[entry] = _tag;
    --_new_count;
  }

  idx_t CollectNew(const SelectionVector& rows, idx_t begin, idx_t end) {
    // collect each dict slot once - skip the walk entirely once every slot is
    // resolved
    if (_new_count == 0) {
      return 0;
    }
    if (rows.IsSet() && _new_count * kRowsPerSearch <= end - begin) {
      return SearchNew({rows.data() + begin, end - begin});
    }
    auto* const addresses = _addresses.get();
    const auto tag = _tag;
    idx_t collected = 0;
    for (idx_t row = begin; row < end; ++row) {
      const auto entry = rows.get_index(row);
      SDB_ASSERT(entry < _size);
      const auto address = addresses[entry];
      const bool is_new = (address ^ tag) >= kFirstTag;
      _new_entries.set_index(collected, entry);
      collected += is_new;
      addresses[entry] = is_new ? tag : address;
    }
    if (collected != 0) {
      _new_count -= collected;
      _last_new.clear();
    }
    return collected;
  }

  const SelectionVector& NewEntries() const { return _new_entries; }

  uint64_t Get(idx_t entry) const {
    SDB_ASSERT(entry < _size && !IsNew(entry));
    return _addresses[entry] ^ _tag;
  }

  void Set(idx_t entry, uint64_t address) {
    SDB_ASSERT(entry < _size && !IsNew(entry) && address < kFirstTag);
    _addresses[entry] = address | _tag;
  }

  idx_t Copy(const SelectionVector& rows, idx_t row, idx_t count,
             uint64_t out[]) const {
    const auto* const addresses = _addresses.get();
    const auto tag = _tag;
#pragma clang loop unroll_count(4)
    for (; row < count; ++row) {
      const auto address = addresses[rows.get_index(row)] ^ tag;
      if (address >= kFirstTag) [[unlikely]] {
        break;
      }
      out[row] = address;
    }
    return row;
  }

 private:
  static constexpr uint64_t kFirstTag = uint64_t{1} << 48;
  static constexpr idx_t kEntriesPerRow = 16;
  static constexpr idx_t kRowsPerSearch = 256;
  using LastNew =
    absl::InlinedVector<sel_t, STANDARD_VECTOR_SIZE / kRowsPerSearch>;

  bool IsSame(std::string_view id, idx_t size) const {
    return !id.empty() && id == _id && size == _size;
  }

  bool IsNew(idx_t entry) const {
    return (_addresses[entry] ^ _tag) >= kFirstTag;
  }

  idx_t SearchNew(std::span<const sel_t> rows) {
    if (_last_new.empty()) {
      for (idx_t entry = 0; entry != _size; ++entry) {
        if (IsNew(entry)) {
          _last_new.push_back(static_cast<sel_t>(entry));
        }
      }
    }
    LastNew found_rows;
    absl::erase_if(_last_new, [&](sel_t entry) {
      const auto row = absl::c_find(rows, entry);
      if (row == rows.end()) {
        return false;
      }
      found_rows.push_back(static_cast<sel_t>(row - rows.begin()));
      _addresses[entry] = _tag;
      return true;
    });
    irs::ordering::UnstableSort(std::span{found_rows});
    idx_t collected = 0;
    for (const auto row : found_rows) {
      _new_entries.set_index(collected++, rows[row]);
    }
    _new_count -= collected;
    return collected;
  }

  //! The current dictionary vector id (if any)
  std::string _id;
  std::unique_ptr<uint64_t[]> _addresses;
  uint64_t _tag = 0;
  idx_t _rows = 0;
  idx_t _capacity = 0;
  idx_t _size = 0;
  idx_t _new_count = 0;
  LastNew _last_new;
  SelectionVector _new_entries{STANDARD_VECTOR_SIZE};
};

}  // namespace duckdb
