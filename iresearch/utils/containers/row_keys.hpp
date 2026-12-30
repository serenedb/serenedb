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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::containers {

//! Numbers the different keys of one row after another. The few keys most rows
//! have are compared with each other, only more of them are hashed
template<typename Key>
class RowKeys {
 public:
  //! Begins a row of at most `most` keys
  void Start(size_t most) {
    _compares = most <= kCompared;
    if (!_compares) {
      EmptyFor(_numbers, most);
    }
  }

  //! The number of the key, or `count` when it isn't one of the `count` keys
  //! the row has so far. The caller keeps them, `key_of` finds one by its
  //! number
  template<typename KeyOf>
  IRS_FORCE_INLINE size_t Add(const Key& key, size_t count, KeyOf&& key_of) {
    if (!_compares) {
      return AddHashed(key, count);
    }
    size_t number = 0;
    while (number != count && !(key_of(number) == key)) {
      ++number;
    }
    return number;
  }

  //! Whether the `count` keys of a row are different
  template<typename KeyOf>
  bool AreDifferent(size_t count, KeyOf&& key_of) {
    if (count > kCompared) {
      EmptyFor(_numbers, count);
      for (size_t i = 0; i != count; ++i) {
        if (!_numbers.try_emplace(key_of(i), i).second) {
          return false;
        }
      }
      return true;
    }
    for (size_t i = 1; i < count; ++i) {
      const Key key = key_of(i);
      for (size_t j = 0; j != i; ++j) {
        if (key_of(j) == key) {
          return false;
        }
      }
    }
    return true;
  }

 private:
  static constexpr size_t kCompared = 16;

  IRS_NO_INLINE size_t AddHashed(const Key& key, size_t count) {
    SDB_ASSERT(_numbers.size() == count);
    return _numbers.try_emplace(key, count).first->second;
  }

  bool _compares = true;
  FlatHashMap<Key, size_t> _numbers;
};

}  // namespace irs::containers
