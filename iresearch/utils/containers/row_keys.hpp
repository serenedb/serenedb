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
#include "iresearch/utils/containers/tracked.hpp"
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

  template<typename KeyOf>
  IRS_FORCE_INLINE size_t NumberOf(const Key& key, size_t count,
                                   KeyOf&& key_of) {
    if (!_compares) {
      return NumberOfHashed(key, count);
    }
    size_t number = 0;
    while (number != count && !(key_of(number) == key)) {
      ++number;
    }
    return number;
  }

  template<typename KeyOf>
  IRS_FORCE_INLINE bool AreDifferent(size_t count, KeyOf&& key_of) {
    if (count > kCompared) {
      return AreDifferentHashed(count, key_of);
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

  IRS_NO_INLINE size_t NumberOfHashed(const Key& key, size_t count) {
    SDB_ASSERT(_numbers.size() == count);
    return _numbers.try_emplace(key, count).first->second;
  }

  template<typename KeyOf>
  IRS_NO_INLINE bool AreDifferentHashed(size_t count, KeyOf key_of) {
    EmptyFor(_numbers, count);
    for (size_t i = 0; i != count; ++i) {
      if (!_numbers.try_emplace(key_of(i), i).second) {
        return false;
      }
    }
    return true;
  }

  bool _compares = true;
  TrackedFlatHashMap<Key, size_t> _numbers;
};

}  // namespace irs::containers
