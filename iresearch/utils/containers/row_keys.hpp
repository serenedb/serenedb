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

#include <cstddef>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs::containers {

//! Numbers the different keys of one row after another. The few keys most rows
//! have are compared with each other, only more of them are hashed
template<typename Key>
class RowKeys {
 public:
  //! Begins a row of at most `most` keys
  void Start(size_t most) {
    _compares = most <= kCompared;
    if (_compares) {
      _keys.clear();
    } else {
      EmptyFor(_numbers, most);
    }
  }

  //! The number of the key and whether the row didn't have it before
  std::pair<size_t, bool> Add(const Key& key) {
    if (_compares) {
      const auto known = absl::c_find(_keys, key);
      const auto number = static_cast<size_t>(known - _keys.begin());
      const bool is_new = known == _keys.end();
      if (is_new) {
        _keys.push_back(key);
      }
      return {number, is_new};
    }
    const auto [known, is_new] = _numbers.try_emplace(key, _numbers.size());
    return {known->second, is_new};
  }

 private:
  static constexpr size_t kCompared = 16;

  bool _compares = true;
  std::vector<Key> _keys;
  FlatHashMap<Key, size_t> _numbers;
};

}  // namespace irs::containers
