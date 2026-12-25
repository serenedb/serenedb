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
#include <cstddef>
#include <iresearch/storage/table/row_group_reorderer.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/ordering/unstable_sort.hpp>
#include <span>
#include <vector>

namespace sdb::connector {

class LeastKeys {
 public:
  using Key = duckdb::RowGroupOrderKey;

  LeastKeys() = default;
  LeastKeys(size_t wanted, bool distinct)
    : _wanted{wanted}, _distinct{distinct} {}

  bool IsWanted() const { return _wanted != 0; }

  void Add(const Key& key) {
    SDB_ASSERT(IsWanted());
    if (_settled == _wanted && key >= _keys[_wanted - 1]) {
      return;
    }
    _keys.push_back(key);
    if (_keys.size() > 2 * _wanted) {
      Settle();
    }
  }

  void Add(const LeastKeys& other) {
    for (const auto& key : other._keys) {
      Add(key);
    }
  }

  const Key* Last() {
    Settle();
    return _settled == _wanted ? &_keys.back() : nullptr;
  }

 private:
  void Settle() {
    irs::ordering::UnstableSort(std::span{_keys});
    if (_distinct) {
      const auto repeated = std::ranges::unique(_keys);
      _keys.erase(repeated.begin(), repeated.end());
    }
    _keys.resize(std::min(_keys.size(), _wanted));
    _settled = _keys.size();
  }

  size_t _wanted = 0;
  bool _distinct = false;
  size_t _settled = 0;
  std::vector<Key> _keys;
};

}  // namespace sdb::connector
