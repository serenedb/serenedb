////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <ranges>
#include <span>
#include <vector>

#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs {

// Implementation of MinHash variant with a single hash function.
class MinHash {
 public:
  explicit MinHash(size_t size)
    : _size{std::max(size, size_t{1})}, _room{2 * std::max(_size, kLeast)} {}

  // Update MinHash with the new value.
  void Insert(uint64_t hash_value) {
    if (hash_value > _largest) {
      return;
    }
    _hashes.push_back(hash_value);
    if (_hashes.size() == _room) {
      Shrink();
    }
  }

  // The accumulated MinHash signature in ascending order, until the next call.
  std::span<const uint64_t> Signature() {
    Shrink();
    return _hashes;
  }

  // Reset MinHash to the initial state.
  void Clear() noexcept {
    _hashes.clear();
    _largest = std::numeric_limits<uint64_t>::max();
  }

 private:
  static constexpr size_t kLeast = 32;

  void Shrink() {
    ordering::UnstableSort(std::span{_hashes});
    _hashes.erase(std::ranges::unique(_hashes).begin(), _hashes.end());
    if (_hashes.size() >= _size) {
      _hashes.resize(_size);
      _largest = _hashes.back();
    }
  }

  std::vector<uint64_t> _hashes;
  uint64_t _largest = std::numeric_limits<uint64_t>::max();
  size_t _size;
  size_t _room;
};

}  // namespace irs
