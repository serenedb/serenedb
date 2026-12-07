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

#include <absl/cleanup/cleanup.h>

#include <cstddef>
#include <span>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::containers {

template<typename T>
class FlatRows {
 public:
  explicit FlatRows(TrackedAllocator<> alloc) : _values{alloc}, _ends{alloc} {}

  size_t size() const noexcept { return _ends.size(); }
  bool empty() const noexcept { return _ends.empty(); }

  size_t Begin(size_t row) const noexcept {
    SDB_ASSERT(row <= _ends.size());
    return row == 0 ? 0 : _ends[row - 1];
  }

  std::span<T> operator[](size_t row) noexcept {
    const auto begin = Begin(row);
    return {_values.data() + begin, _ends[row] - begin};
  }
  std::span<const T> operator[](size_t row) const noexcept {
    const auto begin = Begin(row);
    return {_values.data() + begin, _ends[row] - begin};
  }

  std::span<T> Values() noexcept { return _values; }
  std::span<const T> Values() const noexcept { return _values; }

  void Push(const T& value) { _values.push_back(value); }
  void CloseRow() { _ends.push_back(_values.size()); }

  std::span<T> AppendRow(size_t count) {
    const auto begin = _values.size();
    _values.resize(begin + count);
    absl::Cleanup undo = [&] noexcept { _values.resize(begin); };
    CloseRow();
    std::move(undo).Cancel();
    return {_values.data() + begin, count};
  }

  void reserve(size_t rows, size_t values) {
    _ends.reserve(rows);
    _values.reserve(values);
  }

  void clear() noexcept {
    _values.clear();
    _ends.clear();
  }

  TrackedAllocator<> get_allocator() const noexcept {
    return _ends.get_allocator();
  }

 private:
  TrackedScratchVector<T> _values;
  TrackedVector<size_t> _ends;
};

}  // namespace irs::containers
