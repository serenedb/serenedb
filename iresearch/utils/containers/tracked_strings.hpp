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
#include <absl/cleanup/cleanup.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/common/types/string_type.hpp>
#include <limits>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::containers {

struct StringKeyHash {
  using is_transparent = void;

  size_t operator()(std::string_view value) const noexcept {
    return absl::HashOf(value);
  }
  size_t operator()(bytes_view value) const noexcept {
    return absl::HashOf(ViewCast<char>(value));
  }
  size_t operator()(const duckdb::string_t& value) const noexcept {
    return absl::HashOf(value.AsView());
  }
};

struct StringKeyEq {
  using is_transparent = void;

  bool operator()(const duckdb::string_t& lhs,
                  const duckdb::string_t& rhs) const noexcept {
    return lhs == rhs;
  }
  bool operator()(const duckdb::string_t& lhs,
                  std::string_view rhs) const noexcept {
    return lhs.AsView() == rhs;
  }
  bool operator()(const duckdb::string_t& lhs, bytes_view rhs) const noexcept {
    return lhs.AsView() == ViewCast<char>(rhs);
  }
};

inline duckdb::string_t CopyString(TrackedAllocator<> alloc,
                                   std::string_view value) {
  SDB_ASSERT(value.size() <= std::numeric_limits<uint32_t>::max());
  const auto size = static_cast<uint32_t>(value.size());
  if (size <= duckdb::string_t::INLINE_LENGTH) {
    return duckdb::string_t{value.data(), size};
  }
  auto* data = static_cast<char*>(TrackedAllocate(alloc, size));
  std::memcpy(data, value.data(), size);
  return duckdb::string_t{data, size};
}

inline void FreeString(TrackedAllocator<> alloc,
                       const duckdb::string_t& value) noexcept {
  if (!value.IsInlined()) {
    TrackedFree(alloc, value.GetPointer());
  }
}

class OwnedString {
 public:
  explicit OwnedString(TrackedAllocator<> alloc) noexcept : _alloc{alloc} {}

  OwnedString(TrackedAllocator<> alloc, std::string_view value)
    : _value{CopyString(alloc, value)},
      _capacity{value.size()},
      _alloc{alloc} {}

  OwnedString(const OwnedString& other)
    : OwnedString{other._alloc, other.View()} {}

  OwnedString(OwnedString&& other) noexcept
    : _value{std::exchange(other._value, duckdb::string_t{uint32_t{0}})},
      _capacity{std::exchange(other._capacity, 0)},
      _alloc{other._alloc} {}

  OwnedString& operator=(const OwnedString& other) {
    if (this != &other) {
      Assign(other.View());
    }
    return *this;
  }

  OwnedString& operator=(bytes_view value) {
    Assign(ViewCast<char>(value));
    return *this;
  }

  OwnedString& operator=(OwnedString&& other) noexcept {
    if (this != &other) {
      FreeString(_alloc, _value);
      _value = std::exchange(other._value, duckdb::string_t{uint32_t{0}});
      _capacity = std::exchange(other._capacity, 0);
      _alloc = other._alloc;
    }
    return *this;
  }

  ~OwnedString() { FreeString(_alloc, _value); }

  static OwnedString Adopt(TrackedAllocator<> alloc,
                           duckdb::string_t value) noexcept {
    OwnedString adopted{alloc};
    adopted._value = value;
    adopted._capacity = value.GetSize();
    return adopted;
  }

  TrackedAllocator<> get_allocator() const noexcept { return _alloc; }

  size_t size() const noexcept { return _value.GetSize(); }
  bool empty() const noexcept { return size() == 0; }
  std::string_view View() const noexcept { return _value.AsView(); }
  bytes_view AsBytesView() const noexcept {
    return ViewCast<byte_type>(View());
  }

  friend bool operator==(const OwnedString& lhs,
                         const OwnedString& rhs) noexcept {
    return lhs.View() == rhs.View();
  }

  char* Extend(size_t size) {
    const size_t old = _value.GetSize();
    const size_t total = old + size;
    SDB_ASSERT(total <= std::numeric_limits<uint32_t>::max());
    if (total <= duckdb::string_t::INLINE_LENGTH) {
      duckdb::string_t grown{static_cast<uint32_t>(total)};
      std::memcpy(grown.GetDataWriteable(), _value.GetData(), old);
      _value = grown;
      return _value.GetDataWriteable() + old;
    }
    if (total > _capacity || _value.IsInlined()) {
      const auto capacity = std::max({total, 2 * _capacity, size_t{32}});
      auto* data = static_cast<char*>(TrackedAllocate(_alloc, capacity));
      std::memcpy(data, _value.GetData(), old);
      FreeString(_alloc, _value);
      _capacity = capacity;
      _value = duckdb::string_t{data, static_cast<uint32_t>(total)};
    } else {
      _value =
        duckdb::string_t{_value.GetPointer(), static_cast<uint32_t>(total)};
    }
    return _value.GetPointer() + old;
  }

  void Append(std::string_view part) {
    std::memcpy(Extend(part.size()), part.data(), part.size());
  }

  void push_back(char c) { *Extend(1) = c; }

  duckdb::string_t Release() && noexcept {
    _capacity = 0;
    auto value = std::exchange(_value, duckdb::string_t{uint32_t{0}});
    if (!value.IsInlined()) {
      value = duckdb::string_t{value.GetPointer(),
                               static_cast<uint32_t>(value.GetSize())};
    }
    return value;
  }

 private:
  void Assign(std::string_view value) {
    SDB_ASSERT(value.size() <= std::numeric_limits<uint32_t>::max());
    const auto size = static_cast<uint32_t>(value.size());
    if (size <= duckdb::string_t::INLINE_LENGTH) {
      const duckdb::string_t inlined{value.data(), size};
      FreeString(_alloc, _value);
      _value = inlined;
      _capacity = 0;
      return;
    }
    if (_value.IsInlined() || size > _capacity) {
      auto* data = static_cast<char*>(TrackedAllocate(_alloc, size));
      std::memcpy(data, value.data(), size);
      FreeString(_alloc, _value);
      _capacity = size;
      _value = duckdb::string_t{data, size};
      return;
    }
    auto* data = _value.GetPointer();
    std::memmove(data, value.data(), size);
    _value = duckdb::string_t{data, size};
  }

  duckdb::string_t _value{uint32_t{0}};
  size_t _capacity = 0;
  TrackedAllocator<> _alloc;
};

class TrackedStrings {
 public:
  explicit TrackedStrings(TrackedAllocator<> alloc) noexcept : _items{alloc} {}

  TrackedStrings(const TrackedStrings& other) : _items{other.get_allocator()} {
    Append(other);
  }

  TrackedStrings(TrackedStrings&& other) noexcept
    : _items{std::move(other._items)} {}

  TrackedStrings& operator=(const TrackedStrings& other) {
    if (this != &other) {
      clear();
      Append(other);
    }
    return *this;
  }

  TrackedStrings& operator=(TrackedStrings&& other) noexcept {
    SDB_ASSERT(get_allocator() == other.get_allocator());
    _items.swap(other._items);
    return *this;
  }

  ~TrackedStrings() { clear(); }

  TrackedAllocator<> get_allocator() const noexcept {
    return _items.get_allocator();
  }

  size_t size() const noexcept { return _items.size(); }
  bool empty() const noexcept { return _items.empty(); }

  const duckdb::string_t& operator[](size_t i) const noexcept {
    return _items[i];
  }

  const duckdb::string_t* begin() const noexcept { return _items.data(); }
  const duckdb::string_t* end() const noexcept {
    return _items.data() + _items.size();
  }

  void reserve(size_t size) { _items.reserve(size); }

  void push_back(std::string_view value) {
    Push(CopyString(get_allocator(), value));
  }

  void push_back(OwnedString&& value) {
    SDB_ASSERT(value.get_allocator() == get_allocator());
    Push(std::move(value).Release());
  }

  OwnedString Take(size_t i) noexcept {
    return OwnedString::Adopt(
      get_allocator(), std::exchange(_items[i], duckdb::string_t{uint32_t{0}}));
  }

  void Append(const TrackedStrings& other) {
    _items.reserve(_items.size() + other.size());
    for (const auto& value : other) {
      push_back(value.AsView());
    }
  }

  void Append(TrackedStrings&& other) {
    SDB_ASSERT(get_allocator() == other.get_allocator());
    _items.append_range(other._items);
    other._items.clear();
  }

  void AppendTo(size_t i, std::string_view tail) {
    auto owned = Take(i);
    absl::Cleanup restore = [&] noexcept {
      _items[i] = std::move(owned).Release();
    };
    owned.Append(tail);
  }

  template<typename Erase>
  void EraseIf(Erase&& erase) {
    size_t kept = 0;
    for (const auto& value : _items) {
      if (erase(value)) {
        FreeString(get_allocator(), value);
      } else {
        _items[kept++] = value;
      }
    }
    _items.resize(kept);
  }

  void erase(size_t i) noexcept {
    FreeString(get_allocator(), _items[i]);
    _items.erase(_items.begin() + static_cast<ptrdiff_t>(i));
  }

  void Truncate(size_t size) noexcept {
    SDB_ASSERT(size <= _items.size());
    for (size_t i = size; i != _items.size(); ++i) {
      FreeString(get_allocator(), _items[i]);
    }
    _items.resize(size);
  }

  void Sort(size_t from = 0) noexcept {
    SDB_ASSERT(from <= _items.size());
    absl::c_sort(std::span{_items}.subspan(from),
                 [](const auto& lhs, const auto& rhs) {
                   return lhs.AsView() < rhs.AsView();
                 });
  }

  template<typename Less>
  void SortBy(Less&& less) {
    absl::c_sort(_items, std::forward<Less>(less));
  }

  template<typename Less>
  void StableSortBy(Less&& less) {
    absl::c_stable_sort(_items, std::forward<Less>(less));
  }

  void SortUnique(size_t from = 0) noexcept {
    Sort(from);
    size_t kept = from;
    for (size_t i = from; i != _items.size(); ++i) {
      if (kept != from && _items[kept - 1].AsView() == _items[i].AsView()) {
        FreeString(get_allocator(), _items[i]);
      } else {
        _items[kept++] = _items[i];
      }
    }
    _items.resize(kept);
  }

  void clear() noexcept { Truncate(0); }

  friend bool operator==(const TrackedStrings& lhs,
                         const TrackedStrings& rhs) noexcept {
    return absl::c_equal(lhs._items, rhs._items);
  }

  template<typename H>
  friend H AbslHashValue(H h, const TrackedStrings& strings) {
    for (const auto& value : strings) {
      h = H::combine(std::move(h), value.AsView());
    }
    return H::combine(std::move(h), strings.size());
  }

 private:
  void Push(duckdb::string_t value) {
    absl::Cleanup free = [&] noexcept { FreeString(get_allocator(), value); };
    _items.push_back(value);
    std::move(free).Cancel();
  }

  TrackedVector<duckdb::string_t> _items;
};

}  // namespace irs::containers
