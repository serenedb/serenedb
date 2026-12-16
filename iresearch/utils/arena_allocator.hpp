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

#include <absl/hash/hash.h>
#include <sanitizer/asan_interface.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iresearch/common/types/string_type.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct ArenaChunks {
  size_t first = size_t{4} << 10;
  size_t keep = size_t{256} << 10;
  size_t largest = size_t{16} << 20;
};

inline constexpr size_t kMaxRetainedArenaBytes = size_t{64} << 10;

inline constexpr ArenaChunks kBatchChunks{.keep = size_t{16} << 20};

class ArenaAllocator {
 public:
  explicit ArenaAllocator(TrackedAllocator<> account,
                          ArenaChunks chunks = {}) noexcept
    : _account{account}, _next{chunks.first}, _chunks{chunks} {}

  explicit ArenaAllocator(BudgetRef budget, ArenaChunks chunks = {}) noexcept
    : ArenaAllocator{TrackedAllocator<>{budget}, chunks} {}

  ArenaAllocator(const ArenaAllocator&) = delete;
  ArenaAllocator& operator=(const ArenaAllocator&) = delete;

  ArenaAllocator(ArenaAllocator&& other) noexcept
    : _account{other._account},
      _head{std::exchange(other._head, nullptr)},
      _spare{std::exchange(other._spare, nullptr)},
      _pos{std::exchange(other._pos, nullptr)},
      _end{std::exchange(other._end, nullptr)},
      _next{std::exchange(other._next, other._chunks.first)},
      _allocated{std::exchange(other._allocated, 0)},
      _chunks{other._chunks} {}

  ArenaAllocator& operator=(ArenaAllocator&& other) noexcept {
    SDB_ASSERT(this != &other);
    Release();
    _account = other._account;
    _head = std::exchange(other._head, nullptr);
    _spare = std::exchange(other._spare, nullptr);
    _pos = std::exchange(other._pos, nullptr);
    _end = std::exchange(other._end, nullptr);
    _next = std::exchange(other._next, other._chunks.first);
    _allocated = std::exchange(other._allocated, 0);
    _chunks = other._chunks;
    return *this;
  }

  ~ArenaAllocator() { Release(); }

  byte_type* Allocate(size_t bytes) {
    if (bytes > static_cast<size_t>(_end - _pos)) [[unlikely]] {
      return AddChunk(bytes, 1);
    }
    return std::exchange(_pos, _pos + bytes);
  }

  byte_type* AllocateAligned(size_t bytes,
                             size_t alignment = alignof(uint64_t)) {
    SDB_ASSERT(std::has_single_bit(alignment));
    if (bytes == 0) {
      return nullptr;
    }
    void* p = _pos;
    auto space = static_cast<size_t>(_end - _pos);
    if (!std::align(alignment, bytes, p, space)) [[unlikely]] {
      return AddChunk(bytes, alignment);
    }
    auto* data = static_cast<byte_type*>(p);
    _pos = data + bytes;
    return data;
  }

  template<typename T>
  T* Allocate(size_t count) {
    if constexpr (alignof(T) == 1) {
      return reinterpret_cast<T*>(Allocate(count * sizeof(T)));
    } else {
      return reinterpret_cast<T*>(
        AllocateAligned(count * sizeof(T), alignof(T)));
    }
  }

  template<typename T>
  std::span<T> Span(size_t count) {
    return {Allocate<T>(count), count};
  }

  byte_type* Reallocate(void* p, size_t old_bytes, size_t bytes,
                        size_t alignment = alignof(uint64_t)) {
    auto* data = static_cast<byte_type*>(p);
    if (data && data + old_bytes == _pos &&
        bytes <= old_bytes + static_cast<size_t>(_end - _pos)) {
      _pos = data + bytes;
      return data;
    }
    if (bytes <= old_bytes) {
      return data;
    }
    auto* moved = AllocateAligned(bytes, alignment);
    if (old_bytes != 0) {
      std::memcpy(moved, p, old_bytes);
    }
    return moved;
  }

  void Shrink(const void* p, size_t old_bytes, size_t bytes) noexcept {
    SDB_ASSERT(bytes <= old_bytes);
    const auto* end = static_cast<const byte_type*>(p) + old_bytes;
    if (end == _pos) {
      _pos -= old_bytes - bytes;
      return;
    }
    auto* chunk = _head ? _head->prev : nullptr;
    if (chunk && end == Data(chunk) + chunk->used) {
      chunk->used -= old_bytes - bytes;
      Promote(chunk);
    }
  }

  void Rewind() noexcept {
    auto* kept = std::exchange(_spare, nullptr);
    for (auto* chunk = std::exchange(_head, nullptr); chunk;) {
      auto* prev = chunk->prev;
      if (chunk->size <= _chunks.keep && (!kept || kept->size < chunk->size)) {
        std::swap(kept, chunk);
      }
      if (chunk) {
        FreeChunk(chunk);
      }
      chunk = prev;
    }
    if (kept) {
      ASAN_POISON_MEMORY_REGION(kept + 1, kept->size - sizeof(Chunk));
    }
    _spare = kept;
    _pos = nullptr;
    _end = nullptr;
    _next = _chunks.first;
    _allocated = 0;
  }

  void Release() noexcept {
    Rewind();
    if (_spare) {
      FreeChunk(std::exchange(_spare, nullptr));
    }
  }

  void Adopt(ArenaAllocator&& other) noexcept {
    SDB_ASSERT(this != &other && _account == other._account);
    if (other._head) {
      other._head->used = static_cast<size_t>(other._pos - Data(other._head));
      if (!_head) {
        _head = std::exchange(other._head, nullptr);
        _pos = other._pos;
        _end = other._end;
      } else {
        auto* tail = other._head;
        while (tail->prev) {
          tail = tail->prev;
        }
        tail->prev = _head->prev;
        _head->prev = std::exchange(other._head, nullptr);
      }
      other._pos = nullptr;
      other._end = nullptr;
      _allocated += other._allocated;
    }
    other.Release();
  }

  TrackedAllocator<> Account() const noexcept {
    return TrackedAllocator<>{_account};
  }

  size_t SizeInBytes() const noexcept {
    if (!_head) {
      return 0;
    }
    auto total = static_cast<size_t>(_pos - Data(_head));
    for (const auto* chunk = _head->prev; chunk; chunk = chunk->prev) {
      total += chunk->used;
    }
    return total;
  }

  size_t AllocationSize() const noexcept { return _allocated; }

 private:
  struct alignas(16) Chunk {
    Chunk* prev;
    size_t size;
    size_t used;
  };

  static byte_type* Data(const Chunk* chunk) noexcept {
    return reinterpret_cast<byte_type*>(const_cast<Chunk*>(chunk) + 1);
  }

  Chunk* TakeChunk(size_t size) {
    if (auto* chunk = std::exchange(_spare, nullptr)) {
      ASAN_UNPOISON_MEMORY_REGION(chunk + 1, chunk->size - sizeof(Chunk));
      if (chunk->size >= size) {
        return chunk;
      }
      FreeChunk(chunk);
    }
    return ::new (_account.allocate(size))
      Chunk{.prev = nullptr, .size = size, .used = 0};
  }

  void FreeChunk(Chunk* chunk) noexcept {
    _account.deallocate(reinterpret_cast<byte_type*>(chunk), chunk->size);
  }

  void Promote(Chunk* chunk) noexcept {
    SDB_ASSERT(chunk == _head->prev);
    auto* pos = Data(chunk) + chunk->used;
    auto* end = reinterpret_cast<byte_type*>(chunk) + chunk->size;
    if (end - pos <= _end - _pos) {
      return;
    }
    _head->used = static_cast<size_t>(_pos - Data(_head));
    _head->prev = std::exchange(chunk->prev, _head);
    _head = chunk;
    _pos = pos;
    _end = end;
    _next = std::max(_next, std::min(2 * chunk->size, _chunks.largest));
  }

  byte_type* AddChunk(size_t bytes, size_t alignment) {
    auto* chunk =
      TakeChunk(std::max(sizeof(Chunk) + bytes + alignment - 1, _next));
    void* p = Data(chunk);
    auto space = chunk->size - sizeof(Chunk);
    p = std::align(alignment, bytes, p, space);
    SDB_ASSERT(p);
    _allocated += chunk->size;
    auto* data = static_cast<byte_type*>(p);
    auto* used = data + bytes;
    auto* end = reinterpret_cast<byte_type*>(chunk) + chunk->size;
    if (_head && end - used <= _end - _pos) {
      chunk->used = static_cast<size_t>(used - Data(chunk));
      chunk->prev = _head->prev;
      _head->prev = chunk;
      return data;
    }
    if (_head) {
      _head->used = static_cast<size_t>(_pos - Data(_head));
    }
    chunk->prev = _head;
    _head = chunk;
    _pos = used;
    _end = end;
    _next = std::min(2 * chunk->size, _chunks.largest);
    return data;
  }

  TrackedAllocator<byte_type> _account;
  Chunk* _head = nullptr;
  Chunk* _spare = nullptr;
  byte_type* _pos = nullptr;
  byte_type* _end = nullptr;
  size_t _next;
  size_t _allocated = 0;
  ArenaChunks _chunks;
};

// NOLINTBEGIN
template<typename T>
struct ArenaDelete {
  constexpr ArenaDelete() noexcept = default;

  template<typename U>
  ArenaDelete(ArenaDelete<U>) noexcept {
    static_assert(std::is_convertible_v<U*, T*>);
    static_assert(std::is_same_v<std::remove_cv_t<T>, std::remove_cv_t<U>> ||
                  std::has_virtual_destructor_v<T>);
  }

  void operator()(T* p) const noexcept { std::destroy_at(p); }
};
// NOLINTEND

template<typename T>
using ArenaUniquePtr = std::unique_ptr<T, ArenaDelete<T>>;

template<typename T, typename... Args>
[[nodiscard]] ArenaUniquePtr<T> MakeArenaUnique(ArenaAllocator& arena,
                                                Args&&... args) {
  return ArenaUniquePtr<T>{::new (arena.Allocate<T>(1))
                             T{std::forward<Args>(args)...}};
}

template<typename T, typename... Args>
T* ArenaNew(ArenaAllocator& arena, Args&&... args) {
  static_assert(std::is_trivially_destructible_v<T>);
  return ::new (arena.Allocate<T>(1)) T{std::forward<Args>(args)...};
}

// NOLINTBEGIN
template<typename T, bool kGivesBack = true>
class ArenaStlAllocator {
 public:
  using value_type = T;
  using propagate_on_container_copy_assignment = std::true_type;
  using propagate_on_container_move_assignment = std::true_type;
  using propagate_on_container_swap = std::true_type;
  using is_always_equal = std::false_type;

  template<typename U>
  struct rebind {
    using other = ArenaStlAllocator<U, kGivesBack>;
  };

  ArenaStlAllocator(ArenaAllocator& arena) noexcept : _arena{&arena} {}

  template<typename U>
  ArenaStlAllocator(const ArenaStlAllocator<U, kGivesBack>& other) noexcept
    : _arena{&other.Arena()} {}

  T* allocate(size_t n) { return _arena->Allocate<T>(n); }

  void deallocate(T* p, size_t n) noexcept {
    if constexpr (kGivesBack) {
      _arena->Shrink(p, n * sizeof(T), 0);
    }
  }

  ArenaAllocator& Arena() const noexcept { return *_arena; }

  template<typename U>
  bool operator==(
    const ArenaStlAllocator<U, kGivesBack>& other) const noexcept {
    return _arena == &other.Arena();
  }

 private:
  ArenaAllocator* _arena;
};
// NOLINTEND

template<typename T>
using ArenaVector = std::vector<T, ArenaStlAllocator<T>>;

template<typename T>
using SharedArenaVector = std::vector<T, ArenaStlAllocator<T, false>>;

template<typename T>
class ArenaAppender {
  static_assert(std::is_trivially_copyable_v<T>);

 public:
  explicit ArenaAppender(ArenaAllocator& arena) noexcept : _arena{&arena} {}

  template<typename... Args>
  T& emplace_back(Args&&... args) {
    if (_size == _capacity) {
      Grow();
    }
    auto* value = std::construct_at(_data + _size, std::forward<Args>(args)...);
    ++_size;
    return *value;
  }

  void push_back(const T& value) { emplace_back(value); }

  size_t size() const noexcept { return _size; }
  bool empty() const noexcept { return _size == 0; }

  T& back() noexcept {
    SDB_ASSERT(_size != 0);
    return _data[_size - 1];
  }

  std::span<T> View() const noexcept { return {_data, _size}; }

  void clear() noexcept { _size = 0; }

  void reserve(size_t capacity) {
    if (capacity <= _capacity) {
      return;
    }
    _data = reinterpret_cast<T*>(_arena->Reallocate(
      _data, _capacity * sizeof(T), capacity * sizeof(T), alignof(T)));
    _capacity = capacity;
  }

  std::span<T> Finish() noexcept {
    if (_data) {
      _arena->Shrink(_data, _capacity * sizeof(T), _size * sizeof(T));
    }
    _capacity = 0;
    return {std::exchange(_data, nullptr), std::exchange(_size, 0)};
  }

 private:
  void Grow() { reserve(std::max(2 * _capacity, size_t{8})); }

  T* _data = nullptr;
  size_t _size = 0;
  size_t _capacity = 0;
  ArenaAllocator* _arena;
};

template<typename K, typename V, typename Hash = absl::Hash<K>,
         typename Eq = std::equal_to<K>>
using ArenaFlatHashMap =
  containers::FlatHashMap<K, V, Hash, Eq,
                          ArenaStlAllocator<std::pair<const K, V>>>;

template<typename K, typename V, typename Hash = absl::Hash<K>,
         typename Eq = std::equal_to<K>>
using ArenaNodeHashMap =
  containers::NodeHashMap<K, V, Hash, Eq,
                          ArenaStlAllocator<std::pair<const K, V>>>;

template<typename T, typename Hash = absl::Hash<T>,
         typename Eq = std::equal_to<T>>
using ArenaFlatHashSet =
  containers::FlatHashSet<T, Hash, Eq, ArenaStlAllocator<T>>;

inline duckdb::string_t ArenaString(ArenaAllocator& arena,
                                    std::string_view value) {
  if (value.size() <= duckdb::string_t::INLINE_LENGTH) {
    return duckdb::string_t{value};
  }
  auto* data = arena.Allocate<char>(value.size());
  std::memcpy(data, value.data(), value.size());
  return duckdb::string_t{std::string_view{data, value.size()}};
}

inline duckdb::string_t ArenaString(ArenaAllocator& arena, bytes_view value) {
  return ArenaString(arena, ViewCast<char>(value));
}

inline void ForgetString(ArenaAllocator& arena,
                         const duckdb::string_t& value) noexcept {
  if (!value.IsInlined()) {
    arena.Shrink(value.GetData(), value.GetSize(), 0);
  }
}

template<typename Map, typename Key, typename... Args>
auto EmplaceString(Map& map, ArenaAllocator& arena, Key key, Args&&... args) {
  const auto stored = ArenaString(arena, key);
  auto result = map.try_emplace(stored, std::forward<Args>(args)...);
  if (!result.second) {
    ForgetString(arena, stored);
  }
  return result;
}

}  // namespace irs
