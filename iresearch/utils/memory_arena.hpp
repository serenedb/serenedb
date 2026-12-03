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
#include <duckdb/common/types/string_type.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ChunkPool {
 public:
  struct alignas(16) Chunk {
    Chunk* prev;
    size_t size;
    size_t used;
  };

  static constexpr size_t kMaxChunk = size_t{16} << 20;
  static constexpr size_t kMaxFree = 4;

  explicit ChunkPool(MemoryBudget& parent = gRootBudget,
                     size_t keep = kMaxChunk)
    : _budget{parent}, _keep{keep} {}
  explicit ChunkPool(TrackedAllocator<> same_account, size_t keep = kMaxChunk)
    : _budget{same_account}, _keep{keep} {}

  ChunkPool(ChunkPool&& other) noexcept
    : _budget{std::move(other._budget)},
      _free{std::exchange(other._free, nullptr)},
      _free_count{std::exchange(other._free_count, 0)},
      _keep{other._keep} {}

  ChunkPool& operator=(ChunkPool&& other) noexcept {
    if (this != &other) {
      ReleaseFree();
      _budget = std::move(other._budget);
      _free = std::exchange(other._free, nullptr);
      _free_count = std::exchange(other._free_count, 0);
      _keep = other._keep;
    }
    return *this;
  }

  ~ChunkPool() { ReleaseFree(); }

  Chunk* Take(size_t size) {
    if (_free && _free->size >= size) {
      --_free_count;
      auto* chunk = std::exchange(_free, _free->prev);
      ASAN_UNPOISON_MEMORY_REGION(chunk + 1, chunk->size - sizeof(Chunk));
      return chunk;
    }
    return ::new (TrackedAllocator<byte_type>{_budget}.allocate(size))
      Chunk{.prev = nullptr, .size = size, .used = 0};
  }

  void Give(Chunk* chunks) noexcept {
    Chunk* kept = nullptr;
    while (chunks) {
      auto* chunk = std::exchange(chunks, chunks->prev);
      if (chunk->size > _keep) {
        Release(chunk);
        continue;
      }
      if (kept && kept->size >= chunk->size) {
        Release(chunk);
        continue;
      }
      if (kept) {
        Release(kept);
      }
      kept = chunk;
    }
    if (kept) {
      Keep(kept);
    }
  }

  TrackedAllocator<> Account() noexcept { return TrackedAllocator<>{_budget}; }

 private:
  void Keep(Chunk* chunk) noexcept {
    ASAN_POISON_MEMORY_REGION(chunk + 1, chunk->size - sizeof(Chunk));
    auto** at = &_free;
    while (*at && (*at)->size > chunk->size) {
      at = &(*at)->prev;
    }
    chunk->prev = *at;
    *at = chunk;
    if (++_free_count <= kMaxFree) {
      return;
    }
    auto** last = &_free;
    while ((*last)->prev) {
      last = &(*last)->prev;
    }
    Release(std::exchange(*last, nullptr));
    --_free_count;
  }

  void Release(Chunk* chunk) noexcept {
    TrackedAllocator<byte_type>{_budget}.deallocate(
      reinterpret_cast<byte_type*>(chunk), chunk->size);
  }

  void ReleaseFree() noexcept {
    while (_free) {
      Release(std::exchange(_free, _free->prev));
    }
    _free_count = 0;
  }

  LocalBudget _budget;
  Chunk* _free = nullptr;
  size_t _free_count = 0;
  size_t _keep;
};

class MemoryArena {
 public:
  explicit MemoryArena(ChunkPool& pool) noexcept : _pool{&pool} {}

  MemoryArena(const MemoryArena&) = delete;
  MemoryArena& operator=(const MemoryArena&) = delete;

  ~MemoryArena() { Rewind(); }

 protected:
  MemoryArena(MemoryArena&& other, ChunkPool& pool) noexcept : _pool{&pool} {
    Adopt(other);
  }

  void Adopt(MemoryArena& other) noexcept {
    SDB_ASSERT(!_head && !_destructors);
    _head = std::exchange(other._head, nullptr);
    _pos = std::exchange(other._pos, nullptr);
    _end = std::exchange(other._end, nullptr);
    _next = std::exchange(other._next, kFirstChunk);
    _destructors = std::exchange(other._destructors, nullptr);
  }

 public:
  void* Allocate(size_t bytes) {
    if (bytes > static_cast<size_t>(_end - _pos)) [[unlikely]] {
      return AddChunk(bytes, 1);
    }
    return std::exchange(_pos, _pos + bytes);
  }

  void* AllocateAligned(size_t bytes, size_t alignment) {
    SDB_ASSERT(std::has_single_bit(alignment));
    if (bytes == 0) {
      return nullptr;
    }
    void* p = _pos;
    auto space = static_cast<size_t>(_end - _pos);
    if (!std::align(alignment, bytes, p, space)) [[unlikely]] {
      return AddChunk(bytes, alignment);
    }
    _pos = static_cast<byte_type*>(p) + bytes;
    return p;
  }

  template<typename T>
  T* Allocate(size_t count) {
    if constexpr (alignof(T) == 1) {
      return static_cast<T*>(Allocate(count * sizeof(T)));
    } else {
      return static_cast<T*>(AllocateAligned(count * sizeof(T), alignof(T)));
    }
  }

  void* Reallocate(void* p, size_t old_bytes, size_t bytes, size_t alignment) {
    auto* data = static_cast<byte_type*>(p);
    if (data && data + old_bytes == _pos &&
        bytes <= old_bytes + static_cast<size_t>(_end - _pos)) {
      _pos = data + bytes;
      return p;
    }
    if (bytes <= old_bytes) {
      return p;
    }
    auto* moved = AllocateAligned(bytes, alignment);
    if (old_bytes != 0) {
      std::memcpy(moved, p, old_bytes);
    }
    return moved;
  }

  void Shrink(const void* p, size_t old_bytes, size_t bytes) noexcept {
    SDB_ASSERT(bytes <= old_bytes);
    const auto* data = static_cast<const byte_type*>(p);
    if (data + old_bytes == _pos) {
      _pos -= old_bytes - bytes;
    }
  }

  template<typename Base, typename Derived = Base, typename... Args>
  Base* Make(Args&&... args) {
    static_assert(std::is_convertible_v<Derived*, Base*>);
    if constexpr (std::is_trivially_destructible_v<Derived>) {
      return ::new (AllocateAligned(sizeof(Derived), alignof(Derived)))
        Derived{std::forward<Args>(args)...};
    } else {
      auto* destructor = Allocate<Destructor>(1);
      auto* object = ::new (AllocateAligned(sizeof(Derived), alignof(Derived)))
        Derived{std::forward<Args>(args)...};
      ::new (destructor) Destructor{
        .destroy =
          [](void* p) noexcept { std::destroy_at(static_cast<Derived*>(p)); },
        .object = object,
        .next = _destructors,
      };
      _destructors = destructor;
      return object;
    }
  }

  duckdb::string_t String(std::string_view value) {
    if (value.size() <= duckdb::string_t::INLINE_LENGTH) {
      return duckdb::string_t{value};
    }
    auto* data = static_cast<char*>(Allocate(value.size()));
    std::memcpy(data, value.data(), value.size());
    return duckdb::string_t{std::string_view{data, value.size()}};
  }

  duckdb::string_t String(bytes_view value) {
    return String(ViewCast<char>(value));
  }

  void Forget(const duckdb::string_t& value) noexcept {
    if (!value.IsInlined()) {
      Shrink(value.GetData(), value.GetSize(), 0);
    }
  }

  MemoryArena Local() noexcept { return MemoryArena{*_pool}; }

  void Rewind() noexcept {
    RunDestructors();
    _pool->Give(std::exchange(_head, nullptr));
    _pos = nullptr;
    _end = nullptr;
    _next = kFirstChunk;
  }

  TrackedAllocator<> Account() noexcept { return _pool->Account(); }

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

  size_t AllocationSize() const noexcept {
    size_t total = 0;
    for (const auto* chunk = _head; chunk; chunk = chunk->prev) {
      total += chunk->size;
    }
    return total;
  }

 private:
  using Chunk = ChunkPool::Chunk;

  static constexpr size_t kFirstChunk = size_t{4} << 10;

  struct Destructor {
    void (*destroy)(void*) noexcept;
    void* object;
    Destructor* next;
  };

  static byte_type* Data(const Chunk* chunk) noexcept {
    return reinterpret_cast<byte_type*>(const_cast<Chunk*>(chunk) + 1);
  }

  void* AddChunk(size_t bytes, size_t alignment) {
    auto* chunk =
      _pool->Take(std::max(sizeof(Chunk) + bytes + alignment - 1, _next));
    void* p = Data(chunk);
    auto space = chunk->size - sizeof(Chunk);
    p = std::align(alignment, bytes, p, space);
    SDB_ASSERT(p);
    auto* used = static_cast<byte_type*>(p) + bytes;
    auto* end = reinterpret_cast<byte_type*>(chunk) + chunk->size;
    if (_head && end - used <= _end - _pos) {
      chunk->used = static_cast<size_t>(used - Data(chunk));
      chunk->prev = _head->prev;
      _head->prev = chunk;
      return p;
    }
    if (_head) {
      _head->used = static_cast<size_t>(_pos - Data(_head));
    }
    chunk->prev = _head;
    _head = chunk;
    _pos = used;
    _end = end;
    _next = std::min(2 * chunk->size, ChunkPool::kMaxChunk);
    return p;
  }

  void RunDestructors() noexcept {
    for (auto* d = std::exchange(_destructors, nullptr); d; d = d->next) {
      d->destroy(d->object);
    }
  }

  ChunkPool* _pool;
  Chunk* _head = nullptr;
  byte_type* _pos = nullptr;
  byte_type* _end = nullptr;
  size_t _next = kFirstChunk;
  Destructor* _destructors = nullptr;
};

class OwnedArena : ChunkPool, public MemoryArena {
 public:
  OwnedArena() : OwnedArena{gRootBudget} {}
  explicit OwnedArena(MemoryBudget& parent, size_t keep = kMaxChunk)
    : ChunkPool{parent, keep}, MemoryArena{static_cast<ChunkPool&>(*this)} {}
  explicit OwnedArena(TrackedAllocator<> same_account, size_t keep = kMaxChunk)
    : ChunkPool{same_account, keep},
      MemoryArena{static_cast<ChunkPool&>(*this)} {}

  OwnedArena(OwnedArena&& other) noexcept
    : ChunkPool{static_cast<ChunkPool&&>(other)},
      MemoryArena{static_cast<MemoryArena&&>(other),
                  static_cast<ChunkPool&>(*this)} {}

  OwnedArena& operator=(OwnedArena&& other) noexcept {
    if (this != &other) {
      MemoryArena::Rewind();
      ChunkPool::operator=(static_cast<ChunkPool&&>(other));
      Adopt(other);
    }
    return *this;
  }

  using MemoryArena::Account;
};

// NOLINTBEGIN
template<typename T>
class ArenaStlAllocator {
 public:
  using value_type = T;
  using propagate_on_container_copy_assignment = std::true_type;
  using propagate_on_container_move_assignment = std::true_type;
  using propagate_on_container_swap = std::true_type;
  using is_always_equal = std::false_type;

  ArenaStlAllocator(MemoryArena& arena) noexcept : _arena{&arena} {}

  template<typename U>
  ArenaStlAllocator(const ArenaStlAllocator<U>& other) noexcept
    : _arena{&other.Arena()} {}

  T* allocate(size_t n) { return _arena->Allocate<T>(n); }

  void deallocate(T*, size_t) noexcept {}

  MemoryArena& Arena() const noexcept { return *_arena; }

  template<typename U>
  bool operator==(const ArenaStlAllocator<U>& other) const noexcept {
    return _arena == &other.Arena();
  }

 private:
  MemoryArena* _arena;
};
// NOLINTEND

template<typename T>
class ArenaAppender {
  static_assert(std::is_trivially_copyable_v<T>);

 public:
  explicit ArenaAppender(MemoryArena& arena) noexcept : _arena{&arena} {}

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

  std::span<T> Finish() noexcept {
    if (_data) {
      _arena->Shrink(_data, _capacity * sizeof(T), _size * sizeof(T));
    }
    _capacity = 0;
    return {std::exchange(_data, nullptr), std::exchange(_size, 0)};
  }

 private:
  void Grow() {
    const auto capacity = std::max(2 * _capacity, size_t{8});
    _data = static_cast<T*>(_arena->Reallocate(
      _data, _capacity * sizeof(T), capacity * sizeof(T), alignof(T)));
    _capacity = capacity;
  }

  T* _data = nullptr;
  size_t _size = 0;
  size_t _capacity = 0;
  MemoryArena* _arena;
};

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

template<typename K>
struct ArenaHashEq {
  using Hash = absl::Hash<K>;
  using Eq = std::equal_to<K>;
};

template<>
struct ArenaHashEq<duckdb::string_t> {
  using Hash = StringKeyHash;
  using Eq = StringKeyEq;
};

template<typename K, typename V, typename Hash = typename ArenaHashEq<K>::Hash,
         typename Eq = typename ArenaHashEq<K>::Eq>
using ArenaFlatHashMap =
  containers::FlatHashMap<K, V, Hash, Eq,
                          ArenaStlAllocator<std::pair<const K, V>>>;

template<typename K, typename V, typename Hash = typename ArenaHashEq<K>::Hash,
         typename Eq = typename ArenaHashEq<K>::Eq>
using ArenaNodeHashMap =
  containers::NodeHashMap<K, V, Hash, Eq,
                          ArenaStlAllocator<std::pair<const K, V>>>;

template<typename T, typename Hash = typename ArenaHashEq<T>::Hash,
         typename Eq = typename ArenaHashEq<T>::Eq>
using ArenaFlatHashSet =
  containers::FlatHashSet<T, Hash, Eq, ArenaStlAllocator<T>>;

template<typename Map, typename Key, typename... Args>
auto EmplaceString(Map& map, MemoryArena& arena, Key key, Args&&... args) {
  const auto stored = arena.String(key);
  auto result = map.try_emplace(stored, std::forward<Args>(args)...);
  if (!result.second) {
    arena.Forget(stored);
  }
  return result;
}

inline duckdb::Allocator& DuckAllocator(MemoryArena& arena) {
  struct Bridge {
    explicit Bridge(TrackedAllocator<> account)
      : allocator{DuckAllocator(account)} {}

    duckdb::Allocator allocator;
  };
  return arena.Make<Bridge>(arena.Account())->allocator;
}

}  // namespace irs
