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

#include <absl/hash/stable_hash.h>

#include <algorithm>
#include <cstring>
#include <span>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/string/term_view.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace irs {

class TermDictionary : util::Noncopyable {
 public:
  struct HashedTerm {
    duckdb::string_t term;
    uint32_t hash;
  };

  static_assert(sizeof(duckdb::string_t) == 16);

  struct Ref {
    uint32_t id;
    uint32_t hash;
  };
  static_assert(sizeof(Ref) == 8);

  static constexpr size_t kBatch = 1024;

  explicit TermDictionary(duckdb::ArenaAllocator& arena)
    : _map{0, RefHashEq{&_entries}, RefHashEq{&_entries}}, _arena{&arena} {}

  uint32_t Insert(const duckdb::string_t& term) {
    return InsertHashed({term, TermHash(term)});
  }

  IRS_FORCE_INLINE void Insert(std::span<const duckdb::string_t> terms,
                               std::span<uint32_t> out_ids) {
    constexpr size_t kPrefetchAhead = 8;
    const auto n = terms.size();
    SDB_ASSERT(n <= kBatch);
    SDB_ASSERT(n <= out_ids.size());

    duckdb::hash_t hashes[kBatch];
    duckdb::VectorOperations::Hash(duckdb::PhysicalType::VARCHAR,
                                   duckdb::const_data_ptr_cast(terms.data()), n,
                                   hashes);
    const auto hashed = [&](size_t i) IRS_FORCE_INLINE {
      return HashedTerm{terms[i], static_cast<uint32_t>(hashes[i])};
    };
    for (size_t i = 0; i < n; ++i) [[likely]] {
      if (i + kPrefetchAhead < n) {
        _map.prefetch(hashed(i + kPrefetchAhead));
      }
      out_ids[i] = InsertHashed(hashed(i));
    }
  }

  std::span<const duckdb::string_t> Entries() const noexcept {
    return {_entries.data(), _entries.size()};
  }

  size_t Size() const noexcept { return _entries.size(); }

  void Reserve(size_t expected_terms) { _entries.reserve(expected_terms); }

  void ReserveMap(size_t expected_terms) { _map.reserve(expected_terms); }

  size_t Memory() const noexcept {
    return _entries.capacity() * sizeof(duckdb::string_t) +
           _map.capacity() * (sizeof(Ref) + 1);
  }

 private:
  struct RefHashEq {
    using is_transparent = void;

    size_t operator()(Ref ref) const noexcept { return TableHash(ref.hash); }
    size_t operator()(const HashedTerm& key) const noexcept {
      return TableHash(key.hash);
    }

    bool operator()(Ref lhs, Ref rhs) const noexcept {
      return lhs.id == rhs.id;
    }
    bool operator()(Ref lhs, const HashedTerm& rhs) const noexcept {
      return lhs.hash == rhs.hash && (*entries)[lhs.id] == rhs.term;
    }
    bool operator()(const HashedTerm& lhs, Ref rhs) const noexcept {
      return operator()(rhs, lhs);
    }

    const TrackedVector<duckdb::string_t>* entries;
  };

  static size_t TableHash(uint32_t hash) noexcept {
    return static_cast<size_t>(hash) << 32 | hash;
  }

  static uint32_t TermHash(const duckdb::string_t& term) noexcept {
    return static_cast<uint32_t>(absl::StableHash(term));
  }

  IRS_FORCE_INLINE uint32_t InsertHashed(const HashedTerm& key) {
    SDB_ASSERT(_map.size() == _entries.size());

    bool is_new = false;
    const auto it = _map.lazy_emplace(
      key, [&, id = static_cast<uint32_t>(_entries.size())](const auto& ctor) {
        ctor(Ref{id, key.hash});
        is_new = true;
      });

    if (!is_new) [[likely]] {
      return it->id;
    }

    try {
      _entries.emplace_back(Intern(key.term));
      return static_cast<uint32_t>(_entries.size() - 1);
    } catch (...) {
      _map.erase(it);
      throw;
    }
  }

  IRS_FORCE_INLINE duckdb::string_t Intern(const duckdb::string_t& term) {
    const auto size = term.GetSize();
    if (size <= duckdb::string_t::INLINE_LENGTH) {
      return term;
    }
    auto* mem = _arena->Allocate(size);
    std::memcpy(mem, term.GetData(), size);
    return duckdb::string_t{reinterpret_cast<const char*>(mem),
                            static_cast<uint32_t>(size)};
  }

  TrackedFlatHashSet<Ref, RefHashEq, RefHashEq> _map;
  TrackedVector<duckdb::string_t> _entries;
  duckdb::ArenaAllocator* _arena;
};

}  // namespace irs
