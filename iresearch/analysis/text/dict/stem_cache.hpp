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

#include <duckdb/common/types/string_type.hpp>
#include <duckdb/storage/arena_allocator.hpp>
#include <optional>
#include <string_view>

#include "iresearch/analysis/text/dict/string_table.hpp"
#include "iresearch/utils/containers/tracked_hash.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/tracked.hpp"

struct sb_stemmer;

namespace irs::analysis::dict {
namespace detail {

template<typename K, typename V>
struct StemTableOf {
  using Type = containers::TrackedFlatHashMap<K, V>;
};

template<typename V>
struct StemTableOf<duckdb::string_t, V> {
  using Type = containers::TrackedFlatHashMap<duckdb::string_t, V,
                                              StringKeyHash, StringKeyEq>;
};

template<typename K, typename V>
using StemTable = typename StemTableOf<K, V>::Type;

}  // namespace detail

class StemCache {
 public:
  explicit StemCache(TrackedAllocator<> alloc)
    : _stems{alloc}, _allocator{DuckAllocator(alloc)} {}

  IRS_FORCE_INLINE const duckdb::string_t* Find(
    const duckdb::string_t& word) const noexcept {
    return _stems.Find(word);
  }

  const duckdb::string_t& Insert(const duckdb::string_t& word,
                                 std::string_view stem);

  std::optional<std::string_view> Stem(sb_stemmer* stemmer,
                                       const duckdb::string_t& word);

  size_t MemoryBytes() const noexcept {
    return _stems.MemoryBytes() + _arena.AllocationSize();
  }

 private:
  static constexpr size_t kMaxEntries = size_t{1} << 16;

  static duckdb::string_t Store(duckdb::ArenaAllocator& arena,
                                std::string_view value);
  void Compact();

  StringMap<duckdb::string_t, duckdb::string_t, detail::StemTable> _stems;
  duckdb::Allocator _allocator;
  duckdb::ArenaAllocator _arena{_allocator};
};

std::optional<std::string_view> StemUncached(sb_stemmer* stemmer,
                                             std::string_view word);

}  // namespace irs::analysis::dict
