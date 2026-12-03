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

#include "iresearch/analysis/text/dict/stem_cache.hpp"

#include <absl/cleanup/cleanup.h>
#include <libstemmer.h>

#include <cstring>
#include <utility>

namespace irs::analysis::dict {

std::optional<std::string_view> StemUncached(sb_stemmer* stemmer,
                                             std::string_view word) {
  static_assert(sizeof(sb_symbol) == sizeof(char));
  const auto* value =
    sb_stemmer_stem(stemmer, reinterpret_cast<const sb_symbol*>(word.data()),
                    static_cast<int>(word.size()));
  if (!value) {
    return std::nullopt;
  }
  return std::string_view{reinterpret_cast<const char*>(value),
                          static_cast<size_t>(sb_stemmer_length(stemmer))};
}

duckdb::string_t StemCache::Store(duckdb::ArenaAllocator& arena,
                                  std::string_view value) {
  if (value.size() <= duckdb::string_t::INLINE_LENGTH) {
    return duckdb::string_t{value};
  }
  auto* data = arena.Allocate(value.size());
  std::memcpy(data, value.data(), value.size());
  return duckdb::string_t{
    std::string_view{reinterpret_cast<const char*>(data), value.size()}};
}

void StemCache::Compact() {
  duckdb::ArenaAllocator survivors{_allocator};
  absl::Cleanup forget = [&] {
    _stems.Clear();
    _arena.Destroy();
  };
  _stems.RekeyLong([&](const duckdb::string_t& word) {
    return Store(survivors, word.AsView());
  });
  _stems.ForEachMapped(
    [&](duckdb::string_t& stem) { stem = Store(survivors, stem.AsView()); });
  std::move(forget).Cancel();
  _arena.Destroy();
  survivors.Move(_arena);
}

const duckdb::string_t& StemCache::Insert(const duckdb::string_t& word,
                                          std::string_view stem) {
  if (_stems.Size() == kMaxEntries) {
    _stems.EraseHalf();
    Compact();
  }
  const auto stored = Store(_arena, stem);
  auto& entry =
    detail::TableOf(word.AsView()) == detail::kTableOf<std::string_view>
      ? _stems[Store(_arena, word.AsView())]
      : _stems[word];
  entry = stored;
  return entry;
}

std::optional<std::string_view> StemCache::Stem(sb_stemmer* stemmer,
                                                const duckdb::string_t& word) {
  if (const auto* stem = Find(word)) {
    return stem->AsView();
  }
  const auto stemmed = StemUncached(stemmer, word.AsView());
  if (!stemmed) {
    return std::nullopt;
  }
  const auto& entry = Insert(word, *stemmed);
  return entry.AsView();
}

}  // namespace irs::analysis::dict
