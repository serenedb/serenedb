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

void StemCache::Compact() {
  struct LongEntry {
    duckdb::string_t word;
    duckdb::string_t stem;
  };
  ArenaAllocator survivors{_arena.Account()};
  absl::Cleanup forget = [&] {
    _stems.Clear();
    _arena.Release();
  };
  ArenaAppender<LongEntry> long_words{survivors};
  _stems.ForEachLong(
    [&](const duckdb::string_t& word, const duckdb::string_t& stem) {
      long_words.push_back({ArenaString(survivors, word.AsView()),
                            ArenaString(survivors, stem.AsView())});
    });
  _stems.ClearLong();
  _stems.ForEachMapped([&](duckdb::string_t& stem) {
    stem = ArenaString(survivors, stem.AsView());
  });
  _arena.Release();
  _stems.ForEachMapped(
    [&](duckdb::string_t& stem) { stem = ArenaString(_arena, stem.AsView()); });
  for (const auto& [word, stem] : long_words.View()) {
    _stems[ArenaString(_arena, word.AsView())] =
      ArenaString(_arena, stem.AsView());
  }
  std::move(forget).Cancel();
}

const duckdb::string_t& StemCache::Insert(const duckdb::string_t& word,
                                          std::string_view stem) {
  if (_stems.Size() == kMaxEntries) {
    _stems.EraseHalf();
    Compact();
  }
  const auto stored = ArenaString(_arena, stem);
  const auto key = detail::TableOf(word.AsView()) == detail::kFixedClasses
                     ? ArenaString(_arena, word.AsView())
                     : word;
  auto& entry = _stems[key];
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
