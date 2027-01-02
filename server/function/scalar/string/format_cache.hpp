////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

template<typename Format>
class FormatCache {
 public:
  struct Found {
    Format* format = nullptr;
    bool is_kept = false;
  };

  class Chunk {
   public:
    explicit Chunk(FormatCache& cache) : _cache{cache} {}

    Found Get(const duckdb::string_t& text) {
      const uint64_t hash = absl::HashOf(text);
      auto& recent = _recent[hash % _recent.size()];
      if (!recent.format || recent.text != text) [[unlikely]] {
        const auto found = _cache.Find(text.AsView(), hash);
        if (!found.is_kept) {
          return found;
        }
        recent = {text, found.format};
      }
      return {recent.format, true};
    }

   private:
    struct Recent {
      duckdb::string_t text;
      Format* format = nullptr;
    };

    FormatCache& _cache;
    std::array<Recent, 64> _recent{};
  };

  Chunk StartChunk() {
    if (_seen.size() >= kMaxSeen) {
      _seen.erase(_seen.begin(), _seen.end());
    }
    return Chunk{*this};
  }

 private:
  static constexpr size_t kMaxSeen = 2048;

  struct Kept {
    explicit Kept(std::string_view text) : text{text}, format{text} {}

    std::string text;
    Format format;
  };

  IRS_NO_INLINE Found Find(std::string_view text, uint64_t hash) {
    const auto [seen, is_new] = _seen.try_emplace(hash);
    auto& kept = seen->second;
    if (!is_new && !kept) {
      kept = std::make_unique<Kept>(text);
    }
    if (is_new || kept->text != text) {
      return {&_newest.emplace(text), false};
    }
    return {&kept->format, true};
  }

  std::optional<Format> _newest;
  containers::FlatHashMap<uint64_t, std::unique_ptr<Kept>> _seen;
};

}  // namespace irs
