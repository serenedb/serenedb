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

#include <absl/strings/str_cat.h>

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/dictionary.hpp"

namespace irs::codecs {

class DecodedDictionary final : public duckdb::ObjectCacheEntry {
 public:
  DecodedDictionary(std::shared_ptr<duckdb::DictionaryEntry> dictionary,
                    uint64_t bytes, char* heap) noexcept
    : _dictionary{std::move(dictionary)}, _bytes{bytes}, _heap{heap} {}

  duckdb::idx_t GetEstimatedCacheMemory() const final { return _bytes; }

  const std::shared_ptr<duckdb::DictionaryEntry>& Dictionary() const noexcept {
    return _dictionary;
  }

  char* Heap() const noexcept { return _heap; }

 private:
  std::shared_ptr<duckdb::DictionaryEntry> _dictionary;
  uint64_t _bytes;
  char* _heap;
};

class DecodedDictionaryHolder final : public duckdb::VectorBufferHolder {
 public:
  explicit DecodedDictionaryHolder(
    const std::shared_ptr<DecodedDictionary>& decoded)
    : VectorBufferHolder{decoded->Dictionary()->data.GetBufferRef()},
      _decoded{decoded} {}

  bool CertifiesImmutablePayloads() const final { return true; }
  std::shared_ptr<duckdb::ObjectCacheEntry> GetCacheEntry() const final {
    return _decoded.lock();
  }

 private:
  const std::weak_ptr<DecodedDictionary> _decoded;
};

class DecodedFrame final : public duckdb::ObjectCacheEntry {
 public:
  explicit DecodedFrame(ScratchVector<uint8_t> bytes) noexcept
    : _bytes{std::move(bytes)} {}

  duckdb::idx_t GetEstimatedCacheMemory() const final { return _bytes.size(); }

  std::span<const uint8_t> Bytes() const noexcept { return _bytes; }

 private:
  ScratchVector<uint8_t> _bytes;
};

inline std::string SegmentCacheKey(uint64_t scope, size_t block) {
  return absl::StrCat(scope, ":", block);
}

inline void FrameCacheKey(std::string_view segment, uint32_t frame,
                          std::string& key) {
  key.assign(segment);
  absl::StrAppend(&key, "#", frame);
}

}  // namespace irs::codecs
