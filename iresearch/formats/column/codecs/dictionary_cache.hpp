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
#include <duckdb/common/optional_idx.hpp>
#include <duckdb/common/vector/dictionary_vector.hpp>
#include <duckdb/storage/object_cache.hpp>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/default_init_allocator.hpp"

namespace irs::codecs {

class DecodedDictionary final : public duckdb::ObjectCacheEntry {
 public:
  static std::string ObjectType() { return "col-dict"; }

  DecodedDictionary(duckdb::buffer_ptr<duckdb::DictionaryEntry> dictionary,
                    uint64_t bytes, std::string_view heap = {}) noexcept
    : _dictionary{std::move(dictionary)}, _bytes{bytes}, _heap{heap} {}

  std::string GetObjectType() final { return ObjectType(); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return _bytes; }

  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Dictionary()
    const noexcept {
    return _dictionary;
  }

  std::string_view Heap() const noexcept { return _heap; }

 private:
  duckdb::buffer_ptr<duckdb::DictionaryEntry> _dictionary;
  uint64_t _bytes;
  std::string_view _heap;
};

class DecodedArray final : public duckdb::ObjectCacheEntry {
 public:
  static std::string ObjectType() { return "col-array"; }

  DecodedArray(duckdb::buffer_ptr<duckdb::DictionaryEntry> array,
               uint64_t bytes) noexcept
    : _array{std::move(array)}, _bytes{bytes} {}

  std::string GetObjectType() final { return ObjectType(); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return _bytes; }

  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Array() const noexcept {
    return _array;
  }

 private:
  duckdb::buffer_ptr<duckdb::DictionaryEntry> _array;
  uint64_t _bytes;
};

class DecodedFrame final : public duckdb::ObjectCacheEntry {
 public:
  static std::string ObjectType() { return "col-frame"; }

  explicit DecodedFrame(ScratchVector<uint8_t> bytes) noexcept
    : _bytes{std::move(bytes)} {}

  std::string GetObjectType() final { return ObjectType(); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final {
    return _bytes.size();
  }

  std::span<const uint8_t> Bytes() const noexcept { return _bytes; }

 private:
  ScratchVector<uint8_t> _bytes;
};

template<typename Entry, typename... Suffix>
std::string SegmentCacheKey(uint64_t scope, size_t block,
                            const Suffix&... suffix) {
  return absl::StrCat(Entry::ObjectType(), ":", scope, ":", block, suffix...);
}

inline void FrameCacheKey(std::string_view segment, uint32_t frame,
                          std::string& key) {
  key.assign(segment);
  absl::StrAppend(&key, "#", frame);
}

}  // namespace irs::codecs
