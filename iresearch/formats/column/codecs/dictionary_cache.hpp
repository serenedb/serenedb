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

#include <cstddef>
#include <cstdint>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/optional_idx.hpp>
#include <iresearch/common/types/size.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/duckdb_engine.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::codecs {

inline duckdb::buffer_ptr<duckdb::DictionaryEntry> ScanDictionary(
  const duckdb::LogicalType& type, duckdb::idx_t size) {
  SDB_ASSERT(!type.IsNested());
  auto allocator = DuckDBEngine::TrackingAllocator();
  const duckdb::capacity_t capacity{size};
  const auto physical = type.InternalType();
  duckdb::buffer_ptr<duckdb::VectorBuffer> buffer;
  if (physical == duckdb::PhysicalType::VARCHAR) {
    buffer =
      duckdb::make_buffer<duckdb::VectorStringBuffer>(allocator, capacity);
  } else {
    buffer = duckdb::make_buffer<duckdb::StandardVectorBuffer>(
      allocator, capacity, duckdb::GetTypeIdSize(physical));
  }
  auto entry = duckdb::make_buffer<duckdb::DictionaryEntry>(
    duckdb::Vector{type, std::move(buffer)});
  duckdb::FlatVector::SetSize(entry->data, size);
  return entry;
}

class DecodedDictionary final : public duckdb::ObjectCacheEntry {
 public:
  static std::string ObjectType() { return "col-dict"; }

  DecodedDictionary(duckdb::buffer_ptr<duckdb::DictionaryEntry> dictionary,
                    uint64_t bytes) noexcept
    : _dictionary{std::move(dictionary)}, _bytes{bytes} {}

  std::string GetObjectType() final { return ObjectType(); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return _bytes; }
  bool CountsOwnMemory() const final { return true; }

  const duckdb::buffer_ptr<duckdb::DictionaryEntry>& Dictionary()
    const noexcept {
    return _dictionary;
  }

 private:
  duckdb::buffer_ptr<duckdb::DictionaryEntry> _dictionary;
  uint64_t _bytes;
};

class DecodedFrame final : public duckdb::ObjectCacheEntry {
 public:
  static std::string ObjectType() { return "col-frame"; }

  explicit DecodedFrame(size_t size)
    : _bytes{DuckDBEngine::TrackingAllocator(), size} {}

  std::string GetObjectType() final { return ObjectType(); }

  duckdb::optional_idx GetEstimatedCacheMemory() const final {
    return _bytes.GetSize();
  }
  bool CountsOwnMemory() const final { return true; }

  std::span<const uint8_t> Bytes() const noexcept {
    return {_bytes.get(), _bytes.GetSize()};
  }

  uint8_t* Data() noexcept { return _bytes.get(); }

 private:
  duckdb::AllocatedData _bytes;
};

template<typename Entry>
std::string SegmentCacheKey(uint64_t scope, size_t block) {
  return absl::StrCat(Entry::ObjectType(), ":", scope, ":", block);
}

inline void FrameCacheKey(std::string_view segment, uint32_t frame,
                          std::string& key) {
  key.assign(segment);
  absl::StrAppend(&key, "#", frame);
}

}  // namespace irs::codecs
