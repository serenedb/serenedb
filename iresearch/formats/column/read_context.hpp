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

#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/formats/column/block_manager.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/io/files/memory_mapped_file.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class SegmentReader;

bool StreamsFrames(const duckdb::LogicalType& type);

class ReadContext final : public BlockManager {
 public:
  ReadContext();
  explicit ReadContext(const SegmentReader& reader, bool random_access = false);
  explicit ReadContext(const duckdb::InputFile* file);
  ~ReadContext() final;

  ReadContext(const ReadContext&) = delete;
  ReadContext& operator=(const ReadContext&) = delete;
  ReadContext(ReadContext&&) = delete;
  ReadContext& operator=(ReadContext&&) = delete;

  void Reset(const SegmentReader& reader);

  const duckdb::InputFile* File() const noexcept { return _in.File().get(); }
  bool RandomAccess() const noexcept { return _random_access; }
  bool ReadAhead() const noexcept { return _read_ahead; }
  void SetReadAhead(bool read_ahead) noexcept { _read_ahead = read_ahead; }
  bool MergeRead() const noexcept { return _merge_read; }
  void SetMergeRead(bool merge_read) noexcept { _merge_read = merge_read; }
  const duckdb::GlobalObjectCache::Handle& Cache() const noexcept {
    return _cache;
  }
  void SetCache(duckdb::GlobalObjectCache::Handle cache) noexcept {
    _cache = std::move(cache);
  }
  bool Streams() const noexcept { return _merge_read && _streams; }
  void SetStreams(bool streams) noexcept { _streams = streams; }

  duckdb::Vector Strings();

  uint32_t StringSize(duckdb::block_id_t block);
  duckdb::string_t ReadString(duckdb::Vector& result, duckdb::block_id_t block,
                              int32_t offset);

  duckdb::const_data_ptr_t TryReadStable(duckdb::idx_t position,
                                         duckdb::idx_t size);
  void Read(duckdb::idx_t position, duckdb::data_ptr_t target,
            duckdb::idx_t size);

  using FirstTouches = containers::FlatHashSet<const std::atomic<bool>*>;

  void PairScans(field_id column) { _pairs[column].clear(); }
  FirstTouches* PairedTouches(field_id column) noexcept {
    const auto pair = _pairs.find(column);
    return pair == _pairs.end() ? nullptr : &pair->second;
  }

  struct CacheSlot {
    uint64_t cache_id = 0;
    uint64_t file_offset = 0;
    std::atomic<bool>* touched = nullptr;
    std::atomic<bool>* read = nullptr;
    std::atomic<uint64_t>* read_texts = nullptr;
    FirstTouches* paired_touches = nullptr;
    duckdb::GlobalObjectCache::Handle cache;
    bool streams = false;
  };

  std::shared_ptr<duckdb::BlockHandle> RegisterColBlock(uint64_t offset,
                                                        uint64_t size);

  std::unique_ptr<duckdb::Block> CreateBlock(
    duckdb::block_id_t block_id, duckdb::FileBuffer* source_buffer) final;

  void Read(duckdb::QueryContext context, duckdb::Block& block) final;
  void ReadBlocks(duckdb::QueryContext context, duckdb::FileBuffer& buffer,
                  duckdb::block_id_t start_block,
                  duckdb::idx_t block_count) final;

 private:
  void ResetFile(const duckdb::InputFile* file);
  bool Maps(uint64_t offset, uint64_t size) const noexcept;
  bool Wraps(uint64_t offset, uint64_t size) const noexcept;

  duckdb::InputFileReader _in;
  duckdb::MemoryMappedFile* _mapping = nullptr;
  containers::FlatHashMap<uint64_t, uint64_t> _sizes;
  containers::NodeHashMap<field_id, FirstTouches> _pairs;
  bool _random_access = false;
  bool _read_ahead = true;
  bool _merge_read = false;
  bool _streams = false;
  duckdb::GlobalObjectCache::Handle _cache;
  std::optional<duckdb::VectorCache> _strings;
};

std::shared_ptr<ReadContext> MergeReadContext(
  const SegmentReader& reader, const duckdb::GlobalObjectCache::Scope* cache,
  bool streams = false);

inline bool Touched(const ReadContext::CacheSlot& slot,
                    const std::atomic<bool>& mark) noexcept {
  return mark.load(std::memory_order_relaxed) &&
         !(slot.paired_touches && slot.paired_touches->contains(&mark));
}

inline bool Touched(const ReadContext::CacheSlot& slot) noexcept {
  return Touched(slot, *slot.touched);
}

inline bool FirstTouch(const ReadContext::CacheSlot& slot,
                       std::atomic<bool>& mark) {
  if (mark.load(std::memory_order_relaxed) ||
      mark.exchange(true, std::memory_order_relaxed)) {
    return false;
  }
  if (slot.paired_touches) {
    slot.paired_touches->insert(&mark);
  }
  return true;
}

inline bool SecondTouch(const ReadContext::CacheSlot& slot) {
  return !FirstTouch(slot, *slot.touched) && Touched(slot);
}

inline bool ReadBefore(const ReadContext::CacheSlot& slot, uint64_t bytes) {
  if (FirstTouch(slot, *slot.read)) {
    slot.read_texts->fetch_add(bytes, std::memory_order_relaxed);
    duckdb::GlobalObjectCache::Get().AddReadTexts(bytes);
    return false;
  }
  return Touched(slot, *slot.read);
}

}  // namespace irs
