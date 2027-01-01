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
#include <utility>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/pool_reservation.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/buffer.hpp"
#include "iresearch/vector/dictionary.hpp"

namespace duckdb {

class CachedTexts : public ObjectCacheEntry {
 public:
  explicit CachedTexts(std::shared_ptr<DictionaryEntry> dictionary)
    : dictionary(std::move(dictionary)) {}

  const std::shared_ptr<DictionaryEntry>& Dictionary() const {
    return dictionary;
  }
  hash_t* Hashes();
  idx_t SizeWithHashes() const {
    return GetEstimatedCacheMemory() + dictionary->data.size() * sizeof(hash_t);
  }

  std::atomic<idx_t> holders{0};

 private:
  const std::shared_ptr<DictionaryEntry> dictionary;
  BufferPoolReservation reservation{&BufferPool::Get().Root(),
                                    MemoryTag::OBJECT_CACHE};
  std::unique_ptr<hash_t[]> hashes;
  std::atomic<hash_t*> kept{nullptr};
  std::atomic<bool> keeps{false};
};

class CachedTextsHolder final : public VectorBufferHolder {
 public:
  explicit CachedTextsHolder(const std::shared_ptr<CachedTexts>& texts)
    : VectorBufferHolder(texts->Dictionary()->data.GetBufferRef()),
      texts(texts) {}

  bool CertifiesImmutablePayloads() const final { return true; }
  std::shared_ptr<CachedTexts> GetCachedTexts() const final {
    return texts.lock();
  }

 private:
  const std::weak_ptr<CachedTexts> texts;
};

}  // namespace duckdb
