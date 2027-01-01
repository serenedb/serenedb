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

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/buffer.hpp"
#include "iresearch/vector/dictionary.hpp"

namespace duckdb {

class CachedTexts : public ObjectCacheEntry {
 public:
  explicit CachedTexts(std::shared_ptr<DictionaryEntry> dictionary);

  const std::shared_ptr<DictionaryEntry>& Dictionary() const {
    return dictionary;
  }
  BufferHandle Hashes();
  void Hold();
  void Release();

 private:
  const std::shared_ptr<DictionaryEntry> dictionary;
  const std::shared_ptr<BlockHandle> hashes;
  std::atomic<idx_t> holders{0};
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
