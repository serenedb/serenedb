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

#include "server/execution/collection/string_references.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/vector/cached_texts.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/collection/tuple_data_states.hpp"

namespace duckdb {

static std::shared_ptr<CachedTexts> TextsOf(const Vector& vector) {
  if (vector.GetType().InternalType() != PhysicalType::VARCHAR) {
    return nullptr;
  }
  const auto& texts = vector.GetVectorType() == VectorType::DICTIONARY_VECTOR
                        ? DictionaryVector::Child(vector)
                        : vector;
  return texts.Buffer().GetCachedTexts();
}

bool StringReferences::TryRefer(const DataChunk& chunk,
                                const TupleDataChunkState& chunk_state,
                                const idx_t rows) {
  const std::span heap_sizes{FlatVector::GetData<idx_t>(chunk_state.heap_sizes),
                             rows};
  const auto copied_size = absl::c_accumulate(heap_sizes, idx_t{0});
  if (copied_size == 0) {
    return false;
  }
  std::vector<std::shared_ptr<CachedTexts>> added;
  for (const auto column : chunk_state.column_ids) {
    const auto& vector = chunk.data[column];
    if (TypeIsConstantSize(vector.GetType().InternalType())) {
      continue;
    }
    auto texts = TextsOf(vector);
    if (!texts) {
      return false;
    }
    if (!dictionaries.contains(texts)) {
      added.push_back(std::move(texts));
    }
  }
  if (!added.empty() && HoldsTooMuch()) {
    return false;
  }
  for (auto& texts : added) {
    Hold(std::move(texts));
  }
  referred_size += copied_size;
  return true;
}

void StringReferences::Combine(StringReferences& other) {
  for (const auto& texts : other.dictionaries) {
    Hold(texts);
  }
  referred_size += other.referred_size;
  other.Clear();
}

void StringReferences::Clear() {
  for (const auto& texts : dictionaries) {
    if (texts->holders.fetch_sub(1, std::memory_order_relaxed) == 1) {
      held_by_all.fetch_sub(texts->SizeWithHashes(), std::memory_order_relaxed);
    }
  }
  dictionaries.clear();
  held_size = 0;
  referred_size = 0;
}

bool StringReferences::HoldsTooMuch() {
  static constexpr idx_t MEMORY_LIMIT_DIVISOR = 8;
  return held_by_all.load(std::memory_order_relaxed) >
         std::min(GlobalObjectCache::Get().GetMaxMemory(),
                  BufferPool::Get().GetMaxMemory() / MEMORY_LIMIT_DIVISOR);
}

void StringReferences::Hold(std::shared_ptr<CachedTexts> texts) {
  const auto size = texts->SizeWithHashes();
  if (dictionaries.insert(texts).second) {
    held_size += size;
    if (texts->holders.fetch_add(1, std::memory_order_relaxed) == 0) {
      held_by_all.fetch_add(size, std::memory_order_relaxed);
    }
  }
}

}  // namespace duckdb
