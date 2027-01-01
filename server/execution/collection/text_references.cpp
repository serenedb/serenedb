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

#include "server/execution/collection/text_references.hpp"

#include <absl/algorithm/container.h>

#include <span>
#include <utility>
#include <vector>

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

bool TextReferences::TryRefer(const DataChunk& chunk,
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
  if (!added.empty() && GlobalObjectCache::Get().HoldsTooMuch()) {
    return false;
  }
  for (auto& texts : added) {
    Hold(std::move(texts));
  }
  referred_size += copied_size;
  return true;
}

void TextReferences::Combine(TextReferences& other) {
  for (const auto& texts : other.dictionaries) {
    Hold(texts);
  }
  referred_size += other.referred_size;
  other.Clear();
}

void TextReferences::Clear() {
  for (const auto& texts : dictionaries) {
    GlobalObjectCache::Get().Release(*texts);
  }
  dictionaries.clear();
  referred_size = 0;
}

void TextReferences::Hold(std::shared_ptr<CachedTexts> texts) {
  if (dictionaries.insert(texts).second) {
    GlobalObjectCache::Get().Hold(*texts);
  }
}

}  // namespace duckdb
