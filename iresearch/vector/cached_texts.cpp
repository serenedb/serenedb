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

#include "iresearch/vector/cached_texts.hpp"

#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

hash_t* CachedTexts::HashesFor(const idx_t rows) {
  if (auto* made = kept.load(std::memory_order_acquire)) {
    return made;
  }
  const auto count = dictionary->data.size();
  const auto vectors =
    (row_count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  if (4 * rows * vectors < count ||
      keeps.exchange(true, std::memory_order_relaxed)) {
    return nullptr;
  }
  auto& objects = GlobalObjectCache::Get();
  const auto bytes = count * sizeof(hash_t);
  if (!objects.CanAdmit(cache, bytes) ||
      !objects.Grow(cache, key, *this, bytes)) {
    keeps.store(false, std::memory_order_relaxed);
    return nullptr;
  }
  hashes = std::make_unique<hash_t[]>(count);
  if (!FlatVector::Validity(dictionary->data).RowIsValid(0)) {
    hashes[0] = VectorOperations::kNullHash;
  }
  kept.store(hashes.get(), std::memory_order_release);
  return hashes.get();
}

}  // namespace duckdb
