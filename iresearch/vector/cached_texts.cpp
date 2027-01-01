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

#include <absl/cleanup/cleanup.h>

#include <cstring>

#include "iresearch/io/buffer/pool_reservation.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

CachedTexts::CachedTexts(std::shared_ptr<DictionaryEntry> dictionary_p)
  : dictionary(std::move(dictionary_p)),
    hashes(irs::Runtime::Get().Buffers().RegisterUnloadedMemory(
      MemoryTag::OBJECT_CACHE, dictionary->data.size() * sizeof(hash_t),
      DestroyBufferUpon::EVICTION)) {}

BufferHandle CachedTexts::Hashes() {
  auto& memory = hashes->GetMemory();
  if (memory.TryPinLoaded()) {
    return BufferHandle{memory, memory.GetLoadedBuffer()};
  }
  if (!memory.TryClaim()) {
    return {};
  }
  const absl::Cleanup finish = [&] { memory.FinishLoad(); };
  BufferPoolReservation room{&memory.GetBudget(), memory.GetMemoryTag()};
  if (!memory.IsUnloaded() || room.TryResize(memory.GetMemoryUsage())) {
    return {};
  }
  auto& buffers = irs::Runtime::Get().Buffers();
  const auto size = dictionary->data.size() * sizeof(hash_t);
  auto buffer = buffers.ConstructManagedBuffer(size, 0, nullptr);
  auto* made = reinterpret_cast<hash_t*>(buffer->GetDataMutable());
  std::memset(made, 0, size);
  if (!FlatVector::Validity(dictionary->data).RowIsValid(0)) {
    made[0] = VectorOperations::kNullHash;
  }
  return buffers.CompleteLoad(memory, {std::move(buffer), std::move(room)});
}

void CachedTexts::Hold() {
  if (holders.fetch_add(1, std::memory_order_relaxed) == 0) {
    GlobalObjectCache::Get().AddHeld(GetEstimatedCacheMemory());
  }
}

void CachedTexts::Release() {
  if (holders.fetch_sub(1, std::memory_order_relaxed) == 1) {
    GlobalObjectCache::Get().AddHeld(-GetEstimatedCacheMemory());
  }
}

}  // namespace duckdb
