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

#include <memory>
#include <mutex>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class DataChunk;
class Pipeline;
class TemporaryMemoryState;
class TupleDataLayout;
class CachedTexts;
struct SelectionVector;
struct SessionMemory;
struct TupleDataChunkState;

struct TextsSample {
  idx_t scanned_rows = 0;
  idx_t added_rows = 0;
  idx_t texts_size = 0;
};

class StringReferenceLimits {
 public:
  explicit StringReferenceLimits(TemporaryMemoryState& memory_state,
                                 const idx_t lookup_size_per_row = 0)
    : memory_state(memory_state), lookup_size_per_row(lookup_size_per_row) {}

  bool AllRowsFit(Pipeline& pipeline, const TextsSample& sample,
                  idx_t row_width);

 private:
  TemporaryMemoryState& memory_state;
  const idx_t lookup_size_per_row;
  std::once_flag once;
  idx_t memory = 0;
  double input_rows = 0;
};

class StringReferences {
 public:
  StringReferences() = default;
  StringReferences(const StringReferences&) = delete;
  StringReferences& operator=(const StringReferences&) = delete;
  ~StringReferences() { Clear(); }

  void Enable(TupleDataChunkState& chunk_state, const TupleDataLayout& layout,
              StringReferenceLimits& limits, optional_ptr<Pipeline> pipeline,
              bool copies = false);
  bool MayRefer(const DataChunk& chunk) {
    return limits && EnterBlock(chunk) && may_refer;
  }
  bool TryRefer(const DataChunk& chunk, const TupleDataChunkState& chunk_state,
                const SelectionVector& append_sel, idx_t rows);
  void Combine(StringReferences& other);
  void Clear();
  void Disable(TupleDataChunkState& chunk_state);

  bool KnowsHashes() const { return knows_hashes; }
  bool Empty() const { return dictionaries.empty(); }
  idx_t HeldSize() const { return held_size; }
  idx_t ReferredSize() const { return referred_size; }

 private:
  bool EnterBlock(const DataChunk& chunk);
  void Hold(CachedTexts& texts);
  void Release(CachedTexts& texts);

  irs::containers::FlatHashSet<std::shared_ptr<CachedTexts>> dictionaries;
  std::shared_ptr<SessionMemory> session;
  idx_t held_size = 0;
  idx_t referred_size = 0;

  optional_ptr<StringReferenceLimits> limits;
  optional_ptr<Pipeline> pipeline;
  idx_t row_width = 0;
  TextsSample seen;
  std::weak_ptr<CachedTexts> current_block;
  bool may_refer = false;
  bool knows_hashes = false;
};

}  // namespace duckdb
