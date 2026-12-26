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

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"

namespace duckdb {

class ClientContext;
class Pipeline;
class TemporaryMemoryState;

class StringReferenceLimits {
  friend class StringReferences;

 public:
  StringReferenceLimits(ClientContext& context,
                        TemporaryMemoryState& memory_state)
    : context(context), memory_state(memory_state) {}

 private:
  void Find(Pipeline& pipeline);

  ClientContext& context;
  TemporaryMemoryState& memory_state;
  std::once_flag once;
  idx_t memory = 0;
  idx_t table_rows = 0;
};

class StringReferences {
 public:
  StringReferences() = default;
  StringReferences(const StringReferences&) = delete;
  StringReferences& operator=(const StringReferences&) = delete;
  ~StringReferences() { Clear(); }

  void SetLimits(StringReferenceLimits& limits, optional_ptr<Pipeline> pipeline,
                 idx_t threads, idx_t row_width);

  bool MayRefer(const DataChunk& chunk);
  bool Holds(const DataChunk& chunk,
             const std::vector<column_t>& columns) const;
  bool TryHold(const DataChunk& chunk, const std::vector<column_t>& columns,
               idx_t text_size);
  void Absorb(StringReferences& other);
  void Clear();

  void AddRows(idx_t count) { added_rows += count; }
  void AddReferred(idx_t bytes) { referred_size += bytes; }
  bool Empty() const { return dictionaries.empty(); }
  idx_t SizeInBytes() const { return size; }
  idx_t ReferredSize() const { return referred_size; }

 private:
  std::vector<std::shared_ptr<const DictionaryEntry>> dictionaries;
  std::vector<const DictionaryEntry*> latest;
  idx_t size = 0;
  idx_t referred_size = 0;
  idx_t copied_size = 0;

  optional_ptr<StringReferenceLimits> limits;
  optional_ptr<Pipeline> pipeline;
  idx_t threads = 1;
  idx_t row_width = 0;
  idx_t memory = 0;
  idx_t table_rows = 0;
  idx_t scanned_rows = 0;
  idx_t added_rows = 0;
  idx_t block_rows = 0;
  const DictionaryEntry* block = nullptr;
  bool may_refer = false;

  bool IsHeld(column_t column, const CachedTexts& texts) const {
    return column < latest.size() && latest[column] == texts.dictionary;
  }
};

}  // namespace duckdb
