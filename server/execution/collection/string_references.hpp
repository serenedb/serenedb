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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

class DataChunk;
class CachedTexts;
struct TupleDataChunkState;

class StringReferences {
 public:
  StringReferences() = default;
  StringReferences(const StringReferences&) = delete;
  StringReferences& operator=(const StringReferences&) = delete;
  ~StringReferences() { Clear(); }

  bool TryRefer(const DataChunk& chunk, const TupleDataChunkState& chunk_state,
                idx_t rows);
  void Combine(StringReferences& other);
  void Clear();

  bool Empty() const { return dictionaries.empty(); }
  idx_t HeldSize() const { return held_size; }
  idx_t ReferredSize() const { return referred_size; }

 private:
  static bool HoldsTooMuch();
  void Hold(std::shared_ptr<CachedTexts> texts);

  inline static std::atomic<idx_t> held_by_all{0};

  irs::containers::FlatHashSet<std::shared_ptr<CachedTexts>> dictionaries;
  idx_t held_size = 0;
  idx_t referred_size = 0;
};

}  // namespace duckdb
