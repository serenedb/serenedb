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

#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/dictionary_vector.hpp>
#include <optional>
#include <span>
#include <variant>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct ListRun {
  uint64_t begin = 0;
  uint64_t end = 0;
};

struct ListDictionary {
  explicit ListDictionary(TrackedAllocator<> alloc)
    : decoded{alloc}, ranks{alloc}, runs{alloc}, ends{alloc} {}

  uint64_t begin = 0;
  uint64_t end = 0;
  uint64_t missed_block = 0;
  uint64_t oversized_block = 0;
  uint64_t ends_block = 0;
  uint64_t ends_base = 0;
  uint64_t ends_begin = 0;
  uint64_t ends_end = 0;
  duckdb::buffer_ptr<duckdb::DictionaryEntry> lists;
  uint64_t words = 0;
  TrackedVector<uint64_t> decoded;
  TrackedVector<uint32_t> ranks;
  TrackedVector<ListRun> runs;
  TrackedScratchVector<uint64_t> ends;
};

struct ListScanState {
  explicit ListScanState(TrackedAllocator<> alloc);

  TrackedVector<uint64_t> code_rows;
  TrackedVector<uint64_t> end_rows;
  duckdb::Vector codes;
  duckdb::Vector ends;
  ListDictionary dictionary;
  TrackedVector<duckdb::sel_t> picked;
  duckdb::SelectionVector sel;
};

struct VariantRgScan {
  std::optional<ColumnReader::ScanState> unshredded;
  std::optional<ColumnReader::ScanState> shredded;
  std::optional<ColumnReader::VectorScratch> intermediate;
  uint64_t local_pos = 0;
  std::optional<ColumnReader::ScanState> leaf;
  const ColumnReader* leaf_reader = nullptr;
  bool leaf_ok = false;
};

struct VariantScanState {
  VariantScanState(TrackedAllocator<> alloc, size_t rg_count)
    : rgs(rg_count, alloc) {}

  TrackedVector<VariantRgScan> rgs;
  uint64_t cursor = 0;
  std::optional<ColumnReader::VectorScratch> scratch;
  int8_t leaf_resolved = -1;
  duckdb::LogicalType leaf_type;
};

struct ScanMemory {
  explicit ScanMemory(TrackedAllocator<> alloc) : retired_states{alloc} {}

  ~ScanMemory() {
    for (auto* opened : retired) {
      TrackedOwnDelete{}(opened);
    }
    retired.Free(get_allocator());
  }

  TrackedAllocator<> get_allocator() const noexcept {
    return retired_states.get_allocator();
  }

  codecs::SharedScanState shared;
  TrackedOwnedPtr<OpenedBlock> block;
  TrackedOwnedPtr<OpenedBlock> fetch;
  containers::TrackedBuffer<OpenedBlock*> retired;
  TrackedVector<ColumnReader::ScanState> retired_states;
  TrackedUniquePtr<ColumnReader::ScanState[]> children;
  std::optional<ColumnReader::VectorScratch> scratch;
  std::variant<std::monostate, ListScanState, VariantScanState> nested;
};

inline VariantScanState* VariantOf(const ColumnReader::ScanState& s) noexcept {
  return s.memory ? std::get_if<VariantScanState>(&s.memory->nested) : nullptr;
}

}  // namespace irs
