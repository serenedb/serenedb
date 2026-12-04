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

#include <absl/algorithm/container.h>

#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/dictionary_vector.hpp>
#include <optional>
#include <span>
#include <variant>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/column_reader.hpp"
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
  ColumnReader::ScanState* unshredded = nullptr;
  ColumnReader::ScanState* shredded = nullptr;
  ColumnReader::VectorScratch* intermediate = nullptr;
  uint64_t local_pos = 0;
  ColumnReader::ScanState* leaf = nullptr;
  const ColumnReader* leaf_reader = nullptr;
  uint8_t arena = 0;
};

struct VariantScanState {
  VariantScanState(TrackedAllocator<> alloc, size_t rg_count)
    : rg_scans{MakeTrackedUniqueForOverwrite<VariantRgScan[]>(alloc, rg_count)},
      rg_leaves{MakeTrackedUniqueForOverwrite<bool[]>(alloc, rg_count)},
      rgs{rg_scans.get(), rg_count},
      rg_leaf{rg_leaves.get(), rg_count},
      arenas{alloc.Budget()} {
    absl::c_fill(rg_leaf, false);
  }

  TrackedUniquePtr<VariantRgScan[]> rg_scans;
  TrackedUniquePtr<bool[]> rg_leaves;
  std::span<VariantRgScan> rgs;
  std::span<bool> rg_leaf;
  uint64_t cursor = 0;
  std::optional<ColumnReader::VectorScratch> scratch;
  int8_t leaf_resolved = -1;
  duckdb::LogicalType leaf_type;
  BlockArenas arenas;
};

struct ScanMemory {
  explicit ScanMemory(LocalBudget& budget) noexcept
    : blocks{budget}, fetches{budget} {}

  codecs::SharedScanState shared;
  BlockArenas blocks;
  BlockArenas fetches;
  TrackedUniquePtr<ColumnReader::ScanState[]> children;
  std::optional<ColumnReader::VectorScratch> scratch;
  std::variant<std::monostate, ListScanState, VariantScanState> nested;
};

inline VariantScanState* VariantOf(const ColumnReader::ScanState& s) noexcept {
  return s.memory ? std::get_if<VariantScanState>(&s.memory->nested) : nullptr;
}

}  // namespace irs
