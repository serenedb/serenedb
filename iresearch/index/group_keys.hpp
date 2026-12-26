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

#include <array>
#include <atomic>
#include <cstdint>
#include <iresearch/common/types/validity_mask.hpp>
#include <memory>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

struct SummaryCounts {
  std::atomic_uint64_t blocks = 0;
  std::atomic_uint64_t answered = 0;
  std::atomic_uint64_t keys = 0;
};

bool HoldsOneGroup(const SegmentView& segment, const SummaryScope& scope);

class GroupKeys {
 public:
  enum class Proof : uint8_t {
    None,
    Rows,
    Statistics,
  };

  GroupKeys(const SegmentView& segment, const SummaryScope& scope,
            ReadContext& ctx, duckdb::ClientContext& context,
            SummaryCounts* counts);
  ~GroupKeys();

  Proof OneGroup(uint64_t begin, uint64_t end);
  uint64_t ProofEnd() const noexcept { return _proof_end; }
  bool InMemory(uint64_t begin, uint64_t end) const;
  bool Pays(uint64_t begin, uint64_t end, const duckdb::FileRange& block) const;
  uint64_t Resume() const noexcept { return _read + _vain; }
  bool OneRun(uint64_t begin, uint64_t end);

 private:
  static constexpr size_t kKnownWindows = 32;

  enum class Values : uint8_t {
    Unknown,
    One,
    Several,
  };

  struct KeyBlock {
    BlockWindow window;
    Values values = Values::Unknown;
  };
  struct KeyScan;
  struct Run {
    uint64_t end = 0;
    bool closed = false;
  };
  struct Window {
    static constexpr auto kWords = duckdb::ValidityMask::STANDARD_ENTRY_COUNT;

    uint64_t NextStart(uint64_t row) const noexcept;

    uint64_t begin = 0;
    uint64_t end = 0;
    std::array<uint64_t, kWords> starts{};
  };

  static Values ValuesOf(const duckdb::BaseStatistics& stats);
  Proof Prove(uint64_t begin, uint64_t end) const;
  Run Look(uint64_t begin, uint64_t end);
  void ReadKeys(uint64_t end);

  const SummaryScope& _scope;
  ReadContext& _ctx;
  duckdb::ClientContext& _context;
  SummaryCounts* const _counts;
  std::vector<const ColumnReader*> _columns;
  std::vector<KeyBlock> _blocks;
  uint64_t _row_bytes = 0;
  bool _comparable = true;
  uint64_t _proof_end = 0;
  containers::FlatHashMap<uint64_t, Proof> _proofs;
  containers::FlatHashMap<uint64_t, Run> _looks;
  std::unique_ptr<KeyScan> _scan;
  std::vector<Window> _windows;
  uint64_t _first = 0;
  uint64_t _read = 0;
  uint64_t _vain = STANDARD_VECTOR_SIZE;
};

}  // namespace irs
