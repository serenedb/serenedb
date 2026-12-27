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
#include <iresearch/common/types/value.hpp>
#include <map>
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

struct SummaryWork {
  struct Wait {
    void Fail(uint64_t end, uint64_t rows) noexcept {
      pause = 2 * pause + rows;
      next = end + pause;
    }

    uint64_t pause = 0;
    uint64_t next = 0;
  };

  struct Column {
    Wait proofs;
    Wait looks;
  };

  SummaryWork(const SummaryScope& scope, size_t slots, SummaryCounts* counts)
    : scope{scope}, counts{counts}, columns(slots) {}

  const SummaryScope& scope;
  SummaryCounts* const counts;
  uint64_t rows = 0;
  std::vector<Column> columns;
};

class GroupKeys {
 public:
  enum class Groups : uint8_t {
    Unknown,
    One,
    Several,
  };

  static Groups In(const SegmentView& segment, const SummaryScope& scope);

  GroupKeys(const SegmentView& segment, const SummaryWork& work,
            uint64_t rows_before, ReadContext& ctx,
            duckdb::ClientContext& context);
  ~GroupKeys();

  void BeginUnit(uint64_t begin) {
    _windows.erase(_windows.begin(), _windows.lower_bound(begin));
  }
  Groups Compare(uint64_t begin, uint64_t end);
  Groups Look(uint64_t begin, uint64_t end, const duckdb::FileRange& block,
              bool entered, SummaryWork::Column& waits);
  uint64_t KnownEnd() const noexcept { return _known_end; }

 private:
  enum class Proof : uint8_t {
    None,
    Keys,
    Statistics,
  };

  struct KeyBlock {
    BlockWindow window;
    Groups groups = Groups::Unknown;
  };
  struct KeyScan;
  struct Window {
    static constexpr auto kWords = duckdb::ValidityMask::STANDARD_ENTRY_COUNT;

    uint64_t NextStart(uint64_t row) const noexcept;

    uint64_t begin = 0;
    uint64_t end = 0;
    std::array<uint64_t, kWords> starts{};
    std::vector<duckdb::Value> first;
    std::vector<duckdb::Value> last;
  };

  bool Pays(const SummaryWork::Wait& wait, uint64_t end,
            const duckdb::FileRange& block) const;
  Proof Prove(uint64_t begin, uint64_t end) const;
  bool InMemory(uint64_t begin, uint64_t end) const;
  bool OneRun(uint64_t begin, uint64_t end, SummaryWork::Wait& wait);
  bool SameEnds(uint64_t begin, uint64_t end);
  KeyScan& Scan();
  const Window* Find(uint64_t row) const;
  const Window& ReadAround(uint64_t row);
  uint64_t FirstUnread(uint64_t begin, uint64_t end) const;

  const SegmentView& _segment;
  const SummaryScope& _scope;
  SummaryCounts* const _counts;
  const uint64_t _rows_before;
  ReadContext& _ctx;
  duckdb::ClientContext& _context;
  std::vector<const ColumnReader*> _columns;
  std::vector<KeyBlock> _blocks;
  bool _comparable = true;
  bool _changes = false;
  uint64_t _known_end = 0;
  containers::FlatHashMap<uint64_t, Proof> _proofs;
  std::unique_ptr<KeyScan> _scan;
  std::map<uint64_t, Window> _windows;
};

}  // namespace irs
