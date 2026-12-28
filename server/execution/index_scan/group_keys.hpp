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

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "server/execution/index_scan/summary_scope.hpp"

namespace irs {

struct SummaryCounts {
  std::atomic_uint64_t blocks = 0;
  std::atomic_uint64_t answered = 0;
  std::atomic_uint64_t keys = 0;
};

struct SummaryWork {
  struct Wait {
    void Fail(uint64_t row, uint64_t rows) noexcept {
      if (row < next) {
        return;
      }
      pause = 2 * pause + rows;
      next = row + pause;
    }

    void Shorten(uint64_t rows) noexcept {
      rows = std::min(rows, pause);
      pause -= rows;
      next -= rows;
    }

    uint64_t pause = 0;
    uint64_t next = 0;
  };

  SummaryWork(const SummaryScope& scope, size_t slots, SummaryCounts* counts)
    : scope{scope}, counts{counts}, waits(slots) {}

  const SummaryScope& scope;
  SummaryCounts* const counts;
  uint64_t rows = 0;
  std::vector<Wait> waits;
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
            const uint64_t& rows_before, duckdb::ClientContext& context);
  ~GroupKeys();

  Groups Compare(uint64_t begin, uint64_t end);
  bool Waits(uint64_t begin, const SummaryWork::Wait& wait) const noexcept {
    return _rows_before + begin < wait.next;
  }
  bool Look(uint64_t begin, uint64_t end, const ColumnBlockMeta& block,
            SummaryWork::Wait& wait);
  uint64_t KnownEnd() const noexcept { return _known_end; }

 private:
  struct KeyBlock {
    BlockWindow window;
    Groups groups = Groups::Unknown;
  };
  struct KeyScan;

  bool Pays(uint64_t begin, const ColumnBlockMeta& block,
            const SummaryWork::Wait& wait) const;
  bool OneGroup(uint64_t begin, uint64_t end);
  Groups Prove(uint64_t begin, uint64_t end);
  bool OneRun(uint64_t begin, uint64_t end);
  bool SameEnds(uint64_t begin, uint64_t end);
  bool KeyChanges(uint64_t begin, uint64_t end) const;
  void ReadMore();
  KeyScan& Scan();

  const SegmentView& _segment;
  const SummaryScope& _scope;
  SummaryCounts* const _counts;
  const uint64_t& _rows_before;
  duckdb::ClientContext& _context;
  std::vector<const ColumnReader*> _columns;
  std::vector<KeyBlock> _blocks;
  bool _changes = false;
  std::optional<Groups> _proved;
  uint64_t _known_end = 0;
  std::unique_ptr<KeyScan> _scan;
  uint64_t _read_begin = 0;
  uint64_t _read_end = 0;
  std::vector<uint64_t> _starts;
  uint64_t _spent = 0;
};

}  // namespace irs
