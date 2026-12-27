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
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/segment_view.hpp"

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

  void BeginUnit(uint64_t begin);
  Groups Compare(uint64_t begin, uint64_t end);
  Groups Look(uint64_t begin, uint64_t end, const ColumnBlockMeta& block,
              bool entered, SummaryWork::Column& waits);
  uint64_t KnownEnd() const noexcept { return _known_end; }

 private:
  struct KeyBlock {
    BlockWindow window;
    Groups groups = Groups::Unknown;
  };
  struct KeyScan;

  bool Pays(const SummaryWork::Wait& wait, uint64_t end,
            const ColumnBlockMeta& block) const;
  Groups Prove(uint64_t begin, uint64_t end) const;
  bool WasRead(uint64_t begin, uint64_t end) const noexcept {
    return _read_begin <= begin && end <= _read_end;
  }
  bool InMemory(uint64_t begin, uint64_t end) const;
  bool OneRun(uint64_t begin, uint64_t end, SummaryWork::Wait& wait);
  bool SameEnds(uint64_t begin, uint64_t end);
  void ReadMore();
  KeyScan& Scan();

  const SegmentView& _segment;
  const SummaryScope& _scope;
  SummaryCounts* const _counts;
  const uint64_t _rows_before;
  ReadContext& _ctx;
  duckdb::ClientContext& _context;
  std::vector<const ColumnReader*> _columns;
  std::vector<KeyBlock> _blocks;
  bool _changes = false;
  uint64_t _known_end = 0;
  std::optional<Groups> _proved;
  std::unique_ptr<KeyScan> _scan;
  uint64_t _read_begin = 0;
  uint64_t _read_end = 0;
  std::vector<uint64_t> _starts;
};

}  // namespace irs
