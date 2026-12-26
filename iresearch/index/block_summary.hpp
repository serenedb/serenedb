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
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <optional>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/group_keys.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/index/table_filter_iterator.hpp"

namespace irs {

struct SummaryCounts {
  std::atomic_uint64_t blocks = 0;
  std::atomic_uint64_t answered = 0;
};

class BlockSummary final : public BlockChoice {
 public:
  BlockSummary(const SegmentView& segment, const ColumnReader& column,
               const ScanColumn& output, Answer answer,
               const ColFilterChain& filters, GroupKeys& keys,
               SummaryCounts* counts);

  BlockSource Expect(size_t block) final {
    return SourceOf(Decide(block, false));
  }
  BlockSource Enter(size_t block) final;

  void BeginUnit(uint64_t begin, uint64_t end);

 private:
  enum class Read : uint8_t {
    Unknown,
    Rows,
    Survivors,
    Nothing,
  };

  struct Passed {
    BlockWindow block;
    bool every_row = false;
  };

  Read Decide(size_t block, bool entered);
  Read Passing(const duckdb::BaseStatistics& stats, uint64_t begin,
               uint64_t end);
  static bool Passes(const ColFilterChain::Col& filter, Passed& passed,
                     uint64_t begin, uint64_t end);
  bool Answers(const ColumnBlockMeta& block, Read read) const;
  BlockSource SourceOf(Read read) const;

  const SegmentView& _segment;
  const ColumnReader& _column;
  const ScanColumn _output;
  const bool _bounds;
  const ColFilterChain& _filters;
  GroupKeys& _keys;
  SummaryCounts* const _counts;
  std::vector<Read> _reads;
  std::vector<Passed> _passed;
  std::optional<bool> _keeps_non_empty;
  size_t _counted = 0;
};

}  // namespace irs
