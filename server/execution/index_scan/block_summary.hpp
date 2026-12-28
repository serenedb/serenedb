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

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "server/execution/index_scan/group_keys.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"

namespace irs {

class BlockSummary final : public BlockChoice {
 public:
  BlockSummary(const SegmentView& segment, const ColumnReader& column,
               const ColumnstoreProjection& projection, GroupKeys& keys,
               SummaryWork& work);

  BlockSource SourceOf(size_t block) final;
  void FinishBind(std::span<ColFilterChain::Col> filters);
  void BeginUnit(uint64_t begin, uint64_t end);
  bool Answers(uint64_t begin, uint64_t end);

 private:
  BlockRead Decide(size_t block);
  BlockRead Reject(size_t block, uint64_t until);
  BlockRead Allows(const ColumnBlockMeta& block) const;
  uint64_t FailsUntil(uint64_t begin, uint64_t end) const;

  const SegmentView& _segment;
  const ColumnReader& _column;
  const ScanColumn _output;
  const Answer _answer;
  bool _keeps_non_empty = false;
  GroupKeys& _keys;
  SummaryWork::Wait& _wait;
  SummaryCounts* const _counts;
  std::vector<ColFilterChain::Col*> _others;
  BlockWindow _window;
  uint64_t _unit_end = 0;
};

class Summaries {
 public:
  Summaries(const SegmentView& segment, SummaryWork& work,
            duckdb::ClientContext& context);

  BlockChoice* Add(const ColumnReader& column,
                   const ColumnstoreProjection& projection,
                   std::span<const ColFilterSpec> filters);
  void FinishBind(ColFilterChain& filters);
  void BeginUnit(uint64_t begin, uint64_t end);
  bool OneGroup(uint64_t begin, uint64_t end);

 private:
  bool MayHoldOneGroup(bool whole, const SummaryWork::Wait& wait);

  const SegmentView& _segment;
  SummaryWork& _work;
  uint64_t _rows_before;
  duckdb::ClientContext& _context;
  std::optional<GroupKeys::Groups> _groups;
  bool _parts = false;
  std::optional<GroupKeys> _keys;
  std::vector<BlockSummary> _columns;
};

}  // namespace irs
