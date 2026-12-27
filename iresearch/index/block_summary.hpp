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
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/group_keys.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/index/table_filter_iterator.hpp"

namespace irs {

class BlockSummary final : public BlockChoice {
 public:
  BlockSummary(const SegmentView& segment, const ColumnReader& column,
               const ColumnstoreProjection& projection, GroupKeys& keys,
               KeyAttempts::Column& attempts, SummaryCounts* counts);

  BlockSource Expect(size_t block) final {
    return SourceOf(block, Decide(block, false));
  }
  BlockSource Enter(size_t block) final;

  void FinishBind(std::span<ColFilterChain::Col> filters);
  void BeginUnit(uint64_t begin, uint64_t end);

 private:
  struct Filter {
    ColFilterChain::Col* column = nullptr;
    BlockWindow checked;
  };

  BlockRead Decide(size_t block, bool entered);
  BlockRead Reject(size_t block, uint64_t until);
  BlockRead Allows(const ColumnBlockMeta& block) const;
  uint64_t FailsUntil(uint64_t begin, uint64_t end);
  duckdb::FileRange Needs(const ColumnBlockMeta& block) const;
  BlockSource SourceOf(size_t block, BlockRead read) const;

  const SegmentView& _segment;
  const ColumnReader& _column;
  const ScanColumn _output;
  const Answer _answer;
  GroupKeys& _keys;
  KeyAttempts::Column& _attempts;
  SummaryCounts* const _counts;
  std::vector<Filter> _others;
  bool _keeps_non_empty = false;
  uint64_t _unit_begin = 0;
  uint64_t _unit_end = 0;
  size_t _counted = 0;
};

class Summaries {
 public:
  Summaries(const SegmentView& segment, const SummaryScope& scope,
            ReadContext& ctx, duckdb::ClientContext& context,
            KeyAttempts& attempts, SummaryCounts* counts);

  BlockChoice* Add(const ColumnReader& column,
                   const ColumnstoreProjection& projection,
                   std::span<const ColFilterSpec> filters);
  void FinishBind(ColFilterChain& filters);
  void BeginUnit(uint64_t begin, uint64_t end);

 private:
  bool HoldsStatistics(const ColumnReader* column,
                       const duckdb::LogicalType& type) const;
  bool MayHoldOneGroup(bool whole, const KeyAttempts::Column& attempts);

  const SegmentView& _segment;
  const SummaryScope& _scope;
  ReadContext& _ctx;
  duckdb::ClientContext& _context;
  KeyAttempts& _attempts;
  SummaryCounts* const _counts;
  const uint64_t _rows_before;
  std::optional<GroupKeys::Groups> _groups;
  bool _parts = false;
  std::optional<GroupKeys> _keys;
  std::vector<BlockSummary> _columns;
};

}  // namespace irs
