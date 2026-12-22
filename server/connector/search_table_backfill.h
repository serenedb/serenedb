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
#include <iresearch/common/types.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/planner/expression.hpp>
#include <memory>
#include <span>
#include <vector>

#include "connector/column_id.h"

namespace duckdb {

class Catalog;
class ClientContext;

}  // namespace duckdb
namespace sdb::pg {

struct ProgressMetrics;

}  // namespace sdb::pg
namespace sdb::search {

class Store;

}  // namespace sdb::search
namespace sdb::connector {

struct SearchSinkTable;
struct SearchSinkWriter;

// What a search-table rewrite needs: CREATE INDEX rewrites the rows that were
// published before the index's config was, ALTER TABLE rewrites every row with
// the `added` columns computed from it.
struct SearchBackfillTarget {
  std::shared_ptr<search::Store> shard;
  duckdb::Catalog* catalog = nullptr;
  duckdb::idx_t table_id = 0;
  // The table's stored columns in entry order: catalog id and chunk type.
  std::vector<ColumnId> column_ids;
  std::vector<duckdb::LogicalType> column_types;
  std::vector<ColumnId> added_ids;
  std::vector<std::unique_ptr<duckdb::Expression>> added;
  // Bytes of existing segments rewritten per swap (§6.3 of the design doc).
  // 0 = no limit: every stale segment goes into one group and one swap.
  uint64_t group_bytes = 0;
};

// Rewrites every segment written before the shard's current index config so
// it carries the new term fields, swapping groups of them in through ordinary
// index-meta commits. Runs after the config is published (CreateIndexImpl) and
// inside the CREATE INDEX statement; nothing it does is transactional beyond
// that, and an abandoned build leaves only inert extra fields behind.
//
// Sequence and reasoning: search_table_backfill.md §3.2.
void RunSearchTableBackfill(duckdb::ClientContext& context,
                            const SearchBackfillTarget& target,
                            pg::ProgressMetrics* progress);

void RewriteOwnRows(duckdb::ClientContext& context,
                    const SearchBackfillTarget& target);

struct SegmentRows {
  irs::SegmentView segment;
  uint64_t begin = 0;
  uint64_t end = 0;
};

void TakeOverRows(duckdb::ClientContext& context, const SearchSinkTable& table,
                  SearchSinkWriter& writer, std::span<const SegmentRows> rows);

uint64_t SearchBackfillGroupBytes(duckdb::ClientContext& context);

}  // namespace sdb::connector
