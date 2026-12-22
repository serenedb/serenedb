////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <cstdint>
#include "server/execution/collection/column_data_collection.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "server/catalog/column_id.hpp"
#include "server/storage/row_position.hpp"
#include "server/storage/store_commit.hpp"
#include "server/storage/store_version.hpp"

namespace duckdb {

class Catalog;

}  // namespace duckdb
namespace sdb::search {

inline void AddRowPositions(irs::DocRemovalBuilder& positions,
                            const duckdb::Vector& rows) {
  auto places = rows.Values<int64_t>();
  for (duckdb::idx_t i = 0; i < places.size();) {
    const auto first = static_cast<uint64_t>(places.GetValueUnsafe(i));
    auto end = first + 1;
    while (++i < places.size() &&
           static_cast<uint64_t>(places.GetValueUnsafe(i)) == end) {
      ++end;
    }
    const auto doc = connector::RowPositionDoc(first);
    positions.AddRange(connector::RowPositionIndex(first), doc,
                       doc + static_cast<irs::doc_id_t>(end - first));
  }
}

struct SegmentRows {
  std::vector<std::pair<uint64_t, duckdb::sel_t>> order;
  std::vector<uint64_t> rows;
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
};

void PatchSegmentRows(std::optional<SegmentPatchBuilder>& patches,
                      const auto& columns,
                      std::span<const irs::SegmentView> reader,
                      SegmentRows& scratch, duckdb::DataChunk& chunk) {
  if (columns.empty()) {
    return;
  }
  auto& order = scratch.order;
  absl::c_sort(order);
  if (!patches) {
    std::vector<SegmentPatchBuilder::Column> fields;
    fields.reserve(columns.size());
    for (const auto& column : columns) {
      fields.push_back({.field = column.field, .type = column.type});
    }
    patches.emplace(std::move(fields));
  }
  auto& rows = scratch.rows;
  auto& sel = scratch.sel;
  for (size_t i = 0; i < order.size();) {
    const auto index = connector::RowPositionIndex(order[i].first);
    rows.clear();
    for (; i < order.size() &&
           connector::RowPositionIndex(order[i].first) == index;
         ++i) {
      sel.set_index(rows.size(), order[i].second);
      rows.push_back(
        static_cast<uint32_t>(connector::RowPositionDoc(order[i].first)));
    }
    patches->Add(reader[index].Id(), rows, [&](size_t c) {
      return duckdb::Vector{chunk.data[columns[c].input], sel, rows.size()};
    });
  }
}

inline void AppendRows(std::unique_ptr<duckdb::ColumnDataCollection>& into,
                       std::unique_ptr<duckdb::ColumnDataCollection> rows) {
  if (!into) {
    into = std::move(rows);
  } else if (rows->Count() < STANDARD_VECTOR_SIZE) {
    for (auto& chunk : rows->Chunks()) {
      into->Append(chunk);
    }
  } else {
    into->Combine(*rows);
  }
}

// Per-search-table, per-transaction write buffer.
struct LocalTableChangesEntry {
  std::unique_ptr<duckdb::ColumnDataCollection> collection;
  uint64_t bytes = 0;
  // The shard's stored columns, in chunk order, and the catalog its sink is
  // built against -- both captured with the first buffered chunk so the rows
  // can be replayed into iresearch later, from a commit that never saw the
  // operator that wrote them.
  std::vector<connector::ColumnId> column_ids;
  duckdb::Catalog* catalog = nullptr;

  std::vector<std::shared_ptr<const irs::DocRemoval>> removals;
  std::vector<SegmentPatch> patches;
  bool truncate = false;

  void AppendInsertRows(std::unique_ptr<duckdb::ColumnDataCollection> rows,
                        uint64_t row_bytes,
                        std::span<const connector::ColumnId> cols,
                        duckdb::Catalog& cat) {
    bytes += row_bytes;
    if (collection == nullptr) {
      column_ids.assign(cols.begin(), cols.end());
      catalog = &cat;
    }
    AppendRows(collection, std::move(rows));
  }

  void AppendTruncate(std::shared_ptr<const irs::DocRemoval> visible) {
    ClearBufferedRows();
    removals.clear();
    patches.clear();
    if (!visible->groups.empty()) {
      removals.push_back(std::move(visible));
    }
    truncate = true;
  }

  bool HasBufferedRows() const noexcept {
    return collection != nullptr && collection->Count() > 0;
  }

  // Bytes a flush would reclaim. Deletes are deliberately not counted: a flush
  // frees none of them (the record carries them to commit either way), so
  // counting them would fire the threshold on memory it cannot release.
  uint64_t BufferedBytes() const noexcept { return bytes; }

  // Drops the buffered rows once a flush has taken ownership of them. The
  // removals stay: the record has to carry them to commit.
  void ClearBufferedRows() {
    collection.reset();
    bytes = 0;
  }

  bool Empty() const noexcept {
    return collection == nullptr && removals.empty() && patches.empty() &&
           !truncate;
  }
};

}  // namespace sdb::search
