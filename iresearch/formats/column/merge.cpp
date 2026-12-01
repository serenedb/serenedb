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

#include "iresearch/formats/column/merge.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstddef>
#include <duckdb/common/types/selection_vector.hpp>
#include <duckdb/common/types/vector.hpp>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/column_writer.hpp"
#include "iresearch/formats/column/hot_column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {
namespace {

class DistinctMerger {
 public:
  void Begin(DistinctStats mode) {
    _mode = mode;
    _distinct = duckdb::make_shared_ptr<duckdb::DistinctStatistics>();
  }

  bool MergeStored(const ColumnReader& col) {
    if (const auto* src = col.Distinct()) {
      _distinct->Merge(*src);
      return true;
    }
    return false;
  }

  void MergeValues(const duckdb::Vector& values, duckdb::idx_t count) {
    UpdateDistinct(*_distinct, _mode, values, count, _hashes);
  }

  duckdb::shared_ptr<duckdb::DistinctStatistics> Take() {
    SDB_ASSERT(_distinct);
    return std::move(_distinct);
  }

 private:
  DistinctStats _mode = DistinctStats::None;
  duckdb::shared_ptr<duckdb::DistinctStatistics> _distinct;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH, nullptr};
};

using KeptWindow = std::optional<TrackedVector<duckdb::sel_t>>;

constexpr size_t kKeptWindowRows =
  STANDARD_VECTOR_SIZE + doc_limits::kDocsSlack;

std::vector<uint64_t> SourceRowGroupStarts(const MergeSource& source,
                                           uint64_t row_group_size) {
  if (const auto recorded = source.col_reader->RowGroupStarts();
      !recorded.empty()) {
    return {recorded.begin(), recorded.end()};
  }
  std::vector<uint64_t> starts;
  for (uint64_t start = 0; start < source.reader->Docs();
       start += row_group_size) {
    starts.push_back(start);
  }
  return starts;
}

struct SourceRange {
  uint64_t first = 0;
  uint64_t count = 0;
  uint64_t live = 0;
  bool kept = false;
};

struct RowGroupPlan {
  std::vector<uint64_t> starts;
  std::vector<std::vector<SourceRange>> ranges;
};

RowGroupPlan PlanRowGroups(std::span<const MergeSource> sources,
                           uint64_t row_group_size) {
  RowGroupPlan plan{.starts = {0}, .ranges = {}};
  plan.ranges.resize(sources.size());
  uint64_t pos = 0;
  uint64_t open = 0;
  const auto close = [&] {
    if (open != 0) {
      plan.starts.push_back(pos);
      open = 0;
    }
  };
  const auto pack = [&](uint64_t rows) {
    for (uint64_t left = rows; left != 0;) {
      const auto take = std::min(left, row_group_size - open);
      open += take;
      pos += take;
      left -= take;
      if (open == row_group_size) {
        plan.starts.push_back(pos);
        open = 0;
      }
    }
  };
  for (size_t si = 0; si < sources.size(); ++si) {
    const auto& source = sources[si];
    if (!source.col_reader) {
      pack(source.alive_count);
      continue;
    }
    auto& ranges = plan.ranges[si];
    const auto* deleted = source.reader->Deleted();
    const uint64_t docs = source.reader->Docs();
    const bool big = docs >= row_group_size;
    if (!source.reader->HasDeletes()) {
      const uint64_t rows = source.alive_count;
      ranges.push_back({.first = 0, .count = rows, .live = rows, .kept = big});
      if (!big) {
        pack(rows);
        continue;
      }
      close();
      const auto starts = SourceRowGroupStarts(source, row_group_size);
      for (size_t i = 1; i != starts.size(); ++i) {
        plan.starts.push_back(pos + starts[i]);
      }
      pos += rows;
      plan.starts.push_back(pos);
      continue;
    }
    const auto starts = SourceRowGroupStarts(source, row_group_size);
    for (size_t i = 0; i != starts.size(); ++i) {
      const auto first = starts[i];
      const auto end = i + 1 != starts.size() ? starts[i + 1] : docs;
      const auto live =
        end - first -
        deleted->CountInRange(static_cast<doc_id_t>(first + doc_limits::min()),
                              static_cast<doc_id_t>(end + doc_limits::min()));
      if (live == 0) {
        continue;
      }
      const bool kept = big && live == end - first;
      ranges.push_back(
        {.first = first, .count = end - first, .live = live, .kept = kept});
      if (kept) {
        close();
        pos += live;
        plan.starts.push_back(pos);
      } else {
        pack(live);
      }
    }
  }
  if (plan.starts.back() != pos) {
    plan.starts.push_back(pos);
  }
  bool uniform = true;
  for (size_t i = 0; uniform && i + 1 < plan.starts.size(); ++i) {
    uniform = plan.starts[i] == i * row_group_size;
  }
  if (uniform) {
    plan.starts.clear();
  }
  return plan;
}

std::vector<std::pair<field_id, const ColumnReader*>> OrderedColumns(
  std::span<const MergeSource> sources,
  const IndexFieldOptions* field_options) {
  std::vector<std::pair<field_id, const ColumnReader*>> ordered_cols;
  containers::FlatHashSet<field_id> seen_ids;
  for (const auto& s : sources) {
    if (!s.col_reader) {
      continue;
    }
    for (const auto& col : s.reader->Columns()) {
      if (field_options &&
          field_options->GetFieldKind(col->Id()) == FieldKind::None) {
        continue;
      }
      if (seen_ids.insert(col->Id()).second) {
        ordered_cols.emplace_back(col->Id(), col);
      }
    }
  }
  return ordered_cols;
}

}  // namespace

std::vector<std::unique_ptr<ColumnReader>> ConcatInMemory(
  duckdb::DatabaseInstance& db, std::span<const MergeSource> sources,
  const IndexFieldOptions* field_options, TrackedAllocator<> alloc) {
  SDB_ASSERT(absl::c_none_of(
    sources, [](const MergeSource& s) { return s.reader->HasDeletes(); }));
  std::vector<std::unique_ptr<ColumnReader>> columns;
  std::vector<HotColumnPart> parts(sources.size());
  for (const auto& [id, first_col] : OrderedColumns(sources, field_options)) {
    for (size_t i = 0; i < sources.size(); ++i) {
      const auto& s = sources[i];
      parts[i] = {.column = s.reader->Column(id), .rows = s.alive_count};
    }
    const auto distinct = field_options
                            ? field_options->GetColumnOptions(id).distinct
                            : DistinctStats::None;
    columns.push_back(HotColumnReader::Concat(db, id, first_col->Type(),
                                              distinct, parts, alloc));
  }
  return columns;
}

bool MergeInto(std::span<const MergeSource> sources, ColWriter& output,
               const IndexFieldOptions* field_options,
               absl::FunctionRef<bool()> progress) {
  const auto ordered_cols = OrderedColumns(sources, field_options);
  if (ordered_cols.empty()) {
    return true;
  }

  const auto alloc = output.Allocator();
  TrackedVector<std::optional<ReadContext>> source_ctxs(sources.size(), alloc);
  for (size_t i = 0; i < sources.size(); ++i) {
    if (sources[i].col_reader) {
      source_ctxs[i].emplace(*sources[i].col_reader, alloc);
    }
  }

  DistinctMerger distinct_merger;
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  TrackedVector<TrackedVector<KeptWindow>> kept_cache{alloc};
  kept_cache.reserve(sources.size());
  for (size_t i = 0; i < sources.size(); ++i) {
    kept_cache.emplace_back(TrackedAllocator<KeptWindow>{alloc});
  }
  auto kept_for = [&](size_t si, const SegmentView& reader,
                      uint64_t pos) -> std::span<const duckdb::sel_t> {
    auto& windows = kept_cache[si];
    const size_t w = pos / STANDARD_VECTOR_SIZE;
    if (windows.size() <= w) {
      windows.resize(w + 1);
    }
    auto& slot = windows[w];
    if (!slot) {
      slot.emplace(kKeptWindowRows, alloc);
      const auto first_doc = static_cast<doc_id_t>(pos + doc_limits::min());
      slot->resize(MakeGenericDocsMask(reader.Deleted())
                     .FillLive(first_doc, STANDARD_VECTOR_SIZE, slot->data()));
    }
    return *slot;
  };
  uint32_t row_group_size = DEFAULT_ROW_GROUP_SIZE;
  if (field_options) {
    row_group_size = field_options->row_group_size;
  }
  auto plan = PlanRowGroups(sources, row_group_size);
  output.SetRowGroupStarts(std::move(plan.starts));
  for (const auto& [field_id_v, first_col] : ordered_cols) {
    const auto opts = field_options
                        ? field_options->GetColumnOptions(field_id_v)
                        : ColumnOptions{};

    auto& cw = output.OpenColumn(
      field_id_v, first_col->Type(),
      {
        .skip_validity = opts.skip_validity,
        .row_group_size = row_group_size,
        .compression = opts.compression,
        .codec_params =
          field_options ? field_options->CodecParams(opts) : ColCodecParams{},
      });
    const bool distinct = opts.distinct != DistinctStats::None;
    if (distinct) {
      distinct_merger.Begin(opts.distinct);
    }

    uint64_t out_doc = 0;
    std::optional<ColumnSource> from;
    for (size_t si = 0; si < sources.size(); ++si) {
      const auto& s = sources[si];
      const uint64_t source_target = out_doc + s.alive_count;
      const auto* col = s.col_reader ? s.reader->Column(field_id_v) : nullptr;
      if (!col) {
        out_doc = source_target;
        continue;
      }
      SDB_ASSERT(col->Type() == first_col->Type(),
                 "schema evolution between merge sources not supported");
      const bool has_mask = s.reader->HasDeletes();
      const bool stored = distinct && !has_mask && !col->Patched() &&
                          distinct_merger.MergeStored(*col);
      const bool merge_values = distinct && !stored;
      if (from) {
        from->Reset(*col, *source_ctxs[si]);
      } else {
        from.emplace(*col, *source_ctxs[si]);
      }
      const auto decode = [&](uint64_t first, uint64_t end) {
        auto& state = from->ScanAt(first);
        for (uint64_t pos = first; pos < end;) {
          if (!progress()) {
            return false;
          }
          const auto window = pos / STANDARD_VECTOR_SIZE * STANDARD_VECTOR_SIZE;
          const auto take = static_cast<duckdb::idx_t>(
            std::min<uint64_t>(end, window + STANDARD_VECTOR_SIZE) - pos);
          duckdb::idx_t kept = take;
          if (has_mask) {
            const auto offset = pos - window;
            kept = 0;
            for (const auto i : kept_for(si, *s.reader, window)) {
              if (i >= offset + take) {
                break;
              }
              if (i >= offset) {
                sel.set_index(kept++, static_cast<duckdb::idx_t>(i - offset));
              }
            }
          }
          if (kept == 0) {
            col->Skip(state, take);
            pos += take;
            continue;
          }
          auto& batch = from->Batch();
          col->Scan(state, batch, take);
          const auto emit = [&](const duckdb::Vector& values) {
            cw.Append(out_doc, values, kept);
            if (merge_values) {
              distinct_merger.MergeValues(values, kept);
            }
          };
          if (has_mask) {
            emit(duckdb::Vector{batch, sel, kept});
          } else {
            emit(batch);
          }
          out_doc += kept;
          pos += take;
        }
        return true;
      };
      const auto rows = col->RowCount();
      for (const auto& range : plan.ranges[si]) {
        const auto range_out = out_doc + range.live;
        const auto end = std::min(range.first + range.count, rows);
        if (range.first < end) {
          if (!merge_values && range.kept) {
            if (!cw.CopyRows(out_doc, *from, range.first, end - range.first,
                             progress)) {
              return false;
            }
          } else if (!decode(range.first, end)) {
            return false;
          }
        }
        out_doc = range_out;
      }
      SDB_ASSERT(out_doc == source_target);
    }

    cw.PadNullsTo(out_doc);

    if (distinct) {
      cw.SetDistinct(distinct_merger.Take());
    }
    cw.Finish();
  }
  return true;
}

}  // namespace irs
