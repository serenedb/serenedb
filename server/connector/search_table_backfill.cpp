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

#include "connector/search_table_backfill.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/formats/column/merge.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/storage_versions.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/task_executor.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/planner/expression/bound_case_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/error_mapping.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <iterator>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/transaction.h"
#include "connector/constraint_keys.h"
#include "connector/full_scanner.h"
#include "connector/index_expression.hpp"
#include "connector/search_sink_rows.h"
#include "connector/search_sink_writer.hpp"
#include "pg/connection_context.h"
#include "pg/progress_registry.h"
#include "query/config_variable_names.h"
#include "search/store.h"
#include "search/store_version.h"
#include "search/writes.h"

namespace sdb::connector {
namespace {

struct RowSource {
  std::vector<irs::ColumnstoreProjection> projections;
  duckdb::DataChunk chunk;
  irs::ColFilterStateCache filter_states;
  duckdb::SelectionVector live{STANDARD_VECTOR_SIZE +
                               irs::doc_limits::kDocsSlack};
  std::vector<ColumnId> write_ids;
  std::vector<irs::field_id> copied;
  std::vector<std::unique_ptr<duckdb::Expression>> expressions;
  std::optional<duckdb::ExpressionExecutor> executor;
  duckdb::DataChunk input;
  duckdb::Vector visible{duckdb::LogicalType::BOOLEAN};
  duckdb::DataChunk added;
  duckdb::DataChunk written;
  duckdb::DataChunk run;
};

struct ColumnPlan {
  irs::containers::FlatHashSet<ColumnId> scanned;
  irs::containers::FlatHashSet<ColumnId> copied;
  std::vector<ColumnId> carried;
};

std::vector<irs::field_id> StoredColumns(
  const catalog::InvertedIndexConfig& config) {
  std::vector<irs::field_id> columns;
  for (const auto& [id, field] : config.fields) {
    if (field.IsStored()) {
      columns.push_back(id);
    }
    if (field.HasTextDictionary() &&
        irs::field_limits::valid(field.synthetic_column) &&
        !field.features.HasFeatures(irs::IndexFeatures::Norm)) {
      columns.push_back(field.synthetic_column);
    }
  }
  return columns;
}

ColumnPlan PlanColumns(const SearchSinkInsertBaseImpl& sink,
                       const catalog::InvertedIndexConfig& config,
                       const SearchBackfillTarget& target,
                       std::optional<irs::SegmentPart> kept) {
  ColumnPlan plan;
  const bool index = kept != irs::SegmentPart::Index;
  for (const auto column : target.column_ids) {
    if (kept == irs::SegmentPart::Columns) {
      if (!sink.TermFieldsForColumn(column).empty()) {
        plan.scanned.insert(column);
      }
      continue;
    }
    if (config.GetColumnOptions(column).distinct != irs::DistinctStats::None) {
      plan.scanned.insert(column);
      continue;
    }
    plan.copied.insert(column);
    if (index && !sink.TermFieldsForColumn(column).empty()) {
      plan.scanned.insert(column);
    }
  }
  if (kept != irs::SegmentPart::Columns) {
    irs::containers::FlatHashSet<ColumnId> written{target.column_ids.begin(),
                                                   target.column_ids.end()};
    written.insert(target.added_ids.begin(), target.added_ids.end());
    for (const auto column : config.table_columns) {
      if (!written.contains(column)) {
        plan.carried.push_back(column);
      }
    }
  }
  if (kept == irs::SegmentPart::Index) {
    for (const auto column : StoredColumns(config)) {
      if (!config.table_columns.contains(column)) {
        plan.carried.push_back(column);
      }
    }
  }
  if (index) {
    std::vector<KeyRead> expression_reads;
    for (const auto& expression : sink.IndexedExpressions()) {
      CollectReads(*expression.normalized_expr, expression_reads);
    }
    for (const auto& key : sink.ConstraintKeys()) {
      plan.scanned.insert(key.Key().columns.begin(), key.Key().columns.end());
      absl::c_move(key.ExpressionReads(), std::back_inserter(expression_reads));
    }
    for (const auto& read : expression_reads) {
      plan.scanned.insert(read.column);
    }
  }
  for (const auto& expression : target.added) {
    duckdb::ExpressionIterator::VisitExpression<
      duckdb::BoundReferenceExpression>(
      *expression, [&](const duckdb::BoundReferenceExpression& reference) {
        plan.scanned.insert(target.column_ids[reference.Index()]);
      });
  }
  return plan;
}

// In place: RowSource owns a DataChunk and a selection vector, neither
// copyable.
void InitRowSource(duckdb::ClientContext& context,
                   const SearchBackfillTarget& target, RowSource& source,
                   const ColumnPlan* plan = nullptr) {
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::idx_t> slots(target.column_ids.size(),
                                   duckdb::DConstants::INVALID_INDEX);
  for (size_t i = 0; i < target.column_ids.size(); ++i) {
    const auto column = target.column_ids[i];
    if (plan && plan->copied.contains(column)) {
      source.copied.push_back(column);
    }
    if (plan && !plan->scanned.contains(column)) {
      continue;
    }
    slots[i] = types.size();
    source.projections.emplace_back(irs::ColumnstoreProjection{
      .output_slot = types.size(), .column_id = column});
    source.write_ids.push_back(column);
    types.push_back(target.column_types[i]);
  }
  if (plan) {
    absl::c_copy(plan->carried, std::back_inserter(source.copied));
  }
  auto& allocator = duckdb::Allocator::Get(context);
  source.chunk.Initialize(allocator, types);
  source.run.InitializeEmpty(types);
  if (target.added.empty()) {
    return;
  }
  source.write_ids.insert(source.write_ids.end(), target.added_ids.begin(),
                          target.added_ids.end());
  const auto visible = types.size();
  auto input_types = types;
  input_types.push_back(duckdb::LogicalType::BOOLEAN);
  source.input.InitializeEmpty(input_types);
  source.executor.emplace(context);
  std::vector<duckdb::LogicalType> added_types;
  added_types.reserve(target.added.size());
  irs::containers::ReserveMore(types, target.added.size());
  for (const auto& added : target.added) {
    auto expression = added->Copy();
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundReferenceExpression>(
      expression, [&](duckdb::BoundReferenceExpression& reference, auto&) {
        SDB_ASSERT(slots[reference.Index()] !=
                   duckdb::DConstants::INVALID_INDEX);
        reference.IndexMutable() = slots[reference.Index()];
      });
    const auto type = expression->GetReturnType();
    auto& guarded = source.expressions.emplace_back(
      std::make_unique<duckdb::BoundCaseExpression>(
        std::make_unique<duckdb::BoundReferenceExpression>(
          duckdb::LogicalType::BOOLEAN, visible),
        std::move(expression),
        std::make_unique<duckdb::BoundConstantExpression>(
          duckdb::Value{type})));
    source.executor->AddExpression(*guarded);
    added_types.push_back(type);
    types.push_back(type);
  }
  source.added.Initialize(allocator, added_types);
  source.written.InitializeEmpty(types);
}

void CopyLiveRows(irs::SegmentSession& trx, const irs::SegmentView& from,
                  std::span<const irs::field_id> columns, uint64_t row,
                  uint64_t count, std::span<const duckdb::sel_t> live) {
  if (live.empty()) {
    trx.CopyRows(from, columns, row, count);
    return;
  }
  for (size_t i = 0; i < live.size();) {
    auto j = i + 1;
    while (j < live.size() && live[j] == live[j - 1] + 1) {
      ++j;
    }
    trx.CopyRows(from, columns, row + live[i], j - i);
    i = j;
  }
}

duckdb::DataChunk& Rewritten(RowSource& source, duckdb::DataChunk& chunk) {
  if (!source.executor) {
    return chunk;
  }
  const auto read = chunk.ColumnCount();
  for (duckdb::idx_t i = 0; i < read; ++i) {
    source.input.data[i].Reference(chunk.data[i]);
  }
  source.input.data[read].Reference(source.visible);
  source.input.SetCardinalityUnsafe(chunk.size());
  source.added.Reset();
  source.executor->Execute(source.input, source.added);
  for (duckdb::idx_t i = 0; i < read; ++i) {
    source.written.data[i].Reference(chunk.data[i]);
  }
  for (duckdb::idx_t i = 0; i < source.added.ColumnCount(); ++i) {
    source.written.data[read + i].Reference(source.added.data[i]);
  }
  source.written.SetCardinalityUnsafe(chunk.size());
  return source.written;
}

// Feeds every live row of `sub` in [begin, end) into `sink`. A range with
// deletes is scanned in full and sliced down to the unmasked rows, which keeps
// this off the scan operator's hit-batching machinery.
uint64_t FeedSegment(duckdb::ClientContext& context,
                     const irs::SegmentView& sub, uint64_t begin, uint64_t end,
                     RowSource& source, SearchSinkInsertBaseImpl& sink,
                     const SearchBackfillTarget& target,
                     irs::SegmentSession* trx = nullptr, bool index = true,
                     const irs::DocumentMask* deleted = nullptr) {
  std::optional<irs::DocsMask<irs::MaskKind::Mixed>> mask;
  if (deleted && source.executor) {
    mask.emplace(irs::MakeGenericDocsMask(deleted));
  }
  uint64_t fed = 0;
  ScanLiveRows(
    context, sub, begin, end, source.projections, source.filter_states,
    source.live, source.chunk,
    [&](duckdb::DataChunk& chunk, uint64_t row,
        std::span<const duckdb::sel_t> live) {
      if (source.executor) {
        const uint32_t first = row;
        auto flags =
          duckdb::FlatVector::Writer<bool>(source.visible, chunk.size());
        for (duckdb::idx_t i = 0; i < chunk.size(); ++i) {
          flags.WriteValue(!mask ||
                           !mask->Test(first + (live.empty() ? i : live[i])));
        }
      }
      WriteChunkToSearchSink(sink, Rewritten(source, chunk), source.write_ids,
                             target.table_id, context, source.copied, index);
      if (!source.copied.empty()) {
        SDB_ASSERT(trx);
        CopyLiveRows(*trx, sub, source.copied, row, chunk.size(), live);
      }
      fed += chunk.size();
      return true;
    });
  return fed;
}

uint64_t FeedInPlace(duckdb::ClientContext& context,
                     const irs::SegmentView& sub, RowSource& source,
                     SearchSinkInsertBaseImpl& sink,
                     const SearchBackfillTarget& target,
                     irs::SegmentSession& trx) {
  uint64_t next = 0;
  const auto skip = [&](uint64_t row) {
    if (row != next) {
      trx.Insert(static_cast<irs::doc_id_t>(row - next));
      next = row;
    }
  };
  const auto write = [&](duckdb::DataChunk& rows, uint64_t row) {
    skip(row);
    WriteChunkToSearchSink(sink, rows, source.write_ids, target.table_id,
                           context);
    next = row + rows.size();
  };
  uint64_t fed = 0;
  ScanLiveRows(context, sub, 0, sub.Docs(), source.projections,
               source.filter_states, source.live, source.chunk,
               [&](duckdb::DataChunk& chunk, uint64_t row,
                   std::span<const duckdb::sel_t> live) {
                 if (live.empty()) {
                   write(chunk, row);
                 }
                 for (size_t i = 0; i < live.size();) {
                   auto j = i + 1;
                   while (j < live.size() && live[j] == live[j - 1] + 1) {
                     ++j;
                   }
                   source.run.Slice(chunk, i, j);
                   write(source.run, row + live[i]);
                   i = j;
                 }
                 fed += chunk.size();
                 return true;
               });
  skip(sub.Docs());
  return fed;
}

struct Member {
  uint64_t Cost() const noexcept { return keep ? kept : full; }

  const irs::SegmentView* segment = nullptr;
  const search::StoreEntry* entry = nullptr;
  const irs::DocumentMask* hidden = nullptr;
  bool keep = false;
  uint64_t kept = 1;
  uint64_t full = 1;
};

uint64_t ColumnBytes(const irs::ColumnReader& column) noexcept {
  uint64_t bytes = 0;
  for (const auto& block : column.DataBlocks()) {
    bytes += block.byte_size;
  }
  return bytes;
}

uint64_t PartBytes(const irs::SegmentFiles& files, uint8_t kinds) noexcept {
  uint64_t bytes = 0;
  irs::ForEachSetBit(kinds, [&](uint32_t bit) { bytes += files.sizes[bit]; });
  return bytes;
}

void PriceMembers(std::span<Member> group, irs::SegmentPart part,
                  const irs::containers::FlatHashSet<ColumnId>& inverted,
                  size_t slices) {
  uint64_t total = 0;
  for (auto& member : group) {
    const auto& segment = member.segment->Base();
    const auto& files = segment.Files();
    const auto columns = PartBytes(files, irs::kColumnFiles);
    if (part == irs::SegmentPart::Index) {
      member.kept = columns;
      member.full = columns + PartBytes(files, irs::kIndexFiles);
    } else {
      uint64_t input = 0;
      if (member.keep) {
        for (const auto id : inverted) {
          if (const auto* column = segment.Reader().Column(id)) {
            input += ColumnBytes(*column);
          }
        }
      }
      member.kept = input;
      member.full = input + columns;
    }
    member.kept = std::max<uint64_t>(member.kept, 1);
    member.full = std::max(member.full, member.kept);
    total += member.Cost();
  }
  std::vector<Member*> eligible;
  for (auto& member : group) {
    if (member.keep) {
      eligible.push_back(&member);
    }
  }
  absl::c_sort(eligible, [](const Member* lhs, const Member* rhs) {
    return lhs->kept > rhs->kept;
  });
  for (auto* member : eligible) {
    const auto cut = total - member->kept + member->full;
    if (member->kept * slices <= cut) {
      break;
    }
    member->keep = false;
    total = cut;
  }
}

struct KeepPlan {
  irs::SegmentPart part = irs::SegmentPart::Columns;
  std::vector<irs::field_id> stored;
  std::vector<irs::field_id> distinct;
};

std::vector<irs::field_id> DistinctColumns(
  const catalog::InvertedIndexConfig& config,
  std::span<const ColumnId> columns) {
  std::vector<irs::field_id> distinct;
  for (const auto column : columns) {
    if (config.GetColumnOptions(column).distinct != irs::DistinctStats::None) {
      distinct.push_back(column);
    }
  }
  return distinct;
}

bool Keeps(const KeepPlan& plan, const irs::SegmentView& view) {
  SDB_IF_FAILURE("search_backfill_rewrites_all") { return false; }
  const auto& segment = view.Base();
  if (segment.InMemory() ||
      segment.Entry().version != irs::BuildVersions().written) {
    return false;
  }
  const auto kinds = segment.Files().kinds;
  if (plan.part == irs::SegmentPart::Index) {
    return (kinds & irs::kIndexFiles) != 0;
  }
  if ((kinds & irs::kColumnFiles) == 0) {
    return false;
  }
  if (plan.stored.empty() && plan.distinct.empty()) {
    return true;
  }
  const auto& columns = segment.Reader();
  return absl::c_all_of(
           plan.stored,
           [&](irs::field_id id) { return columns.HasColumn(id); }) &&
         absl::c_all_of(plan.distinct, [&](irs::field_id id) {
           const auto* column = columns.Column(id);
           return !column || column->Distinct();
         });
}

struct Piece {
  const irs::SegmentView* segment = nullptr;
  const search::StoreEntry* entry = nullptr;
  const irs::DocumentMask* hidden = nullptr;
  uint64_t begin = 0;
  uint64_t end = 0;
};

struct Assignment {
  std::vector<Piece> pieces;
  std::vector<Member> kept;
};

struct Slice {
  RowSource source;
  RowSource kept_source;
  irs::SegmentSession trx;
  std::unique_ptr<SearchSinkInsertBaseImpl> sink;
  Assignment work;
  std::span<const irs::WrittenSegment> flushed;
  size_t rewritten = 0;
};

void AppendReplacements(const Slice& slice,
                        std::vector<search::SegmentReplacement>& out) {
  const auto rewritten = slice.flushed.first(slice.rewritten);
  const auto first = out.size();
  irs::containers::ReserveMore(out, rewritten.size());
  for (const auto& flushed : rewritten) {
    out.push_back({.written = flushed});
  }
  size_t i = 0;
  uint64_t used = 0;
  for (const auto& piece : slice.work.pieces) {
    const auto& segment = *piece.segment;
    const auto* mask = piece.segment->Deleted();
    const auto removed = [&](uint64_t from, uint64_t to) -> uint64_t {
      return mask ? mask->CountInRange(from, to) : 0;
    };
    const uint64_t begin = piece.begin - removed(0, piece.begin);
    const uint64_t live =
      begin + (piece.end - piece.begin) - removed(piece.begin, piece.end);
    for (uint64_t rank = begin; rank < live;) {
      SDB_ENSURE(i < rewritten.size(),
                 "index build: fed more rows than its segments hold");
      const auto& flushed = rewritten[i];
      const uint64_t docs = flushed.segment->Docs();
      const auto take = std::min(live - rank, docs - used);
      const std::span<const irs::doc_id_t> fed_docs = flushed.fed_docs;
      const uint32_t rank_begin = rank;
      const uint32_t rank_end = rank + take;
      const uint32_t base = used;
      irs::AppendDocMaps(
        {
          .source = segment.Id(),
          .mask = piece.entry->deleted,
          .rank_begin = rank_begin,
          .rank_end = rank_end,
          .base = base,
        },
        fed_docs.empty() ? fed_docs : fed_docs.subspan(used, take),
        out[first + i].absorbed);
      rank += take;
      used += take;
      if (used == docs) {
        ++i;
        used = 0;
      }
    }
  }
  SDB_ENSURE(i == rewritten.size(),
             "index build: fed fewer rows than its segments hold");
  const auto kept = slice.flushed.subspan(slice.rewritten);
  SDB_ENSURE(kept.size() == slice.work.kept.size(),
             "index build: a kept segment was not rebuilt");
  irs::containers::ReserveMore(out, kept.size());
  for (size_t k = 0; k != kept.size(); ++k) {
    const auto& segment = *slice.work.kept[k].segment;
    out.push_back({
      .written = kept[k],
      .absorbed = {{
        .source = segment.Id(),
        .rank_begin = 0,
        .rank_end = segment.Docs(),
      }},
    });
  }
}

bool StartsBlock(const irs::ColumnReader& column, uint64_t row) {
  return row >= column.RowCount() || column.InMemory() ||
         column.DataBlocks().empty() || column.Locate(row).begin == row;
}

uint64_t BlockBoundaryNear(const irs::SegmentView& columns,
                           std::span<const irs::field_id> copied, uint64_t row,
                           uint64_t docs) {
  const irs::ColumnReader* coarsest = nullptr;
  for (const auto id : copied) {
    const auto* column = columns.Column(id);
    if (column && !column->InMemory() && !column->DataBlocks().empty() &&
        row < column->RowCount() &&
        (!coarsest ||
         column->DataBlocks().size() < coarsest->DataBlocks().size())) {
      coarsest = column;
    }
  }
  if (!coarsest) {
    return row;
  }
  const auto common = [&](uint64_t at) {
    return absl::c_all_of(copied, [&](irs::field_id id) {
      const auto* column = columns.Column(id);
      return !column || StartsBlock(*column, at);
    });
  };
  const auto window = coarsest->Locate(row);
  auto down = window.begin;
  auto up = std::min(window.end, docs);
  for (;;) {
    const bool lower = row - down <= up - row;
    if (const auto at = lower ? down : up; common(at)) {
      return at;
    }
    if (lower) {
      down = coarsest->Locate(down - 1).begin;
    } else {
      up = up < coarsest->RowCount() ? std::min(coarsest->Locate(up).end, docs)
                                     : docs;
    }
  }
}

std::vector<Assignment> CutPieces(std::span<const Member> group, size_t slices,
                                  std::span<const irs::field_id> copied) {
  uint64_t total = 0;
  for (const auto& member : group) {
    total += member.Cost();
  }
  struct Cut {
    size_t member = 0;
    uint64_t row = 0;
  };
  std::vector<Cut> cuts;
  cuts.reserve(slices - 1);
  uint64_t start = 0;
  for (size_t m = 0; m != group.size(); ++m) {
    const auto& member = group[m];
    const uint64_t docs = member.segment->Docs();
    const auto cost = member.Cost();
    for (auto target = (cuts.size() + 1) * total / slices;
         cuts.size() + 1 < slices && target < start + cost;
         target = (cuts.size() + 1) * total / slices) {
      const auto at = target - start;
      if (member.keep) {
        cuts.push_back({m, at < cost - at ? 0 : docs});
      } else {
        const auto row = static_cast<uint64_t>(static_cast<double>(at) /
                                               static_cast<double>(cost) *
                                               static_cast<double>(docs));
        cuts.push_back(
          {m, BlockBoundaryNear(*member.segment, copied, row, docs)});
      }
    }
    start += cost;
  }
  cuts.resize(slices - 1, {group.size(), 0});
  std::vector<Assignment> out(slices);
  size_t slice = 0;
  for (size_t m = 0; m != group.size(); ++m) {
    const auto& member = group[m];
    const uint64_t docs = member.segment->Docs();
    for (uint64_t row = 0; row < docs;) {
      while (slice < cuts.size() &&
             (cuts[slice].member < m ||
              (cuts[slice].member == m && cuts[slice].row <= row))) {
        ++slice;
      }
      const auto end = slice < cuts.size() && cuts[slice].member == m
                         ? std::min(docs, cuts[slice].row)
                         : docs;
      if (member.keep && row == 0 && end == docs) {
        out[slice].kept.push_back(member);
      } else {
        out[slice].pieces.push_back({
          .segment = member.segment,
          .entry = member.entry,
          .hidden = member.hidden,
          .begin = row,
          .end = end,
        });
      }
      row = end;
    }
  }
  return out;
}

struct FeedSliceTask final : duckdb::BaseExecutorTask {
  FeedSliceTask(duckdb::TaskExecutor& executor_in,
                duckdb::ClientContext& context_in,
                const SearchBackfillTarget& target_in, Slice& slice_in,
                irs::SegmentPart kept_in, bool insertion_order_in,
                pg::ProgressMetrics* progress_in)
    : BaseExecutorTask{executor_in},
      context{context_in},
      target{target_in},
      slice{slice_in},
      kept{kept_in},
      insertion_order{insertion_order_in},
      progress{progress_in} {}

  duckdb::TaskExecutionResult ExecuteTaskStep() final {
    const auto& work = slice.work;
    uint64_t fed = 0;
    if (next < work.pieces.size()) {
      const auto& piece = work.pieces[next];
      if (insertion_order && next != 0 &&
          piece.segment > work.pieces[next - 1].segment + 1) {
        slice.trx.Flush(false);
      }
      ++next;
      fed = FeedSegment(context, *piece.segment, piece.begin, piece.end,
                        slice.source, *slice.sink, target, &slice.trx, true,
                        piece.hidden);
    } else if (const auto k = next - work.pieces.size(); k < work.kept.size()) {
      ++next;
      if (k == 0) {
        slice.rewritten = slice.trx.Flush(false).size();
      }
      fed = Rebuild(work.kept[k]);
    } else {
      SDB_WAIT_ON_FAILURE("pause_search_backfill_fed");
      // On the worker, like SereneDBSearchInsert::Combine: serialising this
      // tail costs more than the feeding it follows.
      slice.flushed = slice.trx.Flush(true);
      if (work.kept.empty()) {
        slice.rewritten = slice.flushed.size();
      }
      return duckdb::TaskExecutionResult::TASK_FINISHED;
    }
    if (progress) {
      progress->AddTuples(static_cast<int64_t>(fed));
      SDB_WAIT_ON_FAILURE("pause_create_index_mid_build");
    }
    context.InterruptCheck();
    return duckdb::TaskExecutionResult::TASK_NOT_FINISHED;
  }

  std::string TaskType() const final { return "SearchBackfillSlice"; }

  uint64_t Rebuild(const Member& member) {
    const auto& sub = *member.segment;
    slice.trx.Keep(sub.Base(), kept);
    if (kept == irs::SegmentPart::Columns) {
      return FeedInPlace(context, sub, slice.kept_source, *slice.sink, target,
                         slice.trx);
    }
    const irs::SegmentView all{sub.Base(), nullptr, sub.Patches(),
                               sub.FirstRow()};
    FeedSegment(context, all, 0, all.Docs(), slice.kept_source, *slice.sink,
                target, &slice.trx, false, member.hidden);
    return sub.LiveDocs();
  }

  duckdb::ClientContext& context;
  const SearchBackfillTarget& target;
  Slice& slice;
  irs::SegmentPart kept;
  bool insertion_order;
  pg::ProgressMetrics* progress;
  size_t next = 0;
};

// Rewrites one group of stale segments into fresh ones and swaps them in.
std::shared_ptr<const search::StoreVersion> RebuildGroup(
  duckdb::ClientContext& context, const SearchBackfillTarget& target,
  std::span<Member> group, const KeepPlan& keep,
  pg::ProgressMetrics* progress) {
  auto& shard = *target.shard;
  uint64_t rows = 0;
  for (const auto& member : group) {
    rows += member.segment->Docs();
  }
  const bool parallel_unsafe = absl::c_any_of(
    target.added, [](const auto& added) { return added->IsParallelUnsafe(); });
  const uint64_t slice_rows = std::max<uint64_t>(1, shard.RowGroupSize());
  const auto slice_count = parallel_unsafe
                             ? size_t{1}
                             : static_cast<size_t>(std::clamp<uint64_t>(
                                 (rows + slice_rows - 1) / slice_rows, 1,
                                 duckdb::TaskScheduler::QueryThreads(context)));

  // Built here, never on a worker: the sink factory reads the catalog and
  // InitRowSource takes the context allocator.
  const auto config = shard.Config();
  std::vector<std::unique_ptr<Slice>> slices;
  slices.reserve(slice_count);
  std::optional<ColumnPlan> plan;
  for (size_t k = 0; k < slice_count; ++k) {
    auto slice = std::make_unique<Slice>();
    slice->trx = shard.Session();
    slice->sink =
      MakeSearchTableInsertSink(slice->trx, shard, *target.catalog, context)
        .sink;
    if (!plan) {
      plan = PlanColumns(*slice->sink, *config, target, std::nullopt);
    }
    InitRowSource(context, target, slice->source, &*plan);
    slices.push_back(std::move(slice));
  }
  const auto kept_plan =
    PlanColumns(*slices.front()->sink, *config, target, keep.part);
  PriceMembers(group, keep.part, kept_plan.scanned, slice_count);
  auto assignment =
    CutPieces(group, slice_count, slices.front()->source.copied);
  irs::containers::FlatHashSet<const irs::SegmentView*> kept;
  for (size_t k = 0; k < slice_count; ++k) {
    auto& slice = *slices[k];
    slice.work = std::move(assignment[k]);
    if (slice.work.kept.empty()) {
      continue;
    }
    InitRowSource(context, target, slice.kept_source, &kept_plan);
    for (const auto& member : slice.work.kept) {
      kept.insert(member.segment);
    }
  }
  std::vector<irs::SegmentView> unfolded;
  unfolded.reserve(group.size());
  std::vector<const irs::SegmentView*> replaced;
  replaced.reserve(group.size());
  for (const auto& member : group) {
    const auto* view = member.segment;
    if (keep.part == irs::SegmentPart::Columns && view->Patches() &&
        kept.contains(view)) {
      view = &unfolded.emplace_back(view->Base(), view->Deleted(), nullptr,
                                    view->FirstRow());
    }
    replaced.push_back(view);
  }

  const auto abort_all = [&slices] {
    for (auto& slice : slices) {
      slice->trx.Abort();
    }
  };
  // Abort is idempotent: this covers every throwing path, and is a no-op once
  // the swap below has released them in order.
  absl::Cleanup abort_slices = abort_all;

  {
    auto& scheduler = duckdb::TaskScheduler::GetScheduler(context);
    duckdb::TaskExecutor executor{
      scheduler, parallel_unsafe
                   ? scheduler.CreateAccount(duckdb::SchedulerClass::DRIVER)
                   : context.GetSchedulerAccount()};
    const bool insertion_order = shard.InsertionOrder();
    for (auto& slice : slices) {
      if (slice->work.pieces.empty() && slice->work.kept.empty()) {
        continue;
      }
      executor.ScheduleTask(
        std::make_unique<FeedSliceTask>(executor, context, target, *slice,
                                        keep.part, insertion_order, progress));
    }
    executor.WorkOnTasks();
  }

  // Parks the build with this group read and flushed but not yet swapped in --
  // the window every mid-build delete has to survive, and the one where the
  // swap carries it through the absorbed doc maps.
  SDB_WAIT_ON_FAILURE("pause_search_backfill_before_swap");

  std::vector<search::SegmentReplacement> adopted;
  for (const auto& slice : slices) {
    AppendReplacements(*slice, adopted);
  }
  std::shared_ptr<const search::StoreVersion> published;
  try {
    published = shard.ReplaceSegments(replaced, std::move(adopted));
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(
      absl::StrCat(
        "index build: failed to swap in the rebuilt segments of table ",
        target.table_id),
      e);
  }
  abort_all();
  SDB_PARK_ONCE_ON_FAILURE("pause_search_backfill_before_publish");
  shard.WriteOut();
  return published;
}

void AddLiveRows(irs::DocRemovalBuilder& positions, size_t index, uint64_t row,
                 uint64_t count, std::span<const duckdb::sel_t> live) {
  const auto add = [&](uint64_t first, uint64_t end) {
    positions.AddRange(index, first, end);
  };
  if (live.empty()) {
    add(row, row + count);
    return;
  }
  for (size_t i = 0; i < live.size();) {
    auto j = i + 1;
    while (j < live.size() && live[j] == live[j - 1] + 1) {
      ++j;
    }
    add(row + live[i], row + live[j - 1] + 1);
    i = j;
  }
}

void RewritePatches(duckdb::ClientContext& context,
                    const SearchBackfillTarget& target,
                    absl::FunctionRef<bool(const search::SegmentPatch&)> take) {
  auto& writes = ConnectionContext::Get(context).Transaction().SearchTxn();
  SearchSinkTable table{.store = target.shard,
                        .catalog = target.catalog,
                        .table_id = target.table_id,
                        .column_ids = target.column_ids,
                        .types = target.column_types,
                        .buffer_bytes = target.shard->InlineRowsMax()};
  SearchSinkRows rows;
  irs::DocRemovalBuilder positions;
  std::optional<RowSource> source;
  writes.TakePatches(
    context, *target.shard, take,
    [&](const search::StoreVersion& reader, size_t index,
        const irs::DocumentMask& docs) {
      if (!source) {
        InitRowSource(context, target, source.emplace());
      }
      irs::DocumentMask::Cursor cursor{docs};
      std::array<irs::MaskRun, 64> runs;
      while (const auto count = cursor.ReadRuns(runs)) {
        for (const auto& run : std::span{runs}.first(count)) {
          ScanLiveRows(context, reader.Segments()[index], run.min, run.max + 1,
                       source->projections, source->filter_states, source->live,
                       source->chunk,
                       [&](duckdb::DataChunk& chunk, uint64_t row,
                           std::span<const duckdb::sel_t> live) {
                         rows.Append(context, table, chunk);
                         AddLiveRows(positions, index, row, chunk.size(), live);
                         return true;
                       });
        }
      }
    });
  if (positions.Empty()) {
    return;
  }
  writes.AddRemoval(context, target.shard, std::move(positions));
  rows.Combine(context, table, writes);
  FinishSearchSink(context, table, writes);
}

}  // namespace

uint64_t SearchBackfillGroupBytes(duckdb::ClientContext& context) {
  duckdb::Value group_bytes;
  if (context.TryGetCurrentSetting(
        duckdb::Identifier{kSearchBackfillGroupBytesSetting}, group_bytes) &&
      !group_bytes.IsNull()) {
    return group_bytes.GetValue<uint64_t>();
  }
  return uint64_t{1} << 30;
}

void RunSearchTableBackfill(duckdb::ClientContext& context,
                            const SearchBackfillTarget& target,
                            pg::ProgressMetrics* progress) {
  SDB_ASSERT(target.shard);
  auto& shard = *target.shard;

  irs::containers::FlatHashSet<ColumnId> read;
  for (const auto& expression : target.added) {
    duckdb::ExpressionIterator::VisitExpression<
      duckdb::BoundReferenceExpression>(
      *expression, [&](const duckdb::BoundReferenceExpression& reference) {
        read.insert(target.column_ids[reference.Index()]);
      });
  }
  const auto config = target.added.empty() ? shard.Config() : nullptr;
  RewritePatches(context, target, [&](const search::SegmentPatch& patch) {
    return absl::c_any_of(patch.fields, [&](const irs::FieldPatch& field) {
      return config ? config->ReadsColumn(field.field)
                    : read.contains(field.field);
    });
  });
  shard.WriteOut();
  const auto floor = shard.ArmCompactionFloor(context);

  // Groups by byte budget: peak disk is ~2x one group, and each publish is
  // proportional to one group rather than the table. A zero budget is "no
  // limit" -- one group, one swap, the whole table's worth of peak disk.
  const bool unlimited = target.group_bytes == 0;
  bool counted = false;
  auto& connection = ConnectionContext::Get(context);
  auto& transaction = connection.Transaction();
  const auto newer = [&] {
    return connection.IsStableSnapshot() &&
           shard.LastWrite() > transaction.Snapshot();
  };
  const bool adopt = !target.added.empty() || !newer();
  irs::containers::FlatHashMap<uint64_t,
                               std::shared_ptr<const irs::DocumentMask>>
    hidden;
  if (!target.added.empty()) {
    const auto visible = transaction.SearchTxn().LatestView(context, shard);
    for (const auto& entry : visible.Version().entries) {
      if (entry->deleted) {
        hidden.try_emplace(entry->Id(), entry->deleted);
      }
    }
  }
  KeepPlan keep{
    .part = target.added.empty() ? irs::SegmentPart::Columns
                                 : irs::SegmentPart::Index,
  };
  if (keep.part == irs::SegmentPart::Columns) {
    const auto config = shard.Config();
    keep.stored = StoredColumns(*config);
    keep.distinct = DistinctColumns(*config, target.column_ids);
  }
  std::shared_ptr<const search::StoreVersion> rebuilt;
  // One group per pass, and the reader that named it dies with the pass: it
  // references every segment it can see, so holding it across groups would
  // keep the ones already swapped out unreclaimable and make the budget above
  // bound nothing. A straddler that committed after the version bump shows up
  // on a later pass as a sub-floor segment; loop until none do.
  for (;;) {
    const auto reader = shard.BuildSnapshot();
    if (keep.part == irs::SegmentPart::Columns) {
      reader->Open();
    }
    std::vector<Member> group;
    bool full = false;
    uint64_t live = 0;
    uint64_t bytes = 0;
    const auto segments = reader->Segments();
    for (size_t i = 0; i != segments.size(); ++i) {
      const auto& sub = segments[i];
      if (sub.Id() > floor.Floor()) {
        continue;
      }
      live += sub.LiveDocs();
      const bool apart = reader->insertion_order && !group.empty() &&
                         (group.back().segment + 1 != &sub ||
                          absl::c_binary_search(reader->gaps, i));
      full = full || apart || (!unlimited && bytes >= target.group_bytes);
      if (!full) {
        const auto masked = hidden.find(sub.Id());
        group.push_back({
          .segment = &sub,
          .entry = reader->entries[i].get(),
          .hidden =
            masked != hidden.end() ? masked->second.get() : sub.Deleted(),
          .keep = Keeps(keep, sub),
        });
        bytes += sub.Base().Bytes();
      }
    }
    if (group.empty()) {
      break;
    }
    if (progress && !counted) {
      // Exact, unlike the transactional path's planner estimate.
      pg::ProgressMetrics::Set(progress->tuples_total,
                               static_cast<int64_t>(live));
      counted = true;
    }
    if (adopt && !rebuilt) {
      transaction.ReleaseVersions(target.shard);
    }
    rebuilt = RebuildGroup(context, target, group, keep, progress);
    SDB_IF_FAILURE("crash_after_search_backfill_group") {
      SDB_IMMEDIATE_ABORT();
    }
  }
  RewriteOwnRows(context, target);
  if (adopt && rebuilt) {
    transaction.SearchTxn().Rebuilt(target.shard, std::move(rebuilt), newer());
  }
}

void TakeOverRows(duckdb::ClientContext& context, const SearchSinkTable& table,
                  SearchSinkWriter& writer, std::span<const SegmentRows> rows) {
  const SearchBackfillTarget target{
    .shard = table.store,
    .catalog = table.catalog,
    .table_id = table.table_id,
    .column_ids = table.column_ids,
    .column_types = table.types,
  };
  const auto plan =
    PlanColumns(*writer.sink, *writer.config, target, std::nullopt);
  RowSource source;
  InitRowSource(context, target, source, &plan);
  auto& trx = *writer.trx;
  trx.EndRowGroup();
  for (const auto& [segment, begin, end] : rows) {
    const auto starts = irs::SourceRowGroupStarts(
      {
        .reader = &segment,
        .col_reader = &segment.Base().Reader(),
        .alive_count = segment.Docs(),
      },
      table.store->RowGroupSize());
    auto next = absl::c_upper_bound(starts, begin);
    for (auto row = begin; row < end;) {
      context.InterruptCheck();
      const auto stop = next == starts.end() ? end : std::min(end, *next++);
      FeedSegment(context, segment, row, stop, source, *writer.sink, target,
                  &trx);
      trx.EndRowGroup();
      row = stop;
    }
    trx.SettleCopies();
  }
}

void RewriteOwnRows(duckdb::ClientContext& context,
                    const SearchBackfillTarget& target) {
  RowSource source;
  InitRowSource(context, target, source);
  ConnectionContext::Get(context).Transaction().SearchTxn().RewriteOwn(
    context, target.shard, *target.catalog,
    [&](const irs::SegmentView& sub, SearchSinkInsertBaseImpl& sink) {
      FeedSegment(context, sub, 0, sub.Docs(), source, sink, target);
    });
}

}  // namespace sdb::connector
