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

#include "server/execution/dml/table_rewrite.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/index/storage_versions.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index/sink_rows.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/index/expression.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/full_scanner.hpp"
#include "server/storage/index_form.hpp"
#include "server/storage/keys/constraint_keys.hpp"
#include "server/storage/store.hpp"
#include "server/storage/store_version.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

constexpr auto kNoSlot = duckdb::DConstants::INVALID_INDEX;

template<typename Visit>
void ForEachRead(std::span<const ColumnId> columns, const NewColumn& added,
                 Visit&& visit) {
  duckdb::ExpressionIterator::VisitExpression<duckdb::BoundReferenceExpression>(
    *added.value, [&](const duckdb::BoundReferenceExpression& reference) {
      visit(columns[reference.Index()]);
    });
}

struct Rewrite {
  Rewrite(duckdb::ClientContext& context, const catalog::Object& table,
          std::span<const NewColumn> added, pg::ProgressMetrics* progress)
    : context{context},
      store{std::static_pointer_cast<search::Store>(table.running)},
      added{added},
      progress{progress} {
    irs::containers::FlatHashSet<ColumnId> known;
    for (const auto& column : added) {
      known.insert(column.storage);
    }
    const auto read = [&](ColumnId id, const duckdb::LogicalType& type) {
      if (known.insert(id).second) {
        column_ids.push_back(id);
        column_types.push_back(type);
      }
    };
    for (const auto& column :
         RowColumns(table.As<catalog::TableDefinition>())) {
      read(column.storage, column.type);
    }
    const auto layout = store->CurrentLayout();
    for (const auto* parts : {&layout->Committed(), &layout->Added()}) {
      for (const auto& column : parts->columns) {
        read(column.id, column.type);
      }
    }
  }

  duckdb::ClientContext& context;
  std::shared_ptr<search::Store> store;
  std::vector<ColumnId> column_ids;
  std::vector<duckdb::LogicalType> column_types;
  std::span<const NewColumn> added;
  pg::ProgressMetrics* progress;
};

struct RowSource {
  std::vector<irs::ColumnstoreProjection> projections;
  duckdb::DataChunk chunk;
  irs::ColFilterStateCache filter_states;
  duckdb::SelectionVector live{STANDARD_VECTOR_SIZE +
                               irs::doc_limits::kDocsSlack};
  std::vector<ColumnId> write_ids;
  std::vector<uint8_t> copied_slots;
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

std::vector<irs::field_id> StoredColumns(const search::IndexConfig& config) {
  std::vector<irs::field_id> columns;
  for (const auto& [id, field] : config.fields) {
    if (field.IsStored()) {
      columns.push_back(field.IsTermDict() ? id : config.ColumnOf(id));
    }
    if (field.HasTextDictionary() &&
        irs::field_limits::valid(field.synthetic_column) &&
        !field.features.HasFeatures(irs::IndexFeatures::Norm)) {
      columns.push_back(field.synthetic_column);
    }
  }
  return columns;
}

ColumnPlan PlanColumns(const Rewrite& rewrite,
                       const SearchSinkInsertBaseImpl& sink,
                       const search::IndexConfig& config,
                       std::optional<irs::SegmentPart> kept) {
  ColumnPlan plan;
  const bool index = kept != irs::SegmentPart::Index;
  for (const auto column : rewrite.column_ids) {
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
  if (kept == irs::SegmentPart::Index) {
    for (const auto column : StoredColumns(config)) {
      if (!config.table_columns.contains(column)) {
        plan.carried.push_back(column);
      }
    }
  }
  if (index) {
    std::vector<KeyRead> reads;
    for (const auto& expression : sink.IndexedExpressions()) {
      CollectReads(expression.Normalized(), reads);
    }
    for (const auto& key : sink.ConstraintKeys()) {
      plan.scanned.insert(key.Key().columns.begin(), key.Key().columns.end());
      reads.append_range(std::views::as_rvalue(key.ExpressionReads()));
    }
    for (const auto& read : reads) {
      plan.scanned.insert(read.column);
    }
  }
  for (const auto& column : rewrite.added) {
    ForEachRead(rewrite.column_ids, column,
                [&](ColumnId read) { plan.scanned.insert(read); });
  }
  return plan;
}

void AddComputed(const Rewrite& rewrite, RowSource& source,
                 std::span<const duckdb::idx_t> slots,
                 std::vector<duckdb::LogicalType> types) {
  auto& allocator = duckdb::Allocator::Get(rewrite.context);
  const auto visible = types.size();
  auto input_types = types;
  input_types.emplace_back(duckdb::LogicalType::BOOLEAN);
  source.input.InitializeEmpty(input_types);
  source.executor.emplace(rewrite.context);
  std::vector<duckdb::LogicalType> added_types;
  added_types.reserve(rewrite.added.size());
  irs::containers::ReserveMore(types, rewrite.added.size());
  for (const auto& [storage, value] : rewrite.added) {
    source.write_ids.push_back(storage);
    auto expression = value->Copy();
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundReferenceExpression>(
      expression, [&](duckdb::BoundReferenceExpression& reference, auto&) {
        const auto slot = slots[reference.Index()];
        SDB_ASSERT(slot != kNoSlot);
        reference.IndexMutable() = slot;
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

void Prepare(const Rewrite& rewrite, RowSource& source,
             const ColumnPlan* plan = nullptr) {
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::idx_t> slots(rewrite.column_ids.size(), kNoSlot);
  if (plan) {
    source.copied_slots.reserve(rewrite.column_ids.size() +
                                rewrite.added.size());
  }
  for (size_t i = 0; i != rewrite.column_ids.size(); ++i) {
    const auto column = rewrite.column_ids[i];
    if (plan) {
      const bool copied = plan->copied.contains(column);
      if (copied) {
        source.copied.push_back(column);
      }
      if (!plan->scanned.contains(column)) {
        continue;
      }
      source.copied_slots.push_back(copied);
    }
    slots[i] = types.size();
    source.projections.push_back(
      {.output_slot = types.size(), .column_id = column});
    source.write_ids.push_back(column);
    types.push_back(rewrite.column_types[i]);
  }
  if (plan) {
    source.copied.append_range(plan->carried);
    source.copied_slots.resize(types.size() + rewrite.added.size());
  }
  source.chunk.Initialize(duckdb::Allocator::Get(rewrite.context), types);
  source.run.InitializeEmpty(types);
  if (!rewrite.added.empty()) {
    AddComputed(rewrite, source, slots, std::move(types));
  }
}

template<typename Visit>
void ForEachRun(std::span<const duckdb::sel_t> rows, Visit&& visit) {
  for (size_t i = 0; i < rows.size();) {
    auto j = i + 1;
    while (j < rows.size() && rows[j] == rows[j - 1] + 1) {
      ++j;
    }
    visit(i, j);
    i = j;
  }
}

void CopyLiveRows(irs::SegmentSession& session, const irs::SegmentView& from,
                  std::span<const irs::field_id> columns, uint64_t row,
                  uint64_t count, std::span<const duckdb::sel_t> live) {
  if (live.empty()) {
    session.CopyRows(from, columns, row, count);
    return;
  }
  ForEachRun(live, [&](size_t begin, size_t end) {
    session.CopyRows(from, columns, row + live[begin], end - begin);
  });
}

duckdb::DataChunk& WithComputed(RowSource& source, duckdb::DataChunk& chunk) {
  if (!source.executor) {
    return chunk;
  }
  const auto read = chunk.ColumnCount();
  for (duckdb::idx_t i = 0; i != read; ++i) {
    source.input.data[i].Reference(chunk.data[i]);
  }
  source.input.data[read].Reference(source.visible);
  source.input.SetCardinalityUnsafe(chunk.size());
  source.added.Reset();
  source.executor->Execute(source.input, source.added);
  for (duckdb::idx_t i = 0; i != read; ++i) {
    source.written.data[i].Reference(chunk.data[i]);
  }
  for (duckdb::idx_t i = 0; i != source.added.ColumnCount(); ++i) {
    source.written.data[read + i].Reference(source.added.data[i]);
  }
  source.written.SetCardinalityUnsafe(chunk.size());
  return source.written;
}

struct Range {
  const irs::SegmentView* segment = nullptr;
  uint64_t begin = 0;
  uint64_t end = 0;
  const irs::DocumentMask* hidden = nullptr;
};

uint64_t FeedRange(const Rewrite& rewrite, const Range& range,
                   RowSource& source, SearchSinkInsertBaseImpl& sink,
                   irs::SegmentSession* session = nullptr, bool index = true) {
  std::optional<irs::DocsMask<irs::MaskKind::Mixed>> mask;
  if (range.hidden && source.executor) {
    mask.emplace(irs::MakeGenericDocsMask(range.hidden));
  }
  uint64_t fed = 0;
  ScanLiveRows(
    rewrite.context, *range.segment, range.begin, range.end, source.projections,
    source.filter_states, source.live, source.chunk,
    [&](duckdb::DataChunk& chunk, uint64_t row,
        std::span<const duckdb::sel_t> live) {
      if (source.executor) {
        const uint32_t first = row;
        auto flags =
          duckdb::FlatVector::Writer<bool>(source.visible, chunk.size());
        for (duckdb::idx_t i = 0; i != chunk.size(); ++i) {
          flags.WriteValue(!mask ||
                           !mask->Test(first + (live.empty() ? i : live[i])));
        }
      }
      WriteChunkToSearchSink(sink, WithComputed(source, chunk),
                             source.write_ids, source.copied_slots, index);
      if (!source.copied.empty()) {
        SDB_ASSERT(session);
        CopyLiveRows(*session, *range.segment, source.copied, row, chunk.size(),
                     live);
      }
      fed += chunk.size();
      return true;
    });
  return fed;
}

uint64_t FeedInPlace(const Rewrite& rewrite, const irs::SegmentView& segment,
                     RowSource& source, SearchSinkInsertBaseImpl& sink,
                     irs::SegmentSession& session) {
  uint64_t next = 0;
  const auto skip = [&](uint64_t row) {
    if (row != next) {
      session.Insert(static_cast<irs::doc_id_t>(row - next));
      next = row;
    }
  };
  const auto write = [&](duckdb::DataChunk& rows, uint64_t row) {
    skip(row);
    WriteChunkToSearchSink(sink, rows, source.write_ids);
    next = row + rows.size();
  };
  uint64_t fed = 0;
  ScanLiveRows(rewrite.context, segment, 0, segment.Docs(), source.projections,
               source.filter_states, source.live, source.chunk,
               [&](duckdb::DataChunk& chunk, uint64_t row,
                   std::span<const duckdb::sel_t> live) {
                 if (live.empty()) {
                   write(chunk, row);
                 }
                 ForEachRun(live, [&](size_t begin, size_t end) {
                   source.run.Slice(chunk, begin, end);
                   write(source.run, row + live[begin]);
                 });
                 fed += chunk.size();
                 return true;
               });
  skip(segment.Docs());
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
  return absl::c_accumulate(
    column.DataBlocks(), uint64_t{0},
    [](uint64_t bytes, const auto& block) { return bytes + block.byte_size; });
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

class KeepPlan {
 public:
  KeepPlan(const Rewrite& rewrite, const search::Layout& before,
           const search::Layout& layout)
    : _layout{layout},
      _part{rewrite.added.empty() ? irs::SegmentPart::Columns
                                  : irs::SegmentPart::Index} {
    if (_part == irs::SegmentPart::Index) {
      return;
    }
    const auto& config = *layout.Config();
    _stored = StoredColumns(config);
    for (const auto column : rewrite.column_ids) {
      const auto options = config.GetColumnOptions(column);
      if (before.HasColumn(column)) {
        const auto known = before.Config()->GetColumnOptions(column);
        _changes_codec |= options.compression != known.compression ||
                          options.compression_level != known.compression_level;
      }
      if (options.distinct != irs::DistinctStats::None) {
        _distinct.push_back(column);
      }
    }
  }

  irs::SegmentPart Part() const noexcept { return _part; }

  bool Keeps(const search::StoreEntry& entry) const {
    SDB_IF_FAILURE("search_backfill_rewrites_all") { return false; }
    const auto& segment = *entry.segment;
    if (segment.InMemory() ||
        segment.Entry().version != irs::BuildVersions().written) {
      return false;
    }
    const auto kinds = segment.Files().kinds;
    if (_part == irs::SegmentPart::Index) {
      return (kinds & irs::kIndexFiles) != 0 && HoldsTerms(*entry.holds);
    }
    if (_changes_codec) {
      return false;
    }
    if ((kinds & irs::kColumnFiles) == 0 || !HoldsColumns(*entry.holds)) {
      return false;
    }
    if (_stored.empty() && _distinct.empty()) {
      return true;
    }
    const auto& columns = segment.Reader();
    return absl::c_all_of(
             _stored,
             [&](irs::field_id id) { return columns.HasColumn(id); }) &&
           absl::c_all_of(_distinct, [&](irs::field_id id) {
             const auto* column = columns.Column(id);
             return !column || column->Distinct();
           });
  }

 private:
  bool HoldsTerms(const search::Numbers& holds) const {
    return absl::c_all_of(
      std::array{&_layout.Committed(), &_layout.Added()},
      [&](const search::LayoutParts* parts) {
        return absl::c_all_of(parts->indexes,
                              [&](const search::LayoutIndex& index) {
                                return absl::c_all_of(
                                  index.form->fields, [&](const auto& field) {
                                    return holds.Has(field.first);
                                  });
                              }) &&
               absl::c_all_of(parts->keys, [&](const search::KeySpec& spec) {
                 return holds.Has(spec.key.field);
               });
      });
  }

  bool HoldsColumns(const search::Numbers& holds) const {
    return absl::c_all_of(_layout.Added().filled, [&](irs::field_id column) {
      return holds.Has(column);
    });
  }

  const search::Layout& _layout;
  irs::SegmentPart _part;
  bool _changes_codec = false;
  std::vector<irs::field_id> _stored;
  std::vector<irs::field_id> _distinct;
};

struct Piece {
  Range range;
  const search::StoreEntry* entry = nullptr;
};

struct Assignment {
  std::vector<Piece> pieces;
  std::vector<Member> kept;
};

struct Slice {
  RowSource source;
  RowSource kept_source;
  irs::SegmentSession session;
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
  for (const auto& [range, entry] : slice.work.pieces) {
    const auto& segment = *range.segment;
    const auto* mask = segment.Deleted();
    const auto removed = [&](uint64_t from, uint64_t to) -> uint64_t {
      return mask ? mask->CountInRange(from, to) : 0;
    };
    const uint64_t begin = range.begin - removed(0, range.begin);
    const uint64_t live =
      begin + (range.end - range.begin) - removed(range.begin, range.end);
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
          .mask = entry->deleted,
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
  const auto total = absl::c_accumulate(
    group, uint64_t{0},
    [](uint64_t cost, const Member& member) { return cost + member.Cost(); });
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
          .range = {member.segment, row, end, member.hidden},
          .entry = member.entry,
        });
      }
      row = end;
    }
  }
  return out;
}

class FeedSlice final : public duckdb::BaseExecutorTask {
 public:
  FeedSlice(duckdb::TaskExecutor& executor, const Rewrite& rewrite,
            Slice& slice, irs::SegmentPart kept)
    : BaseExecutorTask{executor},
      _rewrite{rewrite},
      _slice{slice},
      _kept{kept} {}

  duckdb::TaskExecutionResult ExecuteTaskStep() final {
    const auto& work = _slice.work;
    uint64_t fed = 0;
    if (_next < work.pieces.size()) {
      fed = FeedRange(_rewrite, work.pieces[_next++].range, _slice.source,
                      *_slice.sink, &_slice.session);
    } else if (const auto k = _next - work.pieces.size();
               k < work.kept.size()) {
      ++_next;
      if (k == 0) {
        _slice.rewritten = _slice.session.Flush(false).size();
      }
      fed = Rebuild(work.kept[k]);
    } else {
      SDB_WAIT_ON_FAILURE("pause_search_backfill_fed");
      _slice.flushed = _slice.session.Flush(true);
      if (work.kept.empty()) {
        _slice.rewritten = _slice.flushed.size();
      }
      return duckdb::TaskExecutionResult::TASK_FINISHED;
    }
    if (_rewrite.progress) {
      _rewrite.progress->AddTuples(static_cast<int64_t>(fed));
      SDB_WAIT_ON_FAILURE("pause_create_index_mid_build");
    }
    _rewrite.context.InterruptCheck();
    return duckdb::TaskExecutionResult::TASK_NOT_FINISHED;
  }

  std::string TaskType() const final { return "TableRewriteSlice"; }

 private:
  uint64_t Rebuild(const Member& member) {
    const auto& segment = *member.segment;
    _slice.session.Keep(segment.Base(), _kept);
    if (_kept == irs::SegmentPart::Columns) {
      return FeedInPlace(_rewrite, segment, _slice.kept_source, *_slice.sink,
                         _slice.session);
    }
    const irs::SegmentView all{segment.Base(), nullptr, segment.Patches(),
                               segment.FirstRow()};
    FeedRange(_rewrite, {&all, 0, all.Docs(), member.hidden},
              _slice.kept_source, *_slice.sink, &_slice.session, false);
    return segment.LiveDocs();
  }

  const Rewrite& _rewrite;
  Slice& _slice;
  irs::SegmentPart _kept;
  size_t _next = 0;
};

class GroupRewrite {
 public:
  GroupRewrite(const Rewrite& rewrite, const search::StaleSegments& stale,
               std::vector<Member> group, irs::SegmentPart part)
    : _rewrite{rewrite},
      _layout{*stale.layout},
      _group{std::move(group)},
      _part{part},
      _in_order{IsParallelUnsafe(rewrite.context, *_layout.Config()) ||
                absl::c_any_of(rewrite.added, [](const NewColumn& column) {
                  return column.value->IsParallelUnsafe();
                })} {
    MakeSlices();
    Assign();
  }

  std::shared_ptr<const search::StoreVersion> Run() {
    absl::Cleanup abort = [this] { Abort(); };
    Feed();
    SDB_WAIT_ON_FAILURE("pause_search_backfill_before_swap");
    std::vector<search::SegmentReplacement> replacements;
    for (const auto& slice : _slices) {
      AppendReplacements(*slice, replacements);
    }
    auto state = Swap(std::move(replacements));
    Abort();
    SDB_PARK_ONCE_ON_FAILURE("pause_search_backfill_before_publish");
    return state;
  }

 private:
  size_t CountSlices() const {
    if (_in_order) {
      return 1;
    }
    const auto rows = absl::c_accumulate(
      _group, uint64_t{0}, [](uint64_t docs, const Member& member) {
        return docs + member.segment->Docs();
      });
    const uint64_t slice_rows =
      std::max<uint64_t>(1, _layout.Options().row_group_size);
    return std::clamp<uint64_t>(
      (rows + slice_rows - 1) / slice_rows, 1,
      duckdb::TaskScheduler::QueryThreads(_rewrite.context));
  }

  void MakeSlices() {
    const auto count = CountSlices();
    std::optional<ColumnPlan> plan;
    _slices.reserve(count);
    for (size_t i = 0; i != count; ++i) {
      auto& slice = *_slices.emplace_back(std::make_unique<Slice>());
      slice.session = _rewrite.store->Session(_layout);
      slice.sink = MakeTableSink(slice.session, _layout, _rewrite.context);
      if (!plan) {
        plan = PlanColumns(_rewrite, *slice.sink, *_layout.Config(), {});
      }
      Prepare(_rewrite, slice.source, &*plan);
    }
  }

  void Assign() {
    const auto plan =
      PlanColumns(_rewrite, *_slices.front()->sink, *_layout.Config(), _part);
    PriceMembers(_group, _part, plan.scanned, _slices.size());
    auto assignment =
      CutPieces(_group, _slices.size(), _slices.front()->source.copied);
    irs::containers::FlatHashSet<const irs::SegmentView*> kept;
    for (size_t i = 0; i != _slices.size(); ++i) {
      auto& slice = *_slices[i];
      slice.work = std::move(assignment[i]);
      if (slice.work.kept.empty()) {
        continue;
      }
      Prepare(_rewrite, slice.kept_source, &plan);
      for (const auto& member : slice.work.kept) {
        kept.insert(member.segment);
      }
    }
    _unfolded.reserve(_group.size());
    _replaced.reserve(_group.size());
    for (const auto& member : _group) {
      const auto* view = member.segment;
      if (_part == irs::SegmentPart::Columns && view->Patches() &&
          kept.contains(view)) {
        view = &_unfolded.emplace_back(view->Base(), view->Deleted(), nullptr,
                                       view->FirstRow());
      }
      _replaced.push_back(view);
    }
  }

  void Feed() {
    auto& context = _rewrite.context;
    auto& scheduler = irs::Runtime::Get().Scheduler();
    duckdb::TaskExecutor executor{
      scheduler, _in_order
                   ? scheduler.CreateAccount(duckdb::SchedulerClass::DRIVER)
                   : context.GetSchedulerAccount()};
    for (const auto& slice : _slices) {
      if (!slice->work.pieces.empty() || !slice->work.kept.empty()) {
        executor.ScheduleTask(
          std::make_unique<FeedSlice>(executor, _rewrite, *slice, _part));
      }
    }
    executor.WorkOnTasks();
  }

  std::shared_ptr<const search::StoreVersion> Swap(
    std::vector<search::SegmentReplacement> replacements) {
    try {
      return _rewrite.store->ReplaceSegments(_replaced, _layout,
                                             std::move(replacements));
    } catch (const std::exception& e) {
      irs::pg::ThrowWithContext(
        absl::StrCat("index build: failed to swap in the rebuilt segments of "
                     "table ",
                     _rewrite.store->GetId()),
        e);
    }
  }

  void Abort() {
    for (const auto& slice : _slices) {
      slice->session.Abort();
    }
  }

  const Rewrite& _rewrite;
  const search::Layout& _layout;
  std::vector<Member> _group;
  irs::SegmentPart _part;
  bool _in_order;
  std::vector<std::unique_ptr<Slice>> _slices;
  std::vector<irs::SegmentView> _unfolded;
  std::vector<const irs::SegmentView*> _replaced;
};

void AddLiveRows(irs::DocRemovalBuilder& positions, size_t index, uint64_t row,
                 uint64_t count, std::span<const duckdb::sel_t> live) {
  if (live.empty()) {
    positions.AddRange(index, row, row + count);
    return;
  }
  ForEachRun(live, [&](size_t begin, size_t end) {
    positions.AddRange(index, row + live[begin], row + live[end - 1] + 1);
  });
}

void ReinsertPatched(
  duckdb::ClientContext& context, const catalog::Object& table,
  absl::FunctionRef<bool(const search::SegmentPatch&)> take) {
  auto& writes = ConnectionContext::Get(context).Transaction().Writes();
  const auto store = std::static_pointer_cast<search::Store>(table.running);
  std::optional<SearchSinkTable> sink;
  std::optional<RowSource> source;
  SearchSinkRows rows;
  irs::DocRemovalBuilder positions;
  writes.TakePatches(
    context, *store, take,
    [&](const search::StoreVersion& version, size_t index,
        const irs::DocumentMask& docs) {
      if (!source) {
        sink.emplace(context, table);
        source.emplace();
        for (const auto column : sink->column_ids) {
          source->projections.push_back(
            {.output_slot = source->projections.size(), .column_id = column});
        }
        source->chunk.Initialize(duckdb::Allocator::Get(context), sink->types);
      }
      irs::DocumentMask::Cursor cursor{docs};
      std::array<irs::MaskRun, 64> runs;
      while (const auto count = cursor.ReadRuns(runs)) {
        for (const auto& run : std::span{runs}.first(count)) {
          ScanLiveRows(context, version.Segments()[index], run.min, run.max + 1,
                       source->projections, source->filter_states, source->live,
                       source->chunk,
                       [&](duckdb::DataChunk& chunk, uint64_t row,
                           std::span<const duckdb::sel_t> live) {
                         rows.Append(context, *sink, chunk);
                         AddLiveRows(positions, index, row, chunk.size(), live);
                         return true;
                       });
        }
      }
    });
  if (positions.Empty()) {
    return;
  }
  writes.AddRemoval(context, store, std::move(positions));
  rows.Combine(context, *sink);
  FinishSearchSink(context, *sink);
}

struct ReadColumns {
  ReadColumns(const catalog::TableDefinition& table,
              const search::LayoutChange& change,
              std::span<const NewColumn> added) {
    std::vector<ColumnId> stored;
    stored.reserve(table.columns.size());
    for (const auto& column : RowColumns(table)) {
      stored.push_back(column.storage);
    }
    for (const auto& column : added) {
      ForEachRead(stored, column, [&](ColumnId read) { columns.insert(read); });
    }
    for (const auto& index : change.indexes) {
      const auto& form = *index->As<catalog::IndexDefinition>().form;
      for (const auto& key : form.keys) {
        all |= !key.expression.empty();
        columns.insert(key.column);
      }
      if (form.unique) {
        columns.insert(form.unique->predicate_columns.begin(),
                       form.unique->predicate_columns.end());
      }
    }
    if (change.table) {
      for (const auto& constraint : change.table->constraints) {
        if (constraint.type != catalog::Constraint::Type::NotNull) {
          for (const auto column : constraint.columns) {
            columns.insert(ColumnOf(*change.table, column)->storage);
          }
        }
      }
    }
  }

  bool Has(irs::field_id column) const {
    return all || columns.contains(column);
  }

  irs::containers::FlatHashSet<ColumnId> columns;
  bool all = false;
};

using HiddenRows =
  irs::containers::FlatHashMap<uint64_t,
                               std::shared_ptr<const irs::DocumentMask>>;

HiddenRows HiddenIn(const Rewrite& rewrite) {
  HiddenRows hidden;
  if (rewrite.added.empty()) {
    return hidden;
  }
  const auto read = ConnectionContext::Get(rewrite.context)
                      .Transaction()
                      .Writes()
                      .LatestView(rewrite.context, *rewrite.store);
  for (const auto& entry : read.Version().entries) {
    if (entry->deleted) {
      hidden.try_emplace(entry->Id(), entry->deleted);
    }
  }
  return hidden;
}

std::vector<Member> MembersOf(const search::StaleSegments& stale,
                              const KeepPlan& keep, const HiddenRows& hidden) {
  const auto& version = *stale.version;
  const auto* first = version.Segments().data();
  std::vector<Member> group;
  group.reserve(stale.claim.Segments().size());
  for (const auto* segment : stale.claim.Segments()) {
    const auto& entry = *version.entries[segment - first];
    const auto masked = hidden.find(segment->Id());
    group.push_back({
      .segment = segment,
      .entry = &entry,
      .hidden =
        masked == hidden.end() ? segment->Deleted() : masked->second.get(),
      .keep = keep.Keeps(entry),
    });
  }
  return group;
}

}  // namespace

void RewriteTable(duckdb::ClientContext& context, const catalog::Object& table,
                  const search::LayoutChange& change,
                  std::span<const NewColumn> added,
                  pg::ProgressMetrics* progress) {
  auto& transaction = ConnectionContext::Get(context).Transaction();
  auto& writes = transaction.Writes();
  {
    const ReadColumns read{table.As<catalog::TableDefinition>(), change, added};
    ReinsertPatched(context, table, [&](const search::SegmentPatch& patch) {
      return absl::c_any_of(patch.fields, [&](const irs::FieldPatch& field) {
        return read.Has(field.field);
      });
    });
  }
  const auto before = transaction.ClaimLayout(table, change);
  const Rewrite rewrite{context, table, added, progress};
  auto& store = *rewrite.store;
  const auto hidden = HiddenIn(rewrite);
  {
    RowSource source;
    Prepare(rewrite, source);
    writes.RewriteOwn(context, rewrite.store,
                      [&](const irs::SegmentView& segment, uint64_t begin,
                          uint64_t end, SearchSinkInsertBaseImpl& sink) {
                        FeedRange(rewrite, {&segment, begin, end}, source,
                                  sink);
                      });
  }
  const auto group_bytes =
    duckdb::Settings::Get<duckdb::SearchBackfillGroupBytesSetting>(context);
  bool counted = false;
  while (const auto stale = store.ClaimStale(context, group_bytes)) {
    if (progress && !counted) {
      pg::ProgressMetrics::Set(progress->tuples_total,
                               static_cast<int64_t>(stale->live));
      counted = true;
    }
    const KeepPlan keep{rewrite, *before, *stale->layout};
    if (keep.Part() == irs::SegmentPart::Columns) {
      stale->version->Open();
    }
    writes.Rewritten(rewrite.store,
                     GroupRewrite{rewrite, *stale,
                                  MembersOf(*stale, keep, hidden), keep.Part()}
                       .Run());
    SDB_IF_FAILURE("crash_after_search_backfill_group") {
      SDB_IMMEDIATE_ABORT();
    }
  }
}

}  // namespace sdb::connector
