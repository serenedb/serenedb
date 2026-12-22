////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/index/segment_writer.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/storage/buffer_manager.hpp>
#include <optional>
#include <utility>

#include "iresearch/formats/column/hot_column_reader.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/formats/piece_fields.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/flush_order.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs {

WrittenSegment MakePiece(FileTracker& tracker, uint64_t id, uint32_t docs,
                         std::shared_ptr<SegmentReader>&& reader,
                         SegmentNorms norms, PostingsInputs&& postings,
                         std::shared_ptr<const DocumentMask> deleted) {
  uint64_t bytes = tracker.Bytes() + reader->PieceBytes();
  for (const auto* column : reader->Columns()) {
    bytes += utils::downCast<HotColumnReader>(*column).Bytes();
  }
  reader->OpenPostings(std::move(postings));
  reader->OpenNorms(std::move(norms));
  tracker.Remove();
  return {
    .segment =
      std::make_shared<const Segment>(id, docs, bytes, std::move(reader)),
    .deleted = std::move(deleted),
  };
}

SegmentWriter::Batch::Batch(SegmentWriter& writer, doc_id_t size)
  : _writer{&writer}, _doc{writer.Begin(size)} {}

SegmentWriter::Batch::~Batch() noexcept {
  if (_writer) {
    _writer->Finish();
  }
}

SegmentWriter::SegmentWriter(std::shared_ptr<const SegmentDirectory> directory,
                             const SegmentWriterOptions& options)
  : _directory{std::move(directory)},
    _options{options},
    _fields{duckdb::BufferManager::GetBufferManager(_directory->Db())
              .GetBufferAllocator()} {
  SDB_ASSERT(!_options.sort || !_options.sort->empty());
}

SegmentWriter::~SegmentWriter() { ResetState(); }

doc_id_t SegmentWriter::Begin(doc_id_t size) {
  SDB_ASSERT(size > 0);
  SDB_ENSURE(size <= doc_limits::kMaxDocs - _docs, "a segment of more than ",
             doc_limits::kMaxDocs, " documents");
  _valid = true;
  _batch_first = LastDoc() + 1;
  _docs += size;
  return _batch_first;
}

void SegmentWriter::Finish() noexcept {
  if (!_valid) {
    Rollback();
  }
}

void SegmentWriter::Rollback() noexcept {
  if (const auto last = LastDoc(); _batch_first <= last) {
    _removed.AddRange(_batch_first, last + 1);
  }
  _valid = false;
}

size_t SegmentWriter::MemoryActive() const noexcept {
  const auto held = _removed.ByteSize() + _fields.MemoryActive();
  if (!Sorts() || !_col_writer) {
    return held;
  }
  const auto staged = _col_writer->Staged();
  const auto norms = _norms_writer ? _norms_writer->StagedBytes() : 0;
  const uint64_t rows = Docs();
  const auto sort = FlushOrderBytes(*_options.sort, *_col_writer, rows);
  if (sort == 0) {
    return held + staged.total + norms;
  }
  const auto order = rows * 2 * sizeof(doc_id_t);
  const auto largest = std::max<uint64_t>(staged.largest, norms);
  const auto columns = staged.total + norms + std::max(sort, largest + order);
  return held + std::max(columns, order + _fields.ReorderBytes());
}

bool SegmentWriter::Remove(doc_id_t doc) noexcept {
  if (!doc_limits::valid(doc) || _docs <= doc) {
    return false;
  }
  return _removed.Add(doc);
}

void SegmentWriter::Start(uint64_t id) {
  ResetState();
  _id = id;
  if (!_field_writer) {
    _field_writer = std::make_unique<term_dict::FieldWriter>(
      /*compaction=*/false);
  }
  const auto* active = ActiveFieldOptions();
  auto& tracker = _tracker.emplace(_directory->Fs(), _directory->Root(),
                                   FileName(id), 0, _directory->Released());
  _col_writer = std::make_unique<ColWriter>(_directory->Db(), tracker);
  _col_writer->SetFieldOptions(active);
  if (_options.columns_only) {
    _col_writer->SetIdle(_idle_columns);
  }
  _fields.SetNormsWriter(&_norms_writer.emplace(tracker));
  _fields.SetFieldOptions(active);
  SetDeferral();
}

void SegmentWriter::Keep(const Segment& base, SegmentPart part) {
  SDB_ASSERT(Started() && _docs == 0 && !_kept.from && !base.InMemory());
  _kept = {.from = &base, .part = part};
  if (part == SegmentPart::Columns) {
    _col_writer.reset();
  }
  SetDeferral();
}

void SegmentWriter::SetDeferral() noexcept {
  if (_col_writer) {
    _col_writer->SetDeferredSeal(_deferred || Sorts());
  }
  _norms_writer->SetDeferred(Sorts());
}

std::shared_ptr<const DocumentMask> SegmentWriter::TakeRemoved(
  const DocOrder& order) {
  if (_removed.Empty()) {
    return nullptr;
  }
  if (order.Empty()) {
    return std::make_shared<const DocumentMask>(std::move(_removed).Finish());
  }
  DocumentMaskBuilder sorted;
  std::move(_removed).Finish().ForEachRun([&](doc_id_t first, doc_id_t end) {
    order.MaskRows(sorted, first, end);
    return true;
  });
  return std::make_shared<const DocumentMask>(std::move(sorted).Finish());
}

WrittenSegment SegmentWriter::Flush() {
  SDB_ASSERT(_tracker && (_col_writer || KeepsColumns()));
  _fields.FinalizeNorms();
  SettleCopies();
  DocOrder order;
  std::shared_ptr<SegmentReader> columns;
  if (_col_writer) {
    if (Sorts()) {
      order = MakeDocOrder(FlushOrder(*_options.sort, *_col_writer, Docs()));
    }
    _col_writer->Commit(Docs(), order.new2old);
    columns = _col_writer->TakeReader();
    _col_writer.reset();
  }
  if (!order.Empty()) {
    _norms_writer->Reorder(Docs(), order.new2old);
  }

  IndexInputs index;
  if (!KeepsIndex() && !_options.columns_only) {
    const Workers serial{duckdb::TaskScheduler::GetScheduler(_directory->Db())};
    const auto& workers = _options.workers ? *_options.workers : serial;
    IndexWriter idx{*_tracker};
    idx.BuildVectors(KeepsColumns() ? _kept.from->Reader() : *columns,
                     ActiveFieldOptions(), {}, _directory->Hnsw(), workers,
                     [] { return true; });
    auto norms = _norms_writer->Commit(Docs());
    PostingsInputs postings;
    if (_docs != 0) {
      FlushState state{
        .tracker = *_tracker,
        .norms = &norms.norms,
        .scorer = _options.scorer,
        .doc_count = Docs(),
        .index = &idx,
        .clusters = idx.Clusters(),
      };
      try {
        _fields.Flush(*_field_writer, state, order);
      } catch (...) {
        _field_writer.reset();
        throw;
      }
      postings = _field_writer->TakePostings();
    }
    index = idx.Commit(std::move(postings), std::move(norms));
  }
  WrittenSegment written{
    .segment = OpenWritten(_directory, *_tracker, _id, _docs,
                           std::move(columns), std::move(index), _kept),
    .deleted = TakeRemoved(order),
    .fed_docs = std::move(order.old2doc),
  };
  ResetState();
  return written;
}

WrittenSegment SegmentWriter::Seal() {
  SDB_ASSERT(_tracker && _col_writer && _docs != 0 && _copied_rows.empty() &&
             !_kept.from);
  _fields.FinalizeNorms();
  auto norms = _norms_writer->Commit(Docs());
  auto staged = _col_writer->Snapshot(Docs());
  std::vector<std::unique_ptr<ColumnReader>> columns;
  columns.reserve(staged.size());
  HotChunkStats stats;
  for (auto& column : staged) {
    for (auto& chunk : column.chunks) {
      CertifyPayloads(chunk.data);
    }
    columns.push_back(
      HotColumnReader::Make(_directory->Db(), std::move(column), &stats));
  }
  auto reader =
    std::make_shared<SegmentReader>(_directory->Db(), std::move(columns));
  PieceFieldWriter field_writer{*reader, /*compaction=*/false};
  FlushState state{.tracker = *_tracker, .doc_count = Docs()};
  _fields.Flush(field_writer, state, {});
  auto written =
    MakePiece(*_tracker, _id, _docs, std::move(reader), std::move(norms.norms),
              field_writer.TakePostings(), TakeRemoved({}));
  ResetState();
  return written;
}

void SegmentWriter::CopyRows(const SegmentView& source,
                             std::span<const field_id> columns, uint64_t first,
                             uint64_t count) {
  SDB_ASSERT(_copied_rows.empty() || absl::c_equal(_copied_columns, columns));
  if (_copied_rows.empty()) {
    _copied_columns.assign(columns.begin(), columns.end());
    _copied_begin = _batch_first;
  } else if (auto& last = _copied_rows.back();
             &last.source.Base() == &source.Base() &&
             last.first + last.count == first) {
    last.count += count;
    return;
  }
  _copied_rows.push_back({.source = source, .first = first, .count = count});
}

void SegmentWriter::EndRowGroup() {
  if (!_col_writer) {
    return;
  }
  _col_writer->EndRowGroup(Docs(), _copied_rows.empty()
                                     ? std::span<const field_id>{}
                                     : _copied_columns);
}

bool SegmentWriter::TakeColumn(ColumnWriter& writer, const CopiedRows& run,
                               const ColumnReader& column, uint64_t row,
                               ReadContext& context) const {
  const auto& type = column.Type();
  const auto& reader = run.source.Base().Reader();
  if ((!type.IsNested() && type.id() != duckdb::LogicalTypeId::VARIANT) ||
      column.InMemory() || column.Patched() || run.first != 0 ||
      run.count != run.source.Docs() || run.count != column.RowCount() ||
      !_col_writer->KeepsRowGroups(row, run.count, reader.RowGroupStarts())) {
    return false;
  }
  const auto metas = reader.ColumnMetas();
  const auto meta = absl::c_find_if(metas, [&](const ColumnMeta& candidate) {
    return candidate.id == column.Id();
  });
  SDB_ASSERT(meta != metas.end());
  return writer.TakeColumn(row, *meta, run.count, context);
}

void SegmentWriter::SettleCopies() {
  if (_copied_rows.empty()) {
    return;
  }
  SDB_ASSERT(_col_writer);
  SDB_ASSERT(absl::c_accumulate(_copied_rows, _copied_begin,
                                [](uint64_t rows, const CopiedRows& run) {
                                  return rows + run.count;
                                }) == Docs());
  for (const auto id : _copied_columns) {
    ColumnWriter* writer = nullptr;
    std::optional<ReadContext> context;
    std::optional<ColumnSource> from;
    uint64_t row = _copied_begin;
    for (const auto& run : _copied_rows) {
      const auto* column = run.source.Column(id);
      if (column && run.first < column->RowCount()) {
        if (!writer) {
          writer = &_col_writer->OpenColumn(id, column->Type());
        }
        if (!from) {
          context.emplace(run.source.Base().Reader());
          from.emplace(*column, *context);
        } else if (&from->Column() != column) {
          context.emplace(run.source.Base().Reader());
          from->Reset(*column, *context);
        }
        [[maybe_unused]] const bool copied =
          TakeColumn(*writer, run, *column, row, *context) ||
          writer->CopyRows(row, *from, run.first,
                           std::min(run.count, column->RowCount() - run.first),
                           [] { return true; });
        SDB_ASSERT(copied);
      }
      row += run.count;
    }
    if (writer) {
      writer->PadNullsTo(row);
    }
  }
  _copied_rows.clear();
}

void SegmentWriter::SetFieldOptions(
  std::shared_ptr<const IndexFieldOptions> options) noexcept {
  if (!options) {
    return;
  }
  const auto* next = options.get();
  if (Started()) {
    if (_col_writer) {
      _col_writer->SetFieldOptions(next);
    }
    _fields.SetFieldOptions(next);
  }
  _field_options = std::move(options);
}

void SegmentWriter::ResetState() noexcept {
  _docs = 0;
  _removed.Clear();
  _batch_first = doc_limits::kEOF;
  _fields.Reset();
  if (_col_writer) {
    _col_writer->Rollback();
    _col_writer.reset();
  }
  _norms_writer.reset();
  _copied_columns.clear();
  _copied_rows.clear();
  _kept = {};
  if (_tracker) {
    _tracker->Remove();
    _tracker.reset();
  }
}

void SegmentWriter::Clear() noexcept {
  ResetState();
  _field_options.reset();
}

}  // namespace irs
