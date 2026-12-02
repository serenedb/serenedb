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

#include <duckdb/common/fault_points.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <optional>
#include <utility>

#include "iresearch/formats/column/hot_column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/formats/piece_fields.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs {

WrittenSegment MakePiece(const SegmentDirectory& directory,
                         FileTracker& tracker, uint64_t id, doc_id_t docs,
                         std::vector<std::unique_ptr<ColumnReader>> columns,
                         SegmentNorms norms,
                         std::shared_ptr<SegmentIndex> index,
                         const PostingsWriter& postings,
                         std::shared_ptr<const DocumentMask> deleted) {
  uint64_t bytes = index->PieceBytes();
  for (const auto& column : columns) {
    bytes += utils::downCast<HotColumnReader>(*column).Bytes();
  }
  if (auto* file = tracker.OpenedFile()) {
    bytes += file->Finish().file;
    index->OpenPostings(postings.ReadInputs());
  }
  index->OpenNorms(std::move(norms));
  tracker.Remove();
  return {
    .segment =
      std::make_shared<const Segment>(id, docs, bytes,
                                      std::make_shared<const SegmentColumns>(
                                        directory.Db(), std::move(columns)),
                                      std::move(index)),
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
    _fields{
      InverterMemory{duckdb::BufferManager::GetBufferManager(_directory->Db())
                       .GetBufferAllocator(),
                     IResourceManager::gNoop}} {}

SegmentWriter::~SegmentWriter() { ResetState(); }

doc_id_t SegmentWriter::Begin(doc_id_t size) {
  SDB_ASSERT(size > 0);
  SDB_ENSURE(_docs + size <= doc_limits::kMaxDocs, "a segment of more than ",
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
  return _removed.ByteSize() + _fields.MemoryActive();
}

bool SegmentWriter::Remove(doc_id_t doc) noexcept {
  if (!doc_limits::valid(doc) || _docs <= doc - doc_limits::min()) {
    return false;
  }
  return _removed.Add(doc);
}

void SegmentWriter::Start(uint64_t id, uint64_t number) {
  ResetState();
  if (!_field_writer) {
    _field_writer = std::make_unique<term_dict::FieldWriter>(
      /*compaction=*/false);
  }
  const auto* active = ActiveFieldOptions();
  auto& tracker =
    _tracker.emplace(_directory->Db(), _directory->Fs(), _directory->Root(), id,
                     number, _directory->Released());
  _col_writer = std::make_unique<ColWriter>(_directory->Db(), tracker);
  _col_writer->SetDeferredSeal(_deferred);
  _col_writer->SetFieldOptions(active);
  _fields.SetNormsWriter(&_norms_writer.emplace(tracker));
  _fields.SetFieldOptions(active);
}

void SegmentWriter::Attach(std::shared_ptr<const Segment> base, uint64_t number,
                           Attachment attachment) {
  SDB_ASSERT(base && !base->InMemory() && number > base->Files().LastNumber());
  Start(base->Id(), number);
  _attachment = attachment;
  if (attachment.columns) {
    const auto starts = base->Columns().RowGroupStarts();
    _col_writer->SetRowGroupStarts({starts.begin(), starts.end()});
  } else {
    _col_writer.reset();
  }
  _base = std::move(base);
}

std::shared_ptr<const DocumentMask> SegmentWriter::TakeRemoved() {
  if (_removed.Empty()) {
    return nullptr;
  }
  return std::make_shared<const DocumentMask>(std::move(_removed).Finish());
}

WrittenSegment SegmentWriter::Flush() {
  SDB_ASSERT(_tracker && (_col_writer || _base));
  SDB_ASSERT(!_base || _docs == _base->Docs());
  _fields.FinalizeNorms();
  CopyColumns();
  std::shared_ptr<const SegmentColumns> columns;
  if (_col_writer) {
    _col_writer->Commit(_docs);
    columns = _col_writer->TakeReader();
    _col_writer.reset();
  }

  if (!_base || _attachment.index) {
    const Workers serial{duckdb::TaskScheduler::GetScheduler(_directory->Db())};
    const auto& workers = _options.workers ? *_options.workers : serial;
    IndexWriter idx{*_tracker};
    idx.BuildVectors(
      _base ? _base->Columns() : *columns, ActiveFieldOptions(), {},
      _directory->Hnsw(), workers, [] { return true; },
      [&](field_id id) { return Built(id); });
    auto norms = _norms_writer->Commit(_docs);
    if (_docs != 0) {
      FlushState state{
        .tracker = *_tracker,
        .norms = &norms.norms,
        .scorer = _options.scorer,
        .doc_count = _docs,
        .index = &idx,
        .clusters = idx.Clusters(),
      };
      try {
        _fields.Flush(*_field_writer, state);
      } catch (...) {
        _field_writer.reset();
        throw;
      }
    }
    idx.Commit(norms);
  }
  auto segment = OpenWritten(_directory, *_tracker, _docs, _base.get());
  WrittenSegment written{
    .segment = segment ? std::move(segment) : _base,
    .deleted = TakeRemoved(),
  };
  ResetState();
  return written;
}

WrittenSegment SegmentWriter::Seal() {
  SDB_ASSERT(_tracker && _col_writer && _docs != 0 && _copied_rows.empty() &&
             !_base);
  _fields.FinalizeNorms();
  auto norms = _norms_writer->Commit(_docs);
  std::vector<std::unique_ptr<ColumnReader>> columns;
  HotChunkStats stats;
  for (auto& column : _col_writer->Snapshot(_docs)) {
    columns.push_back(
      HotColumnReader::Make(_directory->Db(), std::move(column), &stats));
  }
  auto index = std::make_shared<SegmentIndex>();
  PieceFieldWriter field_writer{*index, /*compaction=*/false};
  FlushState state{.tracker = *_tracker, .doc_count = _docs};
  _fields.Flush(field_writer, state);
  auto written =
    MakePiece(*_directory, *_tracker, _tracker->Id(), _docs, std::move(columns),
              std::move(norms.norms), std::move(index), field_writer.Postings(),
              TakeRemoved());
  ResetState();
  return written;
}

void SegmentWriter::CopyRows(const SegmentView& source,
                             std::span<const field_id> columns, uint64_t first,
                             uint64_t count) {
  SDB_ASSERT(_copied_rows.empty() || absl::c_equal(_copied_columns, columns));
  if (_copied_rows.empty()) {
    _copied_columns.assign(columns.begin(), columns.end());
  } else if (auto& last = _copied_rows.back();
             &last.source.Base() == &source.Base() &&
             last.first + last.count == first) {
    last.count += count;
    return;
  }
  _copied_rows.push_back({.source = source, .first = first, .count = count});
}

void SegmentWriter::CopyColumns() {
  if (_copied_rows.empty()) {
    return;
  }
  SDB_ASSERT(_col_writer);
  SDB_ASSERT(absl::c_accumulate(_copied_rows, uint64_t{0},
                                [](uint64_t rows, const CopiedRows& run) {
                                  return rows + run.count;
                                }) == _docs);
  for (const auto id : _copied_columns) {
    ColumnWriter* writer = nullptr;
    std::optional<ReadContext> context;
    std::optional<ColumnSource> from;
    uint64_t row = 0;
    for (const auto& run : _copied_rows) {
      const auto* column = run.source.Column(id);
      if (column && run.first < column->RowCount()) {
        if (!writer) {
          writer = &_col_writer->OpenColumn(id, column->Type());
        }
        if (!from) {
          context.emplace(run.source.Base().Columns());
          from.emplace(*column, *context);
        } else if (&from->Column() != column) {
          context.emplace(run.source.Base().Columns());
          from->Reset(*column, *context);
        }
        [[maybe_unused]] const bool copied =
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
  _batch_first = doc_limits::eof();
  _fields.Reset();
  if (_col_writer) {
    _col_writer->Rollback();
    _col_writer.reset();
  }
  _norms_writer.reset();
  _copied_columns.clear();
  _copied_rows.clear();
  _base.reset();
  _attachment = {};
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
