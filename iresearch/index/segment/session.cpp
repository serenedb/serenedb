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

#include "iresearch/index/segment/session.hpp"

#include <absl/cleanup/cleanup.h>

#include <utility>

#include "iresearch/index/column_info.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {

uint64_t NextSegmentId(std::atomic_uint64_t& ids) noexcept {
  return ids.fetch_add(1, std::memory_order_relaxed) + 1;
}

void ReserveSegmentId(std::atomic_uint64_t& ids, uint64_t id) noexcept {
  for (auto current = ids.load(std::memory_order_relaxed);
       current < id &&
       !ids.compare_exchange_weak(current, id, std::memory_order_relaxed);) {
  }
}

SegmentSession::SegmentSession(
  std::shared_ptr<const SegmentDirectory> directory,
  const SegmentWriterOptions& options, std::atomic_uint64_t& ids,
  SegmentLimits limits)
  : _directory{std::move(directory)},
    _options{options},
    _ids{&ids},
    _limits{limits} {}

SegmentWriter::Batch SegmentSession::Insert(doc_id_t batch) {
  SDB_ASSERT(Valid());
  if (!_writer) {
    _writer = std::make_unique<WriterState>(_directory, _options);
  }
  if (_writer->Started()) {
    if (_hot || _kept) {
      return SegmentWriter::Batch{*_writer, batch};
    }
    auto& pool = duckdb::BufferPool::Get();
    if (!_writer->unwritten) {
      _writer->unwritten.emplace();
      _writer->to_flush = {&pool.Root(), duckdb::MemoryTag::ALLOCATOR};
    }
    auto& unwritten = *_writer->unwritten;
    const auto memory = _writer->Memory();
    unwritten.Hold(memory.to_flush);
    _writer->to_flush.Resize(memory.to_flush - memory.held);
    for (bool has_asked = false; !unwritten.Asked() && !pool.MakeRoom();) {
      if (unwritten.AwaitFreed()) {
        continue;
      }
      if (has_asked) {
        break;
      }
      pool.Charge(pool.Root(), duckdb::MemoryTag::ALLOCATOR, 0);
      has_asked = true;
    }
    if (!unwritten.Asked() && !_writer->Full(_limits, batch, memory) &&
        CompatibleFieldOptions(_writer->ActiveFieldOptions(),
                               _field_options.get())) {
      _writer->SetFieldOptions(_field_options);
      return SegmentWriter::Batch{*_writer, batch};
    }
    FlushWriter();
  }
  _writer->SetFieldOptions(_field_options);
  _writer->SetDeferredColumns(_hot);
  _writer->Start(_hot ? _hot_id : NextSegmentId(*_ids));
  return SegmentWriter::Batch{*_writer, batch};
}

void SegmentSession::Keep(const Segment& base, SegmentPart part) {
  SDB_ASSERT(Valid() && !_hot);
  FlushWriter();
  if (!_writer) {
    _writer = std::make_unique<WriterState>(_directory, _options);
  }
  _writer->SetFieldOptions(_field_options);
  _writer->SetDeferredColumns(false);
  _writer->Start(NextSegmentId(*_ids));
  _writer->Keep(base, part);
  _kept = true;
}

void SegmentSession::CopyRows(const SegmentView& source,
                              std::span<const field_id> columns, uint64_t first,
                              uint64_t count) {
  SDB_ASSERT(_writer);
  _writer->CopyRows(source, columns, first, count);
}

void SegmentSession::FlushWriter() {
  if (!_writer || !_writer->Started()) {
    return;
  }
  _kept = false;
  if (_writer->unwritten) {
    _writer->unwritten->Free();
  }
  _writer->to_flush.Resize(0);
  absl::Cleanup clear = [&]() noexcept {
    _writer->Clear();
    _writer->unwritten.reset();
  };
  if (_writer->Docs() == 0) {
    return;
  }
  SDB_IF_FAILURE("SegmentSession::Flush") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  auto written = _writer->Flush();
  const uint32_t removed = written.deleted ? written.deleted->Count() : 0;
  if (written.segment->Docs() != removed) {
    _flushed.push_back(std::move(written));
  }
}

std::span<const WrittenSegment> SegmentSession::Flush(bool sync) {
  FlushWriter();
  if (sync) {
    SyncSegments(_flushed);
  }
  return _flushed;
}

WrittenSegment SegmentSession::Seal() {
  SDB_ASSERT(_writer && _hot);
  return _writer->Seal();
}

void SegmentSession::Abort() noexcept {
  _flushed.clear();
  _kept = false;
  if (_writer) {
    _writer->to_flush.Resize(0);
    _writer->Clear();
    _writer->unwritten.reset();
  }
}

void SegmentSession::SetHot(uint64_t id) noexcept {
  SDB_ASSERT(!_writer || !_writer->Started());
  _hot = true;
  _hot_id = id;
  ReserveSegmentId(*_ids, id);
}

}  // namespace irs
