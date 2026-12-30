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

#include <atomic>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/segment/writer.hpp"
#include "iresearch/io/buffer/pool_reservation.hpp"
#include "iresearch/io/buffer/releasable_memory.hpp"

namespace irs {

uint64_t NextSegmentId(std::atomic_uint64_t& ids) noexcept;
void ReserveSegmentId(std::atomic_uint64_t& ids, uint64_t id) noexcept;

class SegmentSession {
 public:
  SegmentSession() = default;
  SegmentSession(std::shared_ptr<const SegmentDirectory> directory,
                 const SegmentWriterOptions& options, std::atomic_uint64_t& ids,
                 SegmentLimits limits);
  SegmentSession(SegmentSession&&) noexcept = default;
  SegmentSession& operator=(SegmentSession&&) noexcept = default;

  bool Valid() const noexcept { return static_cast<bool>(_ids); }

  SegmentWriter::Batch Insert(doc_id_t batch = 1);
  void Keep(const Segment& base, SegmentPart part);
  void CopyRows(const SegmentView& source, std::span<const field_id> columns,
                uint64_t first, uint64_t count);
  std::span<const WrittenSegment> Flush(bool sync);
  WrittenSegment Seal();
  void Abort() noexcept;

  void SetFieldOptions(
    std::shared_ptr<const IndexFieldOptions> options) noexcept {
    _field_options = std::move(options);
  }
  void SetHot(uint64_t id) noexcept;
  const SegmentWriter* Writer() const noexcept { return _writer.get(); }

 private:
  void FlushWriter();

  std::shared_ptr<const SegmentDirectory> _directory;
  SegmentWriterOptions _options;
  std::atomic_uint64_t* _ids = nullptr;
  SegmentLimits _limits;
  struct WriterState final : SegmentWriter {
    using SegmentWriter::SegmentWriter;
    std::optional<duckdb::ReleasableMemory> unwritten;
    duckdb::BufferPoolReservation to_flush;
  };
  std::unique_ptr<WriterState> _writer;
  TrackedVector<WrittenSegment> _flushed;
  std::shared_ptr<const IndexFieldOptions> _field_options;
  uint64_t _hot_id = 0;
  bool _hot = false;
  bool _kept = false;
};

}  // namespace irs
