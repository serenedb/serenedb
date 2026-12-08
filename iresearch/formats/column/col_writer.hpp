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

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <cstdint>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/serializer/buffered_file_writer.hpp>
#include <duckdb/common/types/vector.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/column_writer.hpp"
#include "iresearch/formats/column/internal/write_context.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/stable_vector.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ColWriter final {
 public:
  ColWriter(duckdb::DatabaseInstance& db, FileTracker& tracker,
            TrackedAllocator<> alloc, WriteTier tier = WriteTier::Flush);
  ~ColWriter();

  ColWriter(const ColWriter&) = delete;
  ColWriter& operator=(const ColWriter&) = delete;

  void SetFieldOptions(const IndexFieldOptions* field_options) noexcept;

  TrackedAllocator<> Allocator() const noexcept { return _alloc; }
  ArenaAllocator& Arena() noexcept { return _arena; }

  void SetDeferredSeal(bool deferred) noexcept {
    SDB_ASSERT(_columns.empty());
    _deferred = deferred;
  }

  void SetRowGroupStarts(TrackedVector<uint64_t> starts) noexcept {
    SDB_ASSERT(_columns.empty() &&
               starts.get_allocator().Budget() == _alloc.Budget());
    _row_group_starts = std::move(starts);
  }

  uint64_t RowGroupRows(uint64_t row, uint64_t uniform) const noexcept;

  containers::Fixed<StagedColumn> Snapshot(uint64_t rows,
                                           ArenaAllocator& arena) const;
  size_t StagedBytes() const noexcept;

  ColumnWriter& OpenColumn(field_id id, duckdb::LogicalType type);

  ColumnWriter& OpenColumn(field_id id, duckdb::LogicalType type,
                           ColumnWriterOptions options);

  std::shared_ptr<const SegmentColumns> TakeReader() noexcept {
    return std::move(_reader);
  }

  bool Commit(uint64_t target_row);
  bool Commit(uint64_t target_row, absl::FunctionRef<bool()> progress);

  void Rollback() noexcept;

  WriteContext& WriteCtx() const noexcept { return *_write_ctx; }
  duckdb::WriteStream& Out() const noexcept { return *_out; }
  duckdb::DatabaseInstance& Database() const noexcept { return *_db; }

 private:
  static ColumnMeta Close(std::optional<ColumnWriter>& writer);

  void EnsureOut();

  FileTracker& _tracker;
  duckdb::DatabaseInstance* _db;
  WriteTier _tier;
  const IndexFieldOptions* _field_options = nullptr;
  TrackedAllocator<> _alloc;
  std::unique_ptr<duckdb::BufferedFileWriter> _out;
  std::shared_ptr<const SegmentColumns> _reader;
  TrackedUniquePtr<WriteContext> _write_ctx;
  ArenaAllocator _arena{_alloc.Budget()};
  containers::StableVector<std::optional<ColumnWriter>> _columns{_alloc};
  containers::TrackedFlatHashMap<field_id, size_t> _by_id{_alloc};
  TrackedVector<uint64_t> _row_group_starts{_alloc};
  bool _committed = false;
  bool _deferred = false;
};

}  // namespace irs
