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

#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <cstddef>
#include <cstdint>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/serializer/buffered_file_writer.hpp>
#include <iresearch/common/types/vector.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/formats/column/col_file_writer.hpp"
#include "iresearch/formats/column/column_writer.hpp"
#include "iresearch/formats/column/internal/write_context.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

class ColWriter final {
 public:
  using Idle = containers::FlatHashMap<field_id, std::unique_ptr<ColumnWriter>>;

  ColWriter(duckdb::DatabaseInstance& db, FileTracker& tracker,
            WriteTier tier = WriteTier::Flush);
  ~ColWriter();

  ColWriter(const ColWriter&) = delete;
  ColWriter& operator=(const ColWriter&) = delete;

  void SetFieldOptions(const IndexFieldOptions* field_options) noexcept;

  void SetIdle(Idle& idle) noexcept { _idle = &idle; }

  void SetDeferredSeal(bool deferred) noexcept {
    SDB_ASSERT(_columns.empty());
    _deferred = deferred;
  }

  struct StagedSize {
    size_t total = 0;
    size_t largest = 0;
  };

  template<typename Self>
  auto* StagedColumn(this Self& self, field_id id) noexcept {
    SDB_ASSERT(self._deferred);
    using Writer = std::conditional_t<std::is_const_v<Self>, const ColumnWriter,
                                      ColumnWriter>;
    const auto it = self._by_id.find(id);
    return it == self._by_id.end()
             ? static_cast<Writer*>(nullptr)
             : static_cast<Writer*>(
                 self._columns[it->second].front().writer.get());
  }

  void Reorder(uint64_t rows, std::span<const uint32_t> new2old);

  void SetRowGroupStarts(std::vector<uint64_t> starts) noexcept {
    SDB_ASSERT(_columns.empty());
    _row_group_starts = std::move(starts);
  }

  void EndRowGroup(uint64_t row, std::span<const field_id> behind);

  uint64_t RowGroupRows(uint64_t row, uint64_t uniform) const noexcept;

  bool KeepsRowGroups(uint64_t row, uint64_t rows,
                      std::span<const uint64_t> starts) const noexcept;

  uint64_t Bytes() const { return _file.Size(); }

  std::vector<irs::StagedColumn> Snapshot(uint64_t rows) const;
  StagedSize Staged() const noexcept;
  size_t StagedBytes() const noexcept { return Staged().total; }

  ColumnWriter& OpenColumn(field_id id, duckdb::LogicalType type);

  ColumnWriter& OpenColumn(field_id id, duckdb::LogicalType type,
                           ColumnWriterOptions options);

  ColumnWriter& OpenedColumn(field_id id) noexcept;

  void CloseColumn(field_id id);

  void AddColumn(field_id id, uint32_t parts);

  ColumnWriter& OpenColumnPart(field_id id, uint32_t part, uint64_t first_row,
                               duckdb::LogicalType type,
                               const ColumnWriterOptions& options);

  void CloseColumnPart(field_id id, uint32_t part);

  std::shared_ptr<SegmentReader> TakeReader() noexcept {
    return std::move(_reader);
  }

  bool Commit(uint64_t target_row, std::span<const uint32_t> new2old = {});
  bool Commit(uint64_t target_row, absl::FunctionRef<bool()> progress,
              std::span<const uint32_t> new2old = {});

  void Rollback() noexcept;

  WriteContext& WriteCtx() noexcept { return _write_ctx; }
  duckdb::DatabaseInstance& Database() const noexcept { return *_db; }

 private:
  struct ColumnEntry {
    std::unique_ptr<ColumnWriter> writer;
    ColumnMeta meta;
  };

  using Column = absl::InlinedVector<ColumnEntry, 1>;

  Column& ColumnOf(field_id id);

  ColumnEntry& PartOf(field_id id, uint32_t part);

  void Close(ColumnEntry& entry);

  static ColumnMeta Assemble(Column& column);

  uint64_t RowGroupSize() const noexcept;

  std::vector<uint64_t> EndedRowGroups(uint64_t rows) const;

  FileTracker& _tracker;
  duckdb::DatabaseInstance* _db;
  WriteTier _tier;
  const IndexFieldOptions* _field_options = nullptr;
  ColFileWriter _file;
  std::shared_ptr<SegmentReader> _reader;
  WriteContext _write_ctx;
  std::vector<Column> _columns;
  irs::containers::FlatHashMap<field_id, size_t> _by_id;
  std::vector<uint64_t> _row_group_starts;
  std::vector<uint64_t> _row_group_ends;
  Idle* _idle = nullptr;
  bool _committed = false;
  bool _deferred = false;
};

}  // namespace irs
