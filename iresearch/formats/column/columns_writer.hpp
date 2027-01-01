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
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/formats/column/file_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/row_group_parts.hpp"
#include "iresearch/formats/column/write_context.hpp"
#include "iresearch/formats/column/writer.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class ColWriter final {
 public:
  explicit ColWriter(FileTracker& tracker,
                     PartOrder order = PartOrder::ByRowGroup);

  ColWriter(const ColWriter&) = delete;
  ColWriter& operator=(const ColWriter&) = delete;

  void SetFieldOptions(const IndexFieldOptions* field_options) noexcept;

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

  uint64_t RowGroupRows(uint64_t row, uint64_t uniform) const noexcept;

  RowGroupParts& Parts() noexcept { return _parts; }

  uint64_t PlaceOf(field_id id) const { return _by_id.at(id); }

  void Deliver(uint64_t row_group) {
    _parts.Deliver(row_group, _columns.size());
  }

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

  void CloseColumnPart(field_id id, uint32_t part) { Close(PartOf(id, part)); }

  std::shared_ptr<SegmentReader> TakeReader() noexcept {
    return std::move(_reader);
  }

  void Commit(uint64_t target_row, std::span<const uint32_t> new2old = {});

  void Rollback() noexcept { _reader.reset(); }

  WriteContext& WriteCtx() noexcept { return _write_ctx; }

 private:
  struct ColumnEntry {
    std::unique_ptr<ColumnWriter> writer;
    WrittenColumn column;
  };

  using Column = absl::InlinedVector<ColumnEntry, 1>;

  ColumnWriterOptions ForStorage(ColumnWriterOptions options) const noexcept;

  ColumnWriter& Open(field_id id, duckdb::LogicalType type,
                     absl::FunctionRef<ColumnWriterOptions()> declared);

  Column& ColumnOf(field_id id);

  ColumnEntry& PartOf(field_id id, uint32_t part);

  static void Close(ColumnEntry& entry);

  void PlaceParts();

  static ColumnMeta Assemble(Column& column);

  FileTracker& _tracker;
  const bool _remote;
  const IndexFieldOptions* _field_options = nullptr;
  bool _committed = false;
  bool _deferred = false;
  ColFileWriter _file;
  std::shared_ptr<SegmentReader> _reader;
  WriteContext _write_ctx;
  RowGroupParts _parts;
  std::vector<Column> _columns;
  irs::containers::FlatHashMap<field_id, size_t> _by_id;
  std::vector<uint64_t> _row_group_starts;
};

}  // namespace irs
