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
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/serializer/serialization_traits.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/owned.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

inline constexpr std::string_view kFormatExt = "col";

inline constexpr duckdb::field_id_t kColFieldColumns = 0;
inline constexpr duckdb::field_id_t kColFieldRowGroupStarts = 3;

struct ColFooter {
  std::span<ColumnMeta> columns;
  std::span<const uint64_t> row_group_starts;
};

class SegmentColumns final {
 public:
  using Readers = containers::Fixed<const ColumnReader*>;
  using Build = absl::FunctionRef<Readers(ArenaAllocator& arena)>;

  SegmentColumns(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                 std::string_view root, std::string_view segment_name,
                 FileSizes sizes, duckdb::MappedFileAccess access);
  SegmentColumns(duckdb::DatabaseInstance& db,
                 duckdb::shared_ptr<duckdb::InputFile> file, ColFooter footer);
  SegmentColumns(duckdb::DatabaseInstance& db, Build build);

  SegmentColumns(const SegmentColumns&) = delete;
  SegmentColumns& operator=(const SegmentColumns&) = delete;

  ~SegmentColumns() { DestroyEach(_readers); }

  bool HasColumn(field_id id) const noexcept { return _by_id.contains(id); }
  const ColumnReader* Column(field_id id) const noexcept;
  std::span<const ColumnReader* const> Columns() const noexcept {
    return _columns;
  }

  ReadContext& Ctx() noexcept { return _ctx; }

  const duckdb::InputFile* File() const noexcept { return _file.get(); }
  duckdb::DatabaseInstance& Database() const noexcept { return *_db; }
  std::span<const uint64_t> RowGroupStarts() const noexcept {
    return _row_group_starts;
  }

 private:
  void Index(Readers readers);
  void Adopt(ColFooter footer);

  duckdb::DatabaseInstance* _db;
  duckdb::shared_ptr<duckdb::InputFile> _file;
  LocalBudget _budget;
  ArenaAllocator _arena{_budget};
  ReadContext _ctx;
  Readers _readers;
  std::span<const ColumnReader* const> _columns;
  containers::TrackedFlatHashMap<field_id, const ColumnReader*> _by_id{
    _arena.Account()};
  std::span<const uint64_t> _row_group_starts;
};

}  // namespace irs
