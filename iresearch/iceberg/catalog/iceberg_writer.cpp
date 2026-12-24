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

#include "iresearch/iceberg/catalog/iceberg_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <roaring/roaring64.h>

#include <algorithm>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/multi_file/multi_file_states.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/iceberg/catalog/iceberg_change.hpp>
#include <iresearch/iceberg/catalog/iceberg_layout.hpp>
#include <iresearch/iceberg/catalog/iceberg_table.hpp>
#include <iresearch/iceberg/common/iceberg_file_writer.hpp>
#include <iresearch/iceberg/core/deletes/iceberg_delete_data.hpp>
#include <iresearch/iceberg/core/deletes/iceberg_deletion_vector.hpp>
#include <iresearch/iceberg/iceberg_logging.hpp>
#include <iresearch/iceberg/planning/iceberg_multi_file_list.hpp>
#include <iresearch/iceberg/storage/statistics/iceberg_data_file_stats.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>

namespace sdb::remote {
namespace {

using catalog::WriteKind;
using duckdb::IcebergManifestEntry;
using duckdb::IcebergRowSet;
using duckdb::IcebergTableMetadata;
using duckdb::Value;
using Files = duckdb::MultiFileReader;

struct IteratorFree {
  void operator()(roaring::api::roaring64_iterator_t* iterator) const noexcept {
    roaring::api::roaring64_iterator_free(iterator);
  }
};

class DeletedRows final {
 public:
  using ByFile = irs::containers::NodeHashMap<std::string, IcebergRowSet>;

  void Add(duckdb::DataChunk& row_ids) {
    const auto width = row_ids.ColumnCount();
    duckdb::UnifiedVectorFormat files;
    duckdb::UnifiedVectorFormat rows;
    row_ids.data[width - 2].ToUnifiedFormat(files);
    row_ids.data[width - 1].ToUnifiedFormat(rows);
    const auto* names =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(files);
    const auto* numbers = duckdb::UnifiedVectorFormat::GetData<int64_t>(rows);
    const auto count = row_ids.size();
    for (duckdb::idx_t i = 0; i != count; ++i) {
      const auto name = names[files.sel->get_index(i)].AsView();
      if (!_current || name != _name) {
        Turn(name);
      }
      roaring::api::roaring64_bitmap_add_bulk(
        _current, &_place,
        static_cast<uint64_t>(numbers[rows.sel->get_index(i)]));
    }
    _given += count;
  }

  void Take(DeletedRows& other) {
    for (auto& [file, rows] : other._by_file) {
      auto& known = _by_file[file];
      if (known) {
        roaring::api::roaring64_bitmap_or_inplace(known.get(), rows.get());
      } else {
        known = std::move(rows);
      }
    }
    _given += other._given;
  }

  uint64_t Given() const noexcept { return _given; }
  uint64_t Count() const {
    uint64_t count = 0;
    for (const auto& [_, rows] : _by_file) {
      count += roaring::api::roaring64_bitmap_get_cardinality(rows.get());
    }
    return count;
  }
  ByFile& Get() noexcept { return _by_file; }

 private:
  void Turn(std::string_view name) {
    const auto it = _by_file.try_emplace(name).first;
    if (!it->second) {
      it->second.reset(roaring::api::roaring64_bitmap_create());
    }
    _name = it->first;
    _current = it->second.get();
    _place = {};
  }

  ByFile _by_file;
  std::string_view _name;
  roaring::api::roaring64_bitmap_t* _current = nullptr;
  roaring::api::roaring64_bulk_context_t _place{};
  uint64_t _given = 0;
};

class IcebergSink final : public catalog::RemoteSink {
 public:
  IcebergSink(duckdb::ClientContext& context, IcebergSession& session,
              const catalog::RemoteObject& table,
              const catalog::WriteRequest& request)
    : _context{context},
      _session{session},
      _table{table},
      _kind{request.kind},
      _scan{request.read ? &request.read->Cast<duckdb::MultiFileBindData>()
                              .file_list->Cast<duckdb::IcebergMultiFileList>()
                         : nullptr} {}

  std::unique_ptr<catalog::RemoteSink> Another() final {
    return std::make_unique<Thread>(*this);
  }

  void Write(duckdb::DataChunk& row_ids) final {
    absl::MutexLock lock{&_mutex};
    _deleted.Add(row_ids);
  }

  void Written(duckdb::DataChunk& written) final {
    _rows += AddWrittenFiles(_context, *TableOf(_table).metadata,
                             _table.path.back(), written, _files.data);
  }

  uint64_t Finish() final {
    absl::MutexLock lock{&_mutex};
    const auto deleted = _deleted.Count();
    if (_kind == WriteKind::Update && deleted != _deleted.Given()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
        ERR_MSG("The same row was updated multiple times - this is not (yet) "
                "supported in Iceberg. Eliminate duplicate matches prior to "
                "running the UPDATE"));
    }
    const auto changed = _kind == WriteKind::Delete ? deleted : _rows;
    if (_files.data.empty() && deleted == 0) {
      return changed;
    }
    SDB_ASSERT(_scan || deleted == 0);
    auto call = catalog::CallOf(_context, *_session.State().server);
    _session.ChangeTable(call, _table, [&](IcebergChange& change)
                                         ABSL_NO_THREAD_SAFETY_ANALYSIS {
      for (auto& [file, rows] : _deleted.Get()) {
        Delete(change, file, std::move(rows));
      }
      change.AddRows(_context, Operation(), std::move(_files));
    });
    return changed;
  }

 private:
  class Thread final : public catalog::RemoteSink {
   public:
    explicit Thread(IcebergSink& whole) noexcept : _whole{whole} {}

    void Write(duckdb::DataChunk& row_ids) final { _deleted.Add(row_ids); }
    uint64_t Finish() final {
      absl::MutexLock lock{&_whole._mutex};
      _whole._deleted.Take(_deleted);
      return 0;
    }

   private:
    IcebergSink& _whole;
    DeletedRows _deleted;
  };

  duckdb::IcebergSnapshotOperationType Operation() const noexcept {
    using enum duckdb::IcebergSnapshotOperationType;
    switch (_kind) {
      case WriteKind::Insert:
        return APPEND;
      case WriteKind::Update:
        return OVERWRITE;
      case WriteKind::Delete:
        return DELETE;
    }
  }

  std::string NextTo(const std::string& file, std::string_view format) const {
    auto& files = duckdb::FileSystem::GetFileSystem(_context);
    const auto end = file.rfind(files.PathSeparator(file));
    if (end == std::string::npos) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATA_CORRUPTED),
        ERR_MSG("Cannot create valid file path for delete file"));
    }
    return files.JoinPath(
      std::string_view{file}.substr(0, end),
      absl::StrCat(duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID()),
                   "-deletes.", format));
  }

  void AddKnownDeletes(IcebergChange& change, std::string_view file,
                       roaring::api::roaring64_bitmap_t& rows) {
    const auto known = change.Vectors().find(file);
    if (known != change.Vectors().end()) {
      roaring::api::roaring64_bitmap_or_inplace(&rows,
                                                known->second.rows.get());
      _files.replaced.push_back(known->second.file);
      return;
    }
    if (const auto deletes = _scan->GetExistingPositionalDeleteData(file)) {
      deletes->AddTo(rows);
      if (deletes->type == duckdb::IcebergDeleteType::DELETION_VECTOR) {
        absl::c_copy(deletes->source_files,
                     std::back_inserter(_files.replaced));
      }
    }
  }

  void WriteVector(std::string_view file,
                   const roaring::api::roaring64_bitmap_t& rows,
                   duckdb::IcebergDataFile& deletes) {
    auto puffin = duckdb::IcebergDeletionVectorData::ToPuffinFile(rows, file);
    const auto handle =
      duckdb::FileSystem::GetFileSystem(_context).OpenFile(
        deletes.file_path, duckdb::FileOpenFlags::FILE_FLAGS_WRITE |
                             duckdb::FileOpenFlags::FILE_FLAGS_FILE_CREATE);
    handle->Write(puffin.bytes.data(), puffin.bytes.size());
    handle->Close();
    deletes.file_size_in_bytes = static_cast<int64_t>(puffin.bytes.size());
    deletes.content_offset = puffin.blob_offset;
    deletes.content_size_in_bytes = puffin.blob_size;
    DUCKDB_LOG(_context, duckdb::IcebergLogType,
               "Iceberg DELETE, wrote deletion_vector_file '%s' for data_file "
               "'%s', delete_count=%llu, file_size=%llu bytes",
               deletes.file_path, file, deletes.record_count,
               deletes.file_size_in_bytes);
  }

  void WritePositions(std::string_view file,
                      const roaring::api::roaring64_bitmap_t& rows,
                      duckdb::IcebergDataFile& deletes) {
    duckdb::child_list_t<Value> ids;
    ids.emplace_back("file_path",
                     Value::INTEGER(Files::DELETE_FILE_PATH_FIELD_ID));
    ids.emplace_back("pos", Value::INTEGER(Files::DELETE_POS_FIELD_ID));
    duckdb::CopyInfo info;
    info.format = deletes.file_format;
    info.file_path = deletes.file_path;
    info.options["field_ids"].push_back(Value::STRUCT(std::move(ids)));
    const std::vector<duckdb::LogicalType> types{duckdb::LogicalType::VARCHAR,
                                                 duckdb::LogicalType::BIGINT};
    duckdb::IcebergFileWriter writer{
      _context, info, {"file_path", "pos"}, types};
    duckdb::DataChunk chunk;
    chunk.Initialize(_context, types);
    chunk.data[0].Reference(Value{std::string{file}},
                            duckdb::count_t{STANDARD_VECTOR_SIZE});
    const std::unique_ptr<roaring::api::roaring64_iterator_t, IteratorFree>
      iterator{roaring::api::roaring64_iterator_create(&rows)};
    auto* positions = reinterpret_cast<uint64_t*>(
      duckdb::FlatVector::GetDataMutable<int64_t>(chunk.data[1]));
    while (const auto count = roaring::api::roaring64_iterator_read(
             iterator.get(), positions, STANDARD_VECTOR_SIZE)) {
      chunk.SetChildCardinality(count);
      writer.Write(chunk);
    }
    const auto& written = writer.Close();
    deletes.file_size_in_bytes = static_cast<int64_t>(written.file_size_bytes);
    DUCKDB_LOG(_context, duckdb::IcebergLogType,
               "Iceberg DELETE, wrote positional_delete_file '%s' for "
               "data_file '%s', delete_count=%llu, file_size=%llu bytes",
               deletes.file_path, file, deletes.record_count,
               deletes.file_size_in_bytes);
  }

  void Delete(IcebergChange& change, const std::string& file,
              IcebergRowSet rows) {
    const bool vectors =
      change.Metadata().iceberg_version >= duckdb::kIcebergV3;
    if (vectors) {
      AddKnownDeletes(change, file, *rows);
    }
    IcebergManifestEntry entry;
    entry.status = duckdb::IcebergManifestEntryStatusType::ADDED;
    auto& deletes = entry.data_file;
    deletes.content =
      duckdb::IcebergManifestEntryContentType::POSITION_DELETES;
    deletes.file_format = vectors ? "puffin" : "parquet";
    deletes.file_path = NextTo(file, deletes.file_format);
    deletes.record_count = static_cast<int64_t>(
      roaring::api::roaring64_bitmap_get_cardinality(rows.get()));
    if (vectors) {
      WriteVector(file, *rows, deletes);
      change.Vectors().insert_or_assign(
        file, IcebergVector{{deletes.file_path, deletes.content_offset},
                            std::move(rows)});
    } else {
      WritePositions(file, *rows, deletes);
    }
    const auto name = Value::BLOB_RAW(std::string_view{file});
    deletes.lower_bounds.emplace(Files::FILENAME_FIELD_ID, name);
    deletes.upper_bounds.emplace(Files::FILENAME_FIELD_ID, name);
    deletes.referenced_data_file = file;
    auto partition = _scan->GetScanPlanner().GetPartitionForDataFile(file);
    deletes.partition_info = std::move(partition.fields);
    _files.deletes[partition.partition_spec_id].push_back(std::move(entry));
  }

  duckdb::ClientContext& _context;
  IcebergSession& _session;
  const catalog::RemoteObject& _table;
  const WriteKind _kind;
  const duckdb::IcebergMultiFileList* const _scan;
  IcebergFiles _files;
  uint64_t _rows = 0;
  absl::Mutex _mutex;
  DeletedRows _deleted ABSL_GUARDED_BY(_mutex);
};

std::string PartitionNameOf(const duckdb::IcebergPartitionSpecField& field,
                            const duckdb::IcebergTableSchema& schema,
                            bool by_columns) {
  return by_columns ? schema.GetColumnByFieldId(field.source_id).name
                    : field.GetPartitionSpecFieldName();
}

}  // namespace

void RequireWritableFormat(const IcebergTableMetadata& metadata,
                           std::string_view verb) {
  if (metadata.iceberg_version < duckdb::kIcebergV2) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(verb, " Iceberg V", metadata.iceberg_version, " tables"));
  }
}

void CheckWrite(const catalog::RemoteObject& table,
                const catalog::WriteRequest& request) {
  const auto& metadata = *TableOf(table).metadata;
  RequireWritableFormat(metadata, [&] -> std::string_view {
    switch (request.kind) {
      case WriteKind::Insert:
        return "Insert into";
      case WriteKind::Update:
        return "Update";
      case WriteKind::Delete:
        return "Delete from";
    }
  }());
  if (request.kind == WriteKind::Insert) {
    return;
  }
  const auto mode = request.in_merge ? duckdb::WRITE_MERGE_MODE
                    : request.kind == WriteKind::Update
                      ? duckdb::WRITE_UPDATE_MODE
                      : duckdb::WRITE_DELETE_MODE;
  if (!metadata.AllowsMergeOnRead(mode)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Only merge-on-read is supported for deletes, updates and "
              "merges. Table Property '",
              mode, "' is set to '", metadata.GetTableProperty(mode),
              "' for table ", table.path.back()),
      ERR_HINT("Change the property with set_iceberg_table_properties() or "
               "remove it with remove_iceberg_table_properties()."));
  }
}

uint64_t AddWrittenFiles(duckdb::ClientContext& context,
                         const IcebergTableMetadata& metadata,
                         std::string_view table, duckdb::DataChunk& written,
                         std::vector<IcebergManifestEntry>& files) {
  const auto& schema = metadata.GetLatestSchema();
  const auto& spec = metadata.GetLatestPartitionSpec();
  const bool by_columns = PartitionsByColumns(spec, schema);
  std::vector<std::string> partitions;
  partitions.reserve(spec.fields.size());
  for (const auto& field : spec.fields) {
    partitions.push_back(PartitionNameOf(field, schema, by_columns));
  }
  uint64_t rows = 0;
  irs::containers::ReserveMore(files, written.size());
  for (duckdb::idx_t row = 0; row != written.size(); ++row) {
    auto& entry = files.emplace_back();
    entry.status = duckdb::IcebergManifestEntryStatusType::ADDED;
    auto& file = entry.data_file;
    file.content = duckdb::IcebergManifestEntryContentType::DATA;
    file.file_path = written.GetValue(0, row).GetValue<std::string>();
    file.file_format = "parquet";
    file.record_count =
      static_cast<int64_t>(written.GetValue(1, row).GetValue<uint64_t>());
    file.file_size_in_bytes =
      static_cast<int64_t>(written.GetValue(2, row).GetValue<uint64_t>());
    if (const auto keys = written.GetValue(5, row); !keys.IsNull()) {
      const auto& values = duckdb::MapValue::GetChildren(keys);
      file.partition_info.reserve(values.size());
      for (const auto& key : values) {
        const auto& pair = duckdb::StructValue::GetChildren(key);
        const auto it =
          absl::c_find(partitions, duckdb::StringValue::Get(pair[0]));
        SDB_ASSERT(it != partitions.end());
        file.partition_info.push_back({
          spec.fields[it - partitions.begin()].partition_field_id,
          pair[1].IsNull() ? Value{} : Value{duckdb::StringValue::Get(pair[1])},
        });
      }
    }
    if (metadata.HasSortOrder() && metadata.GetLatestSortOrder().IsSorted()) {
      file.sort_order_id = metadata.GetLatestSortOrder().sort_order_id;
    }
    duckdb::IcebergDataFileStats::PopulateFromReturnStats(
      context, file, written.GetValue(4, row), metadata, table);
    DUCKDB_LOG(context, duckdb::IcebergLogType,
               "Iceberg INSERT, wrote data_file '%s', record_count=%lld, "
               "file_size=%lld bytes",
               file.file_path, file.record_count, file.file_size_in_bytes);
    rows += static_cast<uint64_t>(file.record_count);
  }
  return rows;
}

std::unique_ptr<catalog::RemoteSink> WriteIceberg(
  duckdb::ClientContext& context, IcebergSession& session,
  const catalog::RemoteObject& table, const catalog::WriteRequest& request) {
  return std::make_unique<IcebergSink>(context, session, table, request);
}

}  // namespace sdb::remote
