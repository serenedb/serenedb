////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/planning/delete_file_scanner.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <variant>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/context.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/thread_context.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/remote/iceberg/deletes/deletion_vector.hpp"
#include "server/remote/iceberg/file_scan.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/metadata/puffin_metadata.hpp"
#include "server/remote/iceberg/planning/equality_delete_columns.hpp"
#include "server/remote/iceberg/planning/metadata_io/deletes_file_reader.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

using PuffinDeletionVectorVerificationResult =
  std::variant<std::monostate, std::string>;

PuffinDeletionVectorVerificationResult VerifyPuffinDeletionVector(
  FileSystem& fs, FileHandle& handle, int64_t content_offset,
  int64_t content_size) {
  auto footer_result =
    IcebergPuffinReader::ReadFooter(fs, handle, handle.GetPath());
  if (auto error = std::get_if<std::string>(&footer_result)) {
    return std::move(*error);
  }
  auto& footer = std::get<IcebergPuffinFileFooter>(footer_result);

  bool contains_blob = false;
  for (auto& blob : footer.file_metadata.blobs) {
    if (blob.type != "deletion-vector-v1") {
      return absl::StrCat(
        "Deletion vector Puffin blob type mismatch in Puffin file '",
        handle.GetPath(), "': expected deletion-vector-v1");
    }
    if (blob.offset == content_offset && blob.length == content_size) {
      contains_blob = true;
    }
  }
  if (!contains_blob) {
    return absl::StrCat("Deletion vector blob with offset (", content_offset,
                        ") and length (", content_size,
                        ") not found in Puffin file '", handle.GetPath(), "'");
  }
  return std::monostate{};
}

using DeleteFileLoads =
  std::span<const std::reference_wrapper<IcebergDeleteFileLoad>>;

void ScanPuffinFile(const IcebergDeleteExecutionContext& context,
                    IcebergDeleteFileLoad& load) {
  const auto& data_file = load.file;
  if (context.metadata.iceberg_version < 3) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("DeletionVector not supported in Iceberg V",
                            context.metadata.iceberg_version));
  }
  if (!data_file.referenced_data_file) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Puffin delete file is missing 'referenced_data_file'"));
  }

  FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
  flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
  auto file_handle = context.fs.OpenFile(data_file.file_path, flags);
  if (!data_file.content_offset) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Puffin delete file is missing 'content_offset'"));
  }
  if (!data_file.content_size_in_bytes) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Puffin delete file is missing 'content_size_in_bytes'"));
  }

  auto offset = *data_file.content_offset;
  auto length = *data_file.content_size_in_bytes;
  const auto file_size = context.fs.GetFileSize(*file_handle);
  if (offset < 0 || length <= 0 || length > file_size - offset) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Deletion vector at offset ", offset, " of file '",
              data_file.file_path, "' is corrupt: its ", length,
              " bytes are not within the ", file_size, " bytes of the file"));
  }
  auto local_buffer = Allocator::DefaultAllocator().Allocate(length);
  context.fs.Read(*file_handle, local_buffer.get(), length, offset);

  if (!Settings::Get<IcebergUnsafeSkipPuffinVerificationSetting>(
        context.context)) {
    auto verification_result =
      VerifyPuffinDeletionVector(context.fs, *file_handle, offset, length);
    if (auto error = std::get_if<std::string>(&verification_result)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG(*error,
                ". Older versions of DuckDB wrote deletion vector files as "
                "bare blobs. To read those files, run \"SET ",
                IcebergUnsafeSkipPuffinVerificationSetting::Name, " = true\""));
    }
  }

  load.positional_deletes[*data_file.referenced_data_file] =
    IcebergDeletionVector::FromBlob(
      {data_file.file_path, data_file.content_offset}, local_buffer.get(),
      length);
}

IcebergDeleteData& GetOrCreatePositionDeletes(position_delete_map_t& deletes,
                                              const std::string& source_file,
                                              std::string_view file_path) {
  auto& entry = deletes[file_path];
  if (!entry) {
    entry = std::make_shared<IcebergDeleteData>(
      IcebergDeleteType::POSITIONAL_DELETE, source_file);
  }
  return *entry;
}

void ScanPositionalDeleteFile(const IcebergDeleteExecutionContext& context,
                              IcebergDeleteFileLoad& load, DataChunk& result) {
  const auto& data_file = load.file;
  auto names = FlatVector::GetData<string_t>(result.data[0]);
  auto row_ids = FlatVector::GetData<int64_t>(result.data[1]);
  if (result.size() == 0) {
    return;
  }
  if (!FlatVector::Validity(result.data[0]).CheckAllValid(result.size()) ||
      !FlatVector::Validity(result.data[1]).CheckAllValid(result.size()))
    [[unlikely]] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Positional delete file '", data_file.file_path,
                            "' is corrupt: it has a NULL file_path or pos"));
  }

  std::reference_wrapper<const string_t> current_file_path = names[0];
  const auto initial_key = current_file_path.get().AsView();
  auto& positional_delete_data = load.positional_deletes;
  std::reference_wrapper<IcebergDeleteData> deletes =
    GetOrCreatePositionDeletes(positional_delete_data, data_file.file_path,
                               initial_key);
  DUCKDB_LOG(context.context, IcebergLogType,
             "Iceberg Delete Scan, read 'positional_delete_file': '%s', "
             "referencing 'data_file': '%s'",
             data_file.file_path, initial_key);

  for (idx_t i = 0; i < result.size(); i++) {
    auto& name = names[i];
    if (name != current_file_path.get()) {
      current_file_path = name;
      const auto key = current_file_path.get().AsView();
      DUCKDB_LOG(context.context, IcebergLogType,
                 "Iceberg Delete Scan, read 'positional_delete_file': '%s', "
                 "referencing 'data_file': '%s'",
                 data_file.file_path, key);
      deletes = GetOrCreatePositionDeletes(positional_delete_data,
                                           data_file.file_path, key);
    }
    if (row_ids[i] < 0) [[unlikely]] {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Positional delete file '", data_file.file_path,
                "' is corrupt: it has a negative pos ", row_ids[i]));
    }
    deletes.get().AddRow(row_ids[i]);
  }
}

class EqualityDeleteKeys {
 public:
  EqualityDeleteKeys(ClientContext& context,
                     std::span<const MultiFileColumnDefinition> columns,
                     std::span<const int32_t> equality_ids) {
    irs::containers::FlatHashMap<int32_t, std::vector<IcebergColumnPath>> paths;
    IcebergEqualityDeleteColumns::ForEachFieldId(
      columns, [&](int32_t field_id, const IcebergColumnPath& path) {
        paths[field_id].push_back(path);
      });
    std::vector<LogicalType> types;
    types.reserve(equality_ids.size());
    _expressions.reserve(equality_ids.size());
    for (const auto id : equality_ids) {
      std::vector<std::unique_ptr<Expression>> places;
      for (const auto& path : paths.at(id)) {
        places.push_back(
          IcebergEqualityDeleteColumns::Extract(context, columns, path));
      }
      types.push_back(places.front()->GetReturnType());
      if (places.size() == 1) {
        _expressions.push_back(std::move(places.front()));
        continue;
      }
      auto any = std::make_unique<BoundOperatorExpression>(
        ExpressionType::OPERATOR_COALESCE, types.back());
      any->GetChildrenMutable() = std::move(places);
      _expressions.push_back(std::move(any));
    }
    _executor = std::make_unique<ExpressionExecutor>(context, _expressions);
    _keys.Initialize(context, types);
  }

  DataChunk& Of(DataChunk& source) {
    _keys.Reset();
    _executor->Execute(source, _keys);
    return _keys;
  }

 private:
  std::vector<std::unique_ptr<Expression>> _expressions;
  std::unique_ptr<ExpressionExecutor> _executor;
  DataChunk _keys;
};

void ScanEqualityDeleteFile(const IcebergDeleteExecutionContext& context,
                            IcebergDeleteFileLoad& load, DataChunk& source,
                            EqualityDeleteKeys& keys) {
  const auto& data_file = load.file;
  D_ASSERT(!data_file.equality_ids.empty());
  if (source.size() == 0) {
    return;
  }

  auto& result = keys.Of(source);
  auto& equality_values = load.equality_delete->equality_values;
  if (data_file.record_count < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Equality delete file '", data_file.file_path,
                            "' has a negative record count"));
  }
  auto expected_row_count = NumericCast<idx_t>(data_file.record_count);
  if (equality_values.size() > expected_row_count ||
      source.size() > expected_row_count - equality_values.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Equality delete file '", data_file.file_path,
                            "' contains more rows than its record count of ",
                            expected_row_count));
  }
  if (equality_values.ColumnCount() == 0) {
    equality_values.Initialize(context.context, result.GetTypes(),
                               expected_row_count);
  } else {
    if (equality_values.ColumnCount() != result.ColumnCount()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Equality delete file '", data_file.file_path,
                              "' produced chunks with differing schemas"));
    }
    for (idx_t column_idx = 0; column_idx < result.ColumnCount();
         column_idx++) {
      if (equality_values.data[column_idx].GetType() !=
          result.data[column_idx].GetType()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("Equality delete file '", data_file.file_path,
                                "' produced chunks with differing schemas"));
      }
    }
  }
  equality_values.Append(result, VectorAppendMode::ERROR_ON_NO_SPACE);
}

std::vector<MultiFileColumnDefinition> BuildEqualityDeleteSchema(
  const IcebergTableMetadataSchemas& schemas, DeleteFileLoads loads) {
  std::vector<MultiFileColumnDefinition> schema;
  irs::containers::FlatHashSet<int32_t> field_ids;
  for (const IcebergDeleteFileLoad& load : loads) {
    const auto& data_file = load.file;
    if (data_file.equality_ids.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Equality-delete file '", data_file.file_path,
                              "' has no 'equality_ids'"));
    }
    for (auto field_id : data_file.equality_ids) {
      if (!field_ids.insert(field_id).second) {
        continue;
      }
      const auto newest = schemas.FindSchemaWithFieldId(field_id);
      if (!newest) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("Equality-delete file '", data_file.file_path,
                                "' references field id ", field_id,
                                ", but no table schema contains that field"));
      }
      const auto path = IcebergEqualityDeleteColumns::PathOf(*newest, field_id);
      if (path.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("Equality-delete file '", data_file.file_path,
                                "' references field id ", field_id,
                                ", which is inside a list or a map"));
      }
      IcebergEqualityDeleteColumns::Add(schema, path);
      if (path.size() > 1) {
        IcebergEqualityDeleteColumns::Add(schema, std::span{path}.last(1));
      }
    }
  }
  absl::c_for_each(schema, IcebergEqualityDeleteColumns::Finish);
  return schema;
}

std::vector<MultiFileColumnDefinition> BuildPositionalDeleteSchema() {
  std::vector<MultiFileColumnDefinition> schema;
  MultiFileColumnDefinition file_path("file_path", LogicalType::VARCHAR);
  file_path.identifier =
    Value::INTEGER(MultiFileReader::DELETE_FILE_PATH_FIELD_ID);
  schema.push_back(std::move(file_path));
  MultiFileColumnDefinition pos("pos", LogicalType::BIGINT);
  pos.identifier = Value::INTEGER(MultiFileReader::DELETE_POS_FIELD_ID);
  schema.push_back(std::move(pos));
  return schema;
}

void ScanParquetDeleteFiles(const IcebergDeleteExecutionContext& context,
                            DeleteFileLoads loads,
                            IcebergManifestEntryContentType content) {
  if (loads.empty()) {
    return;
  }
  std::vector<Value> delete_file_paths;
  std::vector<OpenFileInfo> delete_file_infos;
  delete_file_paths.reserve(loads.size());
  delete_file_infos.reserve(loads.size());
  for (const IcebergDeleteFileLoad& load : loads) {
    const auto& data_file = load.file;
    D_ASSERT(data_file.content == content);
    delete_file_paths.emplace_back(data_file.file_path);
    delete_file_infos.emplace_back(data_file.file_path);
    auto& file_info = delete_file_infos.back();
    file_info.extended_info = std::make_shared<ExtendedOpenFileInfo>();
    file_info.extended_info->file_size =
      UnsafeNumericCast<idx_t>(data_file.file_size_in_bytes);
    file_info.extended_info->options["validate_external_file_cache"] =
      Value::BOOLEAN(false);
    file_info.extended_info->etag = std::string();
    file_info.extended_info->last_modified = timestamp_t(0);
  }

  std::vector<MultiFileColumnDefinition> delete_schema =
    content == IcebergManifestEntryContentType::POSITION_DELETES
      ? BuildPositionalDeleteSchema()
      : BuildEqualityDeleteSchema(context.metadata.GetSchemas(), loads);
  const IcebergFileScan files(
    context.context, "parquet_scan", "iceberg_deletes_scan",
    Value::LIST(LogicalType::VARCHAR, std::move(delete_file_paths)),
    std::make_shared<IcebergDeleteScanInfo>(std::move(delete_file_infos),
                                            std::move(delete_schema)),
    IcebergDeleteFileReader::CreateInstance);
  auto& multi_file_bind_data = downCast<MultiFileBindData>(*files.bind_data);

  DataChunk result;
  result.Initialize(context.context, files.types, STANDARD_VECTOR_SIZE);
  ThreadContext thread_context(context.context);
  ExecutionContext execution_context(context.context, thread_context, nullptr);
  auto column_ids = irs::Indexes<column_t>(files.types.size());
  TableFunctionInitInput input(files.bind_data.get(), column_ids,
                               std::vector<idx_t>(), nullptr);
  auto global_state = files.function.init_global(context.context, input);
  auto local_state =
    files.function.init_local(execution_context, input, global_state.get());
  auto& multi_file_local_state = downCast<MultiFileLocalState>(*local_state);

  const bool equality =
    content == IcebergManifestEntryContentType::EQUALITY_DELETES;
  absl::btree_map<std::vector<int32_t>, std::unique_ptr<EqualityDeleteKeys>>
    keys;
  if (equality) {
    for (IcebergDeleteFileLoad& load : loads) {
      load.equality_delete = std::make_unique<IcebergEqualityDeleteFile>(
        load.file.file_path, load.file.equality_ids);
      if (auto& reader = keys[load.file.equality_ids]; !reader) {
        reader = std::make_unique<EqualityDeleteKeys>(
          context.context, multi_file_bind_data.reader_bind.schema,
          load.file.equality_ids);
      }
    }
  }

  while (true) {
    TableFunctionInput function_input(files.bind_data.get(), local_state.get(),
                                      global_state.get());
    result.Reset();
    files.function.function(context.context, function_input, result);
    if (result.size() == 0) {
      break;
    }
    result.Flatten();
    auto file_idx =
      multi_file_local_state.job->reader->file_list_idx.GetIndex();
    if (file_idx >= loads.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Delete batch reader index ", file_idx,
                " is out of bounds for ", loads.size(), " files"));
    }
    auto& load = loads[file_idx].get();
    if (equality) {
      ScanEqualityDeleteFile(context, load, result,
                             *keys.at(load.file.equality_ids));
    } else {
      ScanPositionalDeleteFile(context, load, result);
    }
  }
  if (equality) {
    for (IcebergDeleteFileLoad& load : loads) {
      if (load.equality_delete->equality_values.size() == 0) {
        load.equality_delete.reset();
      }
    }
  }
}

void ScanDeleteFiles(const IcebergDeleteExecutionContext& context,
                     DeleteFileLoads loads) {
  std::vector<std::reference_wrapper<IcebergDeleteFileLoad>> positional;
  std::vector<std::reference_wrapper<IcebergDeleteFileLoad>> equality;
  for (IcebergDeleteFileLoad& load : loads) {
    const auto& data_file = load.file;
    if (absl::EqualsIgnoreCase(data_file.file_format, "parquet")) {
      switch (data_file.content) {
        case IcebergManifestEntryContentType::POSITION_DELETES:
          positional.emplace_back(load);
          break;
        case IcebergManifestEntryContentType::EQUALITY_DELETES:
          equality.emplace_back(load);
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("Delete manifest references Parquet file '",
                                  data_file.file_path, "' with content type ",
                                  static_cast<int>(data_file.content)));
      }
    } else if (absl::EqualsIgnoreCase(data_file.file_format, "puffin")) {
      ScanPuffinFile(context, load);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("File format '", data_file.file_format,
                              "' not supported for deletes, only supports "
                              "'parquet' and 'puffin' currently"));
    }
  }
  ScanParquetDeleteFiles(context, positional,
                         IcebergManifestEntryContentType::POSITION_DELETES);
  ScanParquetDeleteFiles(context, equality,
                         IcebergManifestEntryContentType::EQUALITY_DELETES);
}

}  // namespace

std::shared_ptr<IcebergDeleteData>
IcebergDeleteExecutionState::GetExistingPositionalDeleteData(
  std::string_view file_path) const {
  absl::MutexLock guard(lock);
  auto entry = positional_delete_data.find(file_path);
  return entry == positional_delete_data.end() ? nullptr : entry->second;
}

IcebergDeletePlan IcebergDeleteExecutionState::ProcessDeletes(
  const IcebergDeleteExecutionContext& context,
  const std::string& data_file_path,
  std::span<const IcebergDeleteFile> descriptors) {
  IcebergDeletePlan result;
  std::vector<std::reference_wrapper<IcebergDeleteFileLoad>> required_loads;
  IcebergDeleteFileBatch* claimed = nullptr;
  {
    absl::MutexLock guard(lock);
    irs::containers::FlatHashSet<const IcebergDeleteFileLoad*> seen;
    for (auto& descriptor : descriptors) {
      auto& bucket =
        descriptor_loads[{descriptor.file_path, descriptor.content_offset}];
      auto entry = absl::c_find_if(
        bucket, [&](const auto& load) { return load->file == descriptor; });
      if (entry == bucket.end()) {
        if (!claimed) {
          claimed =
            batches.emplace_back(std::make_unique<IcebergDeleteFileBatch>())
              .get();
        }
        entry = bucket.insert(
          entry, std::make_unique<IcebergDeleteFileLoad>(descriptor, *claimed));
        claimed->files.emplace_back(**entry);
      }
      if (seen.insert(entry->get()).second) {
        required_loads.emplace_back(**entry);
      }
    }
  }
  const auto read = [&](IcebergDeleteFileBatch& batch) {
    batch.attempt.Call([&] { ScanDeleteFiles(context, batch.files); });
  };
  // Read every file claimed by this worker before waiting for other builders.
  // Keep the existing batched Parquet scan for newly selected delete files.
  if (claimed) {
    read(*claimed);
  }
  std::vector<std::shared_ptr<IcebergDeleteData>> positions;
  for (IcebergDeleteFileLoad& load : required_loads) {
    read(load.batch);
    if (load.equality_delete) {
      result.equality_deletes.emplace_back(*load.equality_delete);
    }
    auto entry = load.positional_deletes.find(data_file_path);
    if (entry != load.positional_deletes.end()) {
      positions.push_back(entry->second);
    }
  }
  // Assemble only this task's live, selected blobs. Cached contents remain
  // immutable. A live vector supersedes positional deletes, but two distinct
  // live vectors for the same data file are corrupt; invalidated vectors must
  // be excluded by planning.
  std::shared_ptr<IcebergDeleteData> assembled;
  for (auto& position : positions) {
    if (position->type == IcebergDeleteType::DELETION_VECTOR) {
      if (assembled) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("Two deletion vectors reference the same data "
                                "file in a scan task"));
      }
      assembled = position;
    }
  }
  if (!assembled && positions.size() == 1) {
    assembled = positions[0];
  } else if (!assembled && !positions.empty()) {
    auto combined =
      std::make_shared<IcebergDeleteData>(IcebergDeleteType::POSITIONAL_DELETE);
    for (auto& position : positions) {
      combined->MergeRows(*position);
      combined->source_files.append_range(position->source_files);
    }
    assembled = std::move(combined);
  }
  if (assembled) {
    result.positional_deletes = assembled->ToFilter();
    absl::MutexLock guard(lock);
    positional_delete_data[data_file_path] = std::move(assembled);
  }
  return result;
}

}  // namespace duckdb
