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
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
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

static PuffinDeletionVectorVerificationResult VerifyPuffinDeletionVector(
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

static void ScanPuffinFile(const IcebergDeleteExecutionContext& context,
                           const IcebergDeleteScanEntry& scan_entry) {
  auto& data_file = scan_entry.file;
  if (context.metadata.iceberg_version < 3) {
    throw InvalidConfigurationException(
      "DeletionVector not supported in Iceberg V%d",
      context.metadata.iceberg_version);
  }
  if (!data_file.referenced_data_file) {
    throw InvalidConfigurationException(
      "Puffin delete file is missing 'referenced_data_file'");
  }

  FileOpenFlags flags = FileFlags::FILE_FLAGS_READ;
  flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
  auto file_handle = context.fs.OpenFile(data_file.file_path, flags);
  if (!data_file.content_offset) {
    throw InvalidConfigurationException(
      "Puffin delete file is missing 'content_offset");
  }
  if (!data_file.content_size_in_bytes) {
    throw InvalidConfigurationException(
      "Puffin delete file is missing 'content_size_in_bytes");
  }

  auto offset = *data_file.content_offset;
  auto length = *data_file.content_size_in_bytes;
  const auto file_size = context.fs.GetFileSize(*file_handle);
  if (offset < 0 || length <= 0 || length > file_size - offset) [[unlikely]] {
    throw InvalidConfigurationException(
      "Deletion vector at offset %d of file '%s' is corrupt: its %d bytes are "
      "not within the %d bytes of the file",
      offset, data_file.file_path, length, file_size);
  }
  auto local_buffer = Allocator::DefaultAllocator().Allocate(length);
  context.fs.Read(*file_handle, local_buffer.get(), length, offset);

  if (!Settings::Get<IcebergUnsafeSkipPuffinVerificationSetting>(
        context.context)) {
    auto verification_result =
      VerifyPuffinDeletionVector(context.fs, *file_handle, offset, length);
    if (auto error = std::get_if<std::string>(&verification_result)) {
      throw InvalidConfigurationException(
        "%s. Older versions of DuckDB wrote deletion vector files as bare "
        "blobs. To read those files, run \"SET "
        "%s = true\"",
        *error, IcebergUnsafeSkipPuffinVerificationSetting::Name);
    }
  }

  scan_entry.load->positional_deletes[*data_file.referenced_data_file] =
    IcebergDeletionVector::FromBlob(
      {data_file.file_path, data_file.content_offset}, local_buffer.get(),
      length);
}

static IcebergDeleteData& GetOrCreatePositionDeletes(
  position_delete_map_t& deletes, const std::string& source_file,
  std::string_view file_path) {
  auto& entry = deletes[file_path];
  if (!entry) {
    entry = std::make_shared<IcebergDeleteData>(
      IcebergDeleteType::POSITIONAL_DELETE, source_file);
  }
  return *entry;
}

static void ScanPositionalDeleteFile(
  const IcebergDeleteExecutionContext& context,
  const IcebergDeleteScanEntry& scan_entry, DataChunk& result) {
  auto& data_file = scan_entry.file;
  auto names = FlatVector::GetData<string_t>(result.data[0]);
  auto row_ids = FlatVector::GetData<int64_t>(result.data[1]);
  if (result.size() == 0) {
    return;
  }
  if (!FlatVector::Validity(result.data[0]).CheckAllValid(result.size()) ||
      !FlatVector::Validity(result.data[1]).CheckAllValid(result.size()))
    [[unlikely]] {
    throw InvalidConfigurationException(
      "Positional delete file '%s' is corrupt: it has a NULL file_path or pos",
      data_file.file_path);
  }

  std::reference_wrapper<const string_t> current_file_path = names[0];
  const auto initial_key = current_file_path.get().AsView();
  auto& positional_delete_data = scan_entry.load->positional_deletes;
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
      throw InvalidConfigurationException(
        "Positional delete file '%s' is corrupt: it has a negative pos %d",
        data_file.file_path, row_ids[i]);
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

static void ScanEqualityDeleteFile(const IcebergDeleteExecutionContext& context,
                                   const IcebergDeleteScanEntry& scan_entry,
                                   IcebergEqualityDeleteFile& delete_file,
                                   DataChunk& source,
                                   EqualityDeleteKeys& keys) {
  auto& data_file = scan_entry.file;
  D_ASSERT(!data_file.equality_ids.empty());
  if (source.size() == 0) {
    return;
  }

  auto& result = keys.Of(source);
  auto& equality_values = delete_file.equality_values;
  if (data_file.record_count < 0) {
    throw InvalidConfigurationException(
      "Equality delete file '%s' has a negative record count",
      data_file.file_path);
  }
  auto expected_row_count = NumericCast<idx_t>(data_file.record_count);
  if (equality_values.size() > expected_row_count ||
      source.size() > expected_row_count - equality_values.size()) {
    throw InvalidConfigurationException(
      "Equality delete file '%s' contains more rows than its record count of "
      "%llu",
      data_file.file_path, expected_row_count);
  }
  if (equality_values.ColumnCount() == 0) {
    equality_values.Initialize(context.context, result.GetTypes(),
                               expected_row_count);
  } else {
    if (equality_values.ColumnCount() != result.ColumnCount()) {
      throw InvalidConfigurationException(
        "Equality delete file '%s' produced chunks with differing schemas",
        data_file.file_path);
    }
    for (idx_t column_idx = 0; column_idx < result.ColumnCount();
         column_idx++) {
      if (equality_values.data[column_idx].GetType() !=
          result.data[column_idx].GetType()) {
        throw InvalidConfigurationException(
          "Equality delete file '%s' produced chunks with differing schemas",
          data_file.file_path);
      }
    }
  }
  equality_values.Append(result, VectorAppendMode::ERROR_ON_NO_SPACE);
}

static std::vector<MultiFileColumnDefinition> BuildEqualityDeleteSchema(
  const IcebergTableMetadataSchemas& schemas,
  std::span<const std::reference_wrapper<const IcebergDeleteScanEntry>>
    scan_entries) {
  std::vector<MultiFileColumnDefinition> schema;
  irs::containers::FlatHashSet<int32_t> field_ids;
  for (auto& scan_entry_ref : scan_entries) {
    auto& data_file = scan_entry_ref.get().file;
    if (data_file.equality_ids.empty()) {
      throw InvalidConfigurationException(
        "Equality-delete file '%s' has no 'equality_ids'", data_file.file_path);
    }
    for (auto field_id : data_file.equality_ids) {
      if (!field_ids.insert(field_id).second) {
        continue;
      }
      const auto newest = schemas.FindSchemaWithFieldId(field_id);
      if (!newest) {
        throw InvalidConfigurationException(
          "Equality-delete file '%s' references field id %d, but no table "
          "schema contains that field",
          data_file.file_path, field_id);
      }
      const auto path = IcebergEqualityDeleteColumns::PathOf(*newest, field_id);
      if (path.empty()) {
        throw InvalidConfigurationException(
          "Equality-delete file '%s' references field id %d, which is inside "
          "a list or a map",
          data_file.file_path, field_id);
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

static std::vector<MultiFileColumnDefinition> BuildPositionalDeleteSchema() {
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

static void ScanParquetDeleteFiles(
  const IcebergDeleteExecutionContext& context,
  std::span<const std::reference_wrapper<const IcebergDeleteScanEntry>>
    scan_entries,
  IcebergManifestEntryContentType content,
  IcebergDeleteScanResult& scan_result) {
  if (scan_entries.empty()) {
    return;
  }
  std::vector<Value> delete_file_paths;
  std::vector<OpenFileInfo> delete_file_infos;
  delete_file_paths.reserve(scan_entries.size());
  delete_file_infos.reserve(scan_entries.size());
  for (auto& scan_entry_ref : scan_entries) {
    auto& data_file = scan_entry_ref.get().file;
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
      : BuildEqualityDeleteSchema(context.metadata.GetSchemas(), scan_entries);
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
  std::vector<column_t> column_ids;
  column_ids.reserve(files.types.size());
  for (idx_t i = 0; i < files.types.size(); i++) {
    column_ids.push_back(i);
  }
  TableFunctionInitInput input(files.bind_data.get(), column_ids,
                               std::vector<idx_t>(), nullptr);
  auto global_state = files.function.init_global(context.context, input);
  auto local_state =
    files.function.init_local(execution_context, input, global_state.get());
  auto& multi_file_local_state = downCast<MultiFileLocalState>(*local_state);

  std::vector<std::reference_wrapper<IcebergEqualityDeleteFile>>
    equality_delete_files;
  absl::btree_map<std::vector<int32_t>, std::unique_ptr<EqualityDeleteKeys>>
    keys;
  if (content == IcebergManifestEntryContentType::EQUALITY_DELETES) {
    equality_delete_files.reserve(scan_entries.size());
    irs::containers::ReserveMore(scan_result.equality_delete_data,
                                 scan_entries.size());
    for (auto& scan_entry_ref : scan_entries) {
      auto& scan_entry = scan_entry_ref.get();
      auto& data_file = scan_entry.file;
      auto equality_delete = std::make_shared<IcebergEqualityDeleteFile>(
        data_file.file_path, data_file.equality_ids);
      equality_delete_files.emplace_back(*equality_delete);
      scan_result.equality_delete_data.push_back(
        {scan_entry.load, std::move(equality_delete)});
      if (auto& reader = keys[data_file.equality_ids]; !reader) {
        reader = std::make_unique<EqualityDeleteKeys>(
          context.context, multi_file_bind_data.reader_bind.schema,
          data_file.equality_ids);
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
    if (file_idx >= scan_entries.size()) {
      throw InternalException(
        "Delete batch reader index %llu is out of bounds for %llu files",
        file_idx, scan_entries.size());
    }
    auto& scan_entry = scan_entries[file_idx].get();
    if (content == IcebergManifestEntryContentType::POSITION_DELETES) {
      ScanPositionalDeleteFile(context, scan_entry, result);
    } else {
      ScanEqualityDeleteFile(context, scan_entry,
                             equality_delete_files[file_idx].get(), result,
                             *keys.at(scan_entry.file.equality_ids));
    }
  }
}

}  // namespace

IcebergDeleteScanResult IcebergDeleteFileScanner::ScanFiles(
  const IcebergDeleteExecutionContext& context,
  std::span<const IcebergDeleteScanEntry> entries) {
  IcebergDeleteScanResult result;
  std::vector<std::reference_wrapper<const IcebergDeleteScanEntry>>
    positional_delete_entries;
  std::vector<std::reference_wrapper<const IcebergDeleteScanEntry>>
    equality_delete_entries;
  for (auto& scan_entry : entries) {
    auto& data_file = scan_entry.file;
    if (absl::EqualsIgnoreCase(data_file.file_format, "parquet")) {
      switch (data_file.content) {
        case IcebergManifestEntryContentType::POSITION_DELETES:
          positional_delete_entries.emplace_back(scan_entry);
          break;
        case IcebergManifestEntryContentType::EQUALITY_DELETES:
          equality_delete_entries.emplace_back(scan_entry);
          break;
        default:
          throw InvalidConfigurationException(
            "Delete manifest references Parquet file '%s' with content type %d",
            data_file.file_path, static_cast<uint8_t>(data_file.content));
      }
    } else if (absl::EqualsIgnoreCase(data_file.file_format, "puffin")) {
      ScanPuffinFile(context, scan_entry);
    } else {
      throw NotImplementedException(
        "File format '%s' not supported for deletes, only supports 'parquet' "
        "and 'puffin' currently",
        data_file.file_format);
    }
  }
  ScanParquetDeleteFiles(context, positional_delete_entries,
                         IcebergManifestEntryContentType::POSITION_DELETES,
                         result);
  ScanParquetDeleteFiles(context, equality_delete_entries,
                         IcebergManifestEntryContentType::EQUALITY_DELETES,
                         result);
  return result;
}

namespace {

static void CompleteDeleteFileLoads(
  std::span<const std::shared_ptr<IcebergDeleteFileLoadState>> loads,
  const ErrorData& error) {
  for (auto& load : loads) {
    {
      absl::MutexLock guard(load->lock);
      load->error = error;
      load->complete = true;
    }
  }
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
  std::vector<IcebergDeleteScanEntry> scan_entries;
  std::vector<std::shared_ptr<IcebergDeleteFileLoadState>> required_loads;
  std::vector<std::shared_ptr<IcebergDeleteFileLoadState>> new_loads;
  {
    absl::MutexLock guard(lock);
    irs::containers::FlatHashSet<IcebergDeleteFileLoadState*> seen;
    for (auto& descriptor : descriptors) {
      std::shared_ptr<IcebergDeleteFileLoadState> load;
      auto& bucket =
        descriptor_loads[{descriptor.file_path, descriptor.content_offset}];
      for (auto& entry : bucket) {
        if (entry.first == descriptor) {
          load = entry.second;
          break;
        }
      }
      if (!load) {
        load = std::make_shared<IcebergDeleteFileLoadState>();
        bucket.emplace_back(descriptor, load);
        new_loads.push_back(load);
        scan_entries.push_back({descriptor, load});
      }
      if (seen.insert(load.get()).second) {
        required_loads.push_back(load);
      }
    }
  }
  // Publish every load claimed by this worker before waiting for other
  // builders. Keep the existing batched Parquet scan for newly selected delete
  // files.
  if (!scan_entries.empty()) {
    ErrorData error;
    try {
      auto scanned = IcebergDeleteFileScanner::ScanFiles(context, scan_entries);
      for (auto& entry : scanned.equality_delete_data) {
        if (entry.delete_file->equality_values.size()) {
          entry.load->equality_delete = std::move(entry.delete_file);
        }
      }
    } catch (std::exception& ex) {
      error = ErrorData(ex);
    } catch (...) {  // LCOV_EXCL_START
      error = ErrorData("Unknown exception while reading Iceberg delete files");
    }  // LCOV_EXCL_STOP
    CompleteDeleteFileLoads(new_loads, error);
  }
  std::vector<std::shared_ptr<IcebergDeleteData>> positions;
  for (auto& load : required_loads) {
    absl::MutexLock guard(load->lock);
    auto complete = [&load] { return load->complete; };
    load->lock.Await(absl::Condition(&complete));
    if (load->error.HasError()) {
      load->error.Throw();
    }
    if (load->equality_delete) {
      result.equality_deletes.emplace_back(*load->equality_delete);
    }
    auto entry = load->positional_deletes.find(data_file_path);
    if (entry != load->positional_deletes.end()) {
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
        throw InvalidConfigurationException(
          "Two deletion vectors reference the same data file in a scan task");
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
      combined->source_files.insert(combined->source_files.end(),
                                    position->source_files.begin(),
                                    position->source_files.end());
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
