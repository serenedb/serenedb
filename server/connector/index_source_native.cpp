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

#include "connector/index_source_native.h"

#include <absl/algorithm/container.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/common/enums/role_capability.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/hive_partitioning.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/multi_file/multi_file_states.hpp>
#include <iresearch/common/multi_file/table_function_multi_file.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/execution/execution_context.hpp>
#include <iresearch/formats/column/filter_selection.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parallel/thread_context.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache_util.hpp>
#include <iresearch/transaction/transaction.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/iceberg_files_reader.h"

namespace sdb::connector {
namespace {

enum class SchemaSource : uint8_t {
  FirstFiles,
  PresentFiles,
  HitFile,
  Table,
};

class IndexedFiles final : public duckdb::MultiFileList {
 public:
  IndexedFiles(std::span<const search::FileManifestEntry* const> files,
               std::string_view index_name, duckdb::idx_t hit,
               SchemaSource schema)
    : _files{files}, _index_name{index_name}, _hit{hit}, _schema{schema} {}

  duckdb::FileExpandResult GetExpandResult() const final {
    return _files.size() > 1 ? duckdb::FileExpandResult::MULTIPLE_FILES
                             : duckdb::FileExpandResult::SINGLE_FILE;
  }

  duckdb::idx_t GetTotalFileCount() const final { return _files.size(); }

  std::vector<duckdb::OpenFileInfo> GetSchemaFiles(
    duckdb::ClientContext& context, duckdb::idx_t max_files) const final {
    if (_schema == SchemaSource::FirstFiles) {
      return MultiFileList::GetSchemaFiles(context, max_files);
    }
    std::vector<duckdb::OpenFileInfo> files;
    if (_schema == SchemaSource::PresentFiles) {
      auto& fs = duckdb::FileSystem::GetFileSystem(context);
      files.resize(std::min(max_files, _files.size()));
      irs::ParallelFor(irs::QueryWorkers(context), files.size(), [&](size_t i) {
        auto file = GetFile(i);
        if (i == _hit || Readable(fs, file)) {
          files[i] = std::move(file);
        }
      });
      std::erase_if(files, [](const auto& file) { return file.path.empty(); });
    }
    if (files.empty()) {
      files.push_back(GetFile(_hit));
    }
    return files;
  }

 protected:
  duckdb::OpenFileInfo GetFile(duckdb::idx_t i) const final {
    duckdb::OpenFileInfo file;
    file.file_index = i;
    if (i >= _files.size()) {
      return file;
    }
    const auto& entry = *_files[i];
    if (_schema == SchemaSource::Table) {
      file = duckdb::IcebergMultiFileReader::FileInfo(entry.path, "parquet",
                                                      *entry.size, {}, {});
      file.file_index = i;
      return file;
    }
    file.path = entry.path;
    if (const auto version = entry.Version();
        version.file_size.IsValid() ||
        duckdb::CacheValidation::HasValidationMetadata(version)) {
      auto info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
      info->indexed_by = _index_name;
      info->file_size = version.file_size;
      info->last_modified = version.last_modified;
      if (!version.version_tag.empty() &&
          (duckdb::FileSystem::IsRemoteFile(file.path) ||
           !version.file_size.IsValid())) {
        info->etag = version.version_tag;
      }
      file.extended_info = std::move(info);
    }
    return file;
  }

 private:
  static bool Readable(duckdb::FileSystem& fs,
                       const duckdb::OpenFileInfo& file) {
    auto stats = fs.GetStatsIfExists(duckdb::OpenFileInfo{file.path});
    const auto* indexed = file.Indexed();
    return stats &&
           !(indexed &&
             duckdb::ExternalFileCacheUtil::ChangedSinceIndexed(
               *indexed, duckdb::ExternalFileCacheUtil::GetValidationInfo(
                           *std::move(stats))));
  }

  std::span<const search::FileManifestEntry* const> _files;
  std::string_view _index_name;
  duckdb::idx_t _hit;
  SchemaSource _schema;
};

const std::string* FindPartition(
  const absl::btree_map<std::string, std::string>& partitions,
  const duckdb::Identifier& name) {
  const auto it = absl::c_find_if(
    partitions, [&](const auto& partition) { return name == partition.first; });
  return it == partitions.end() ? nullptr : &it->first;
}

bool NamesVirtualColumn(const duckdb::Identifier& name) {
  return name == "filename" || name == "file_index" ||
         name == "file_row_number";
}

const duckdb::MultiFileColumnDefinition* FindColumn(
  std::span<const duckdb::MultiFileColumnDefinition> columns,
  const duckdb::Identifier& name) {
  const auto it = absl::c_find_if(
    columns, [&](const auto& column) { return column.name == name; });
  return it == columns.end() ? nullptr : &*it;
}

bool HasFieldsOf(const duckdb::LogicalType& source,
                 const duckdb::LogicalType& asked) {
  return !asked.IsNested() || duckdb::LogicalType::DefaultForceMaxLogicalType(
                                source, asked) == source;
}

std::unique_ptr<duckdb::ExpressionFilter> FilterOf(
  const duckdb::TableFilterSet* filters, duckdb::idx_t slot) {
  if (!filters) {
    return nullptr;
  }
  const auto filter =
    filters->TryGetFilterByColumnIndex(duckdb::ProjectionIndex(slot));
  if (!filter) {
    return nullptr;
  }
  return duckdb::ExpressionFilter::GetExpressionFilter(
           *filter, "NativeIndexSource::FilterOf")
    .Copy();
}

}  // namespace

NativeIndexSource::NativeIndexSource(
  duckdb::ClientContext& context, ViewFastPath fast_path,
  duckdb::optional_ptr<duckdb::TableCatalogEntry> table,
  const search::FileManifest* file_manifest, std::string index_name,
  std::span<const duckdb::idx_t> projected_columns,
  std::span<const duckdb::LogicalType> projected_types,
  std::span<const ColumnId> bind_column_ids,
  duckdb::TableFilterSet* pushed_filters)
  : ViewIndexSourceBase{std::move(fast_path)},
    _index_name{std::move(index_name)} {
  if (table) {
    BindTable(context, *table, projected_columns, projected_types,
              bind_column_ids);
    StartLookup(context, pushed_filters);
    return;
  }
  ListFiles(context, file_manifest);
  _asked = {.columns = {projected_columns.begin(), projected_columns.end()},
            .types = {projected_types.begin(), projected_types.end()},
            .bind_column_ids = bind_column_ids,
            .filters = pushed_filters};
  if (!_no_files) {
    ListColumns(context);
  }
}

void NativeIndexSource::StartLookup(
  duckdb::ClientContext& context,
  const duckdb::TableFilterSet* pushed_filters) {
  BuildPushedFilters(pushed_filters);
  SDB_ASSERT(_source->function.get_lookup_function);
  _lookup = _source->function.get_lookup_function(context, *_source);
  duckdb::TableFunctionInitInput init(_source->bind_data.get(),
                                      _source->GetColumnIds(), {},
                                      _pushed_filters.get());
  init.bound_role = _source->bound_role;
  if (_lookup.init_global) {
    _global = _lookup.init_global(context, init);
  }
  if (_lookup.init_local) {
    duckdb::ThreadContext thread{context};
    duckdb::ExecutionContext exec{context, thread, nullptr};
    _local = _lookup.init_local(exec, init, _global.get());
  }
  if (_by_file) {
    _keys.Initialize(context, std::vector<duckdb::LogicalType>{
                                duckdb::LogicalType::UBIGINT,
                                duckdb::LogicalType::BIGINT,
                              });
  } else {
    _keys.InitializeEmpty(
      std::vector<duckdb::LogicalType>{duckdb::LogicalType::ROW_TYPE});
  }
  if (HasDerivedColumns()) {
    std::vector<duckdb::LogicalType> types;
    types.reserve(_source->GetColumnIds().size());
    for (const auto& column : _source->GetColumnIds()) {
      types.push_back(_source->GetColumnType(column));
    }
    _lookup_target.Initialize(context, types);
  }
}

void NativeIndexSource::BindTable(
  duckdb::ClientContext& context, duckdb::TableCatalogEntry& table,
  std::span<const duckdb::idx_t> projected_columns,
  std::span<const duckdb::LogicalType> projected_types,
  std::span<const ColumnId> bind_column_ids) {
  // Registers the attached database with the meta transaction, keeping it
  // alive for the query even if it is detached concurrently.
  duckdb::Transaction::Get(context, table.ParentCatalog());
  _source = BindTableScan(
    context, table,
    duckdb::EntryLookupInfo{duckdb::CatalogType::TABLE_ENTRY,
                            duckdb::QualifiedName(table.name), nullptr,
                            duckdb::QueryErrorContext{}});
  const auto& columns = table.GetColumns();
  auto& column_ids = _source->GetMutableColumnIds();
  const auto add_column = [&](duckdb::LogicalIndex index) {
    const auto& column = columns.GetColumn(index);
    if (column.Category() == duckdb::TableColumnType::GENERATED_VIRTUAL) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot materialise generated column \"",
                column.Name().GetIdentifierName(), "\" of \"",
                table.name.GetIdentifierName(), "\" through an index lookup"));
    }
    _lookup_columns.push_back(column_ids.size());
    column_ids.emplace_back(index.index);
    return column.Type();
  };
  irs::containers::FlatHashMap<duckdb::idx_t, duckdb::idx_t> id_to_pos;
  id_to_pos.reserve(columns.LogicalColumnCount());
  duckdb::idx_t pos = 0;
  for (const auto& col : columns.Logical()) {
    id_to_pos.emplace(TableColumnId(col), pos++);
  }
  InitProjection(
    context, projected_columns, projected_types, bind_column_ids,
    [&](std::string_view) -> duckdb::idx_t {
      SDB_ASSERT(false, "table index sources resolve columns by id");
      return 0;
    },
    [&](duckdb::idx_t col_id) {
      auto it = id_to_pos.find(col_id);
      SDB_ENSURE(it != id_to_pos.end(), "column id is not on the store table");
      SDB_ASSERT(it->second < columns.LogicalColumnCount());
      return add_column(duckdb::LogicalIndex(it->second));
    });
}

void NativeIndexSource::ListFiles(duckdb::ClientContext& context,
                                  const search::FileManifest* file_manifest) {
  _by_file = true;
  if (file_manifest) {
    _files.reserve(file_manifest->entries.size());
    for (const auto& [id, entry] : file_manifest->entries) {
      _files.push_back(&entry);
    }
  }
  _no_files = _files.empty();
  if (_fast_path.ReadsIceberg() && !_no_files) {
    _table = &file_manifest->table;
    if (_table->columns.empty()) [[unlikely]] {
      duckdb::ExternalFileCacheUtil::ThrowIndexOutOfDate(
        _index_name, "it has no record of the columns of its table");
    }
  }
  absl::c_sort(_files, [](const auto* a, const auto* b) {
    return a->file_id < b->file_id;
  });
  _file_positions.reserve(_files.size());
  for (const auto* file : _files) {
    context.CheckFileAccess(file->path,
                            duckdb::RoleCapability::ReadServerFiles);
    _file_positions.emplace(file->file_id, _file_positions.size());
  }
}

void NativeIndexSource::ListColumns(duckdb::ClientContext& context) {
  _columns.reserve(_asked.columns.size());
  for (duckdb::idx_t slot = 0; slot < _asked.columns.size(); ++slot) {
    const auto column = _asked.columns[slot];
    if (column == duckdb::DConstants::INVALID_INDEX) {
      continue;
    }
    auto& asked =
      _columns.emplace_back(FileColumn{.slot = slot,
                                       .type = _asked.types[slot],
                                       .kind = _fast_path.KindOf(column)});
    if (!_fast_path.projection_columns.empty()) {
      asked.name = duckdb::Identifier{_fast_path.projection_columns[column]};
    }
  }
  if (!_fast_path.NamesReaderColumns()) {
    return;
  }
  auto options = ReaderFileOptions(context, _fast_path);
  const auto partitions = duckdb::HivePartitioning::Parse(_files.front()->path);
  if (!_table && absl::c_any_of(_columns, [&](const auto& asked) {
        return FindPartition(partitions, asked.name);
      })) {
    IndexedFiles files{_files, _index_name, 0, SchemaSource::FirstFiles};
    options.AutoDetectHivePartitioning(files, context);
  }
  FindDerivedColumns(context, options);
  if (_lookup_columns.empty()) {
    duckdb::idx_t column = 0;
    InitProjection(
      context, _asked.columns, _asked.types, _asked.bind_column_ids,
      [](std::string_view) { return duckdb::DConstants::INVALID_INDEX; },
      [&](duckdb::idx_t) { return _columns[column++].type; });
  }
}

void NativeIndexSource::FindDerivedColumns(
  duckdb::ClientContext& context, const duckdb::MultiFileOptions& options) {
  const auto partitions = duckdb::HivePartitioning::Parse(_files.front()->path);
  for (duckdb::idx_t column = 0; column < _columns.size(); ++column) {
    auto& asked = _columns[column];
    const auto* partition = FindPartition(partitions, asked.name);
    duckdb::LogicalType reader_type = duckdb::LogicalType::VARCHAR;
    if (options.file_row_number && asked.name == "file_row_number") {
      reader_type = duckdb::LogicalType::BIGINT;
      _row_number.emplace(RowNumber{
        .column = column, .filter = FilterOf(_asked.filters, asked.slot)});
      if (_row_number->filter) {
        _row_number->filter_state =
          duckdb::TableFilterState::Initialize(context, *_row_number->filter);
      }
    } else if (options.filename && asked.name == options.filename_column) {
      _file_constants.push_back(
        {.column = column, .filter = FilterOf(_asked.filters, asked.slot)});
    } else if (options.hive_partitioning && partition) {
      reader_type = options.GetHiveLogicalType(*partition);
      _file_constants.push_back(
        {.column = column,
         .partition = *partition,
         .filter = FilterOf(_asked.filters, asked.slot)});
    } else if (const auto* field = FindPartitionField(asked.name)) {
      reader_type = field->type;
      _file_constants.push_back(
        {.column = column,
         .partition_field = field->GetIdentifierFieldId(),
         .filter = FilterOf(_asked.filters, asked.slot)});
    } else {
      _lookup_columns.push_back(column);
      continue;
    }
    asked.derived = true;
    if (asked.kind != ViewColumnKind::Plain) {
      asked.type = std::move(reader_type);
    }
  }
}

const duckdb::MultiFileColumnDefinition* NativeIndexSource::FindPartitionField(
  const duckdb::Identifier& name) const {
  if (!_table) {
    return nullptr;
  }
  const auto* field = FindColumn(_table->columns, name);
  if (!field || !absl::c_all_of(_files, [&](const auto* file) {
        return file->partition_constants.contains(
          field->GetIdentifierFieldId());
      })) {
    return nullptr;
  }
  return field;
}

std::vector<duckdb::MultiFileColumnDefinition>
NativeIndexSource::FindTableColumns(duckdb::ClientContext& context) const {
  if (!_fast_path.NamesReaderColumns()) {
    return _table->columns;
  }
  std::vector<duckdb::MultiFileColumnDefinition> columns;
  columns.reserve(_lookup_columns.size());
  std::optional<search::IcebergTableColumns> current;
  for (const auto column : _lookup_columns) {
    const auto& asked = _columns[column];
    if (FindColumn(columns, asked.name)) {
      continue;
    }
    const auto* found = FindColumn(_table->columns, asked.name);
    if (!found) {
      found = FindColumn(_table->former_columns, asked.name);
    }
    if (!found || (asked.kind == ViewColumnKind::Plain &&
                   !HasFieldsOf(found->type, asked.type))) {
      if (!current) {
        const auto source = BindFastPathSource(context, _fast_path);
        current = TableColumnsOf(
          _fast_path, source->bind_data->Cast<duckdb::MultiFileBindData>());
      }
      const auto* live = FindColumn(current->columns, asked.name);
      if (live && (!found || live->GetIdentifierFieldId() ==
                               found->GetIdentifierFieldId())) {
        found = live;
      }
    }
    if (found) {
      columns.push_back(*found);
    }
  }
  return columns;
}

void NativeIndexSource::BindFiles(duckdb::ClientContext& context,
                                  duckdb::idx_t hit) {
  const bool names_reader_columns = _fast_path.NamesReaderColumns();
  auto schema = SchemaSource::HitFile;
  if (_table) {
    schema = SchemaSource::Table;
  } else if (!names_reader_columns) {
    schema = SchemaSource::FirstFiles;
  } else if (_fast_path.samples_files ||
             (!_fast_path.fixed_columns &&
              absl::c_any_of(_lookup_columns, [&](duckdb::idx_t column) {
                const auto& asked = _columns[column];
                return asked.kind == ViewColumnKind::Cast ||
                       NamesVirtualColumn(asked.name);
              }))) {
    schema = SchemaSource::PresentFiles;
  }
  auto files = std::make_shared<IndexedFiles>(_files, _index_name, hit, schema);
  if (_table) {
    auto info = std::make_shared<IcebergFilesInfo>();
    info->columns = FindTableColumns(context);
    info->name_mappings = _table->name_mappings;
    info->files = _files;
    _source =
      BindIcebergFiles(context, _fast_path, std::move(files), std::move(info));
  } else {
    _source = BindFastPathSource(context, _fast_path, std::move(files));
  }
  auto& multi_bd = _source->bind_data->Cast<duckdb::MultiFileBindData>();
  const auto names =
    _table ? multi_bd.names : _fast_path.SourceNames(multi_bd.names);
  const SourceColumns by_name{names, &duckdb::Identifier::GetIdentifierName};
  if (!names_reader_columns) {
    const bool by_position = _fast_path.projection_columns.empty();
    for (auto& asked : _columns) {
      const auto position = by_position
                              ? _asked.columns[asked.slot]
                              : by_name(asked.name.GetIdentifierName());
      if (position >= multi_bd.names.size()) [[unlikely]] {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("the source of the indexed view has fewer "
                                "columns than the view"));
      }
      asked.name = multi_bd.names[position];
    }
    FindDerivedColumns(context, multi_bd.file_options);
  }
  const auto add_column = [&](std::string_view name,
                              const duckdb::LogicalType& type) {
    const duckdb::Identifier id{std::string{name}};
    multi_bd.names.push_back(id);
    multi_bd.types.push_back(type);
    multi_bd.columns.push_back(
      duckdb::MultiFileColumnDefinition::CreateFromNameAndType(id, type));
    _source->names.push_back(id);
    _source->returned_types.push_back(type);
    return multi_bd.types.size() - 1;
  };
  const bool sampled_schema =
    _fast_path.samples_files && !multi_bd.file_options.union_by_name;
  auto& column_ids = _source->GetMutableColumnIds();
  duckdb::idx_t column = 0;
  InitProjection(
    context, _asked.columns, _asked.types, _asked.bind_column_ids,
    [&](std::string_view name) {
      const auto& asked = _columns[column];
      if (asked.derived) {
        return duckdb::DConstants::INVALID_INDEX;
      }
      if (const auto position = by_name.Find(name)) {
        return *position;
      }
      return _table || sampled_schema ||
                 asked.kind == ViewColumnKind::Computed ||
                 NamesVirtualColumn(asked.name)
               ? by_name(name)
               : add_column(name, asked.type);
    },
    [&](duckdb::idx_t file_col_idx) {
      const auto& asked = _columns[column++];
      if (asked.derived) {
        return asked.type;
      }
      SDB_ASSERT(file_col_idx < multi_bd.types.size());
      column_ids.emplace_back(file_col_idx);
      if (asked.kind != ViewColumnKind::Plain) {
        return multi_bd.types[file_col_idx];
      }
      if (const auto& type = multi_bd.types[file_col_idx]; type != asked.type) {
        if (_table && asked.type.IsNested()) {
          if (!HasFieldsOf(type, asked.type) ||
              FilterOf(_asked.filters, asked.slot)) [[unlikely]] {
            duckdb::ExternalFileCacheUtil::ThrowIndexOutOfDate(
              _index_name,
              absl::StrCat("the fields of column \"",
                           asked.name.GetIdentifierName(), "\" changed"));
          }
          return type;
        }
        duckdb::TableFunctionMultiFileWrapper::SetColumnType(
          multi_bd, file_col_idx, asked.type);
        _source->returned_types[file_col_idx] = asked.type;
      }
      return asked.type;
    });
  if (!_lookup_columns.empty()) {
    StartLookup(context, _asked.filters);
  }
}

void NativeIndexSource::BuildPushedFilters(
  const duckdb::TableFilterSet* input_filters) {
  auto set = std::make_unique<duckdb::TableFilterSet>();
  for (duckdb::idx_t k = 0; k < _lookup_columns.size(); ++k) {
    if (auto filter =
          FilterOf(input_filters, _real_proj_slots[_lookup_columns[k]])) {
      set->PushFilter(duckdb::ProjectionIndex(k), std::move(filter));
    }
  }
  if (set->HasFilters()) {
    _pushed_filters = std::move(set);
  }
}

const NativeIndexSource::FileConstants& NativeIndexSource::ConstantsOf(
  duckdb::ClientContext& context, duckdb::idx_t file) {
  const auto [it, inserted] = _constants.try_emplace(file);
  auto& constants = it->second;
  if (!inserted || _file_constants.empty()) {
    return constants;
  }
  const auto& path = _files[file]->path;
  const auto partitions = duckdb::HivePartitioning::Parse(path);
  constants.values.reserve(_file_constants.size());
  for (const auto& constant : _file_constants) {
    duckdb::Value value{path};
    if (constant.partition_field) {
      value = _files[file]
                ->partition_constants.at(*constant.partition_field)
                .DefaultCastAs(_columns[constant.column].type);
    } else if (constant.partition) {
      const auto entry = partitions.find(*constant.partition);
      SDB_ENSURE(entry != partitions.end(),
                 "the files under an index have different partitions");
      value = duckdb::HivePartitioning::GetValue(
        context, *constant.partition, entry->second,
        _columns[constant.column].type);
    }
    if (constant.filter &&
        !constant.filter->EvaluateWithConstant(context, value)) {
      constants.match = false;
    }
    constants.values.push_back(std::move(value));
  }
  return constants;
}

void NativeIndexSource::SelectFileKeys(duckdb::ClientContext& context,
                                       duckdb::Vector& pk,
                                       duckdb::idx_t count) {
  _selected.clear();
  _key_files.clear();
  _key_rows.clear();
  const uint64_t* files = nullptr;
  const int64_t* rows = nullptr;
  if (IsGlobPK(_fast_path.pk_spec)) {
    const auto& entries = duckdb::StructVector::GetEntries(pk);
    SDB_ASSERT(entries.size() == 2);
    files = duckdb::FlatVector::GetData<uint64_t>(entries[0]);
    rows = duckdb::FlatVector::GetData<int64_t>(entries[1]);
  } else {
    rows = duckdb::FlatVector::GetData<int64_t>(pk);
  }
  for (duckdb::idx_t i = 0; i < count; ++i) {
    duckdb::idx_t file = 0;
    if (files) {
      const auto it = _file_positions.find(files[i]);
      if (it == _file_positions.end()) {
        // A doc committed by an in-flight (or died) pass: its id is not part
        // of the published manifest version, so it is not readable until the
        // pass's Finalize publishes -- reads reflect complete versions only.
        continue;
      }
      file = it->second;
    }
    if (!ConstantsOf(context, file).match) {
      continue;
    }
    _selected.push_back(i);
    _key_files.push_back(file);
    _key_rows.push_back(rows[i]);
  }
  if (!_row_number || !_row_number->filter_state || _selected.empty()) {
    return;
  }
  const auto selected = _selected.size();
  duckdb::Vector numbers(duckdb::LogicalType::BIGINT, selected);
  {
    auto writer = duckdb::FlatVector::Writer<int64_t>(numbers, selected);
    for (const auto row : _key_rows) {
      writer.WriteValue(row);
    }
  }
  duckdb::SelectionVector sel;
  duckdb::idx_t approved = selected;
  irs::FilterSelection(sel, numbers, *_row_number->filter_state, selected,
                       approved);
  for (duckdb::idx_t k = 0; k < approved; ++k) {
    const auto position = sel.get_index(k);
    _selected[k] = _selected[position];
    _key_files[k] = _key_files[position];
    _key_rows[k] = _key_rows[position];
  }
  _selected.resize(approved);
  _key_files.resize(approved);
  _key_rows.resize(approved);
}

void NativeIndexSource::FillDerivedColumns(duckdb::ClientContext& context,
                                           duckdb::idx_t rows) {
  for (duckdb::idx_t k = 0; k < _lookup_columns.size(); ++k) {
    duckdb::VectorOperations::Copy(
      _lookup_target.data[k], _tf_target.data[_lookup_columns[k]], rows, 0, 0);
  }
  for (size_t c = 0; c < _file_constants.size(); ++c) {
    auto& target = _tf_target.data[_file_constants[c].column];
    for (duckdb::idx_t r = 0; r < rows;) {
      const auto file = _key_files[_survivor_idx[r]];
      auto end = r + 1;
      while (end < rows && _key_files[_survivor_idx[end]] == file) {
        ++end;
      }
      duckdb::Vector constant(ConstantsOf(context, file).values[c],
                              duckdb::count_t(end - r));
      duckdb::VectorOperations::Copy(constant, target, end - r, 0, r);
      r = end;
    }
  }
  if (_row_number) {
    auto numbers = duckdb::FlatVector::Writer<int64_t>(
      _tf_target.data[_row_number->column], rows);
    for (duckdb::idx_t r = 0; r < rows; ++r) {
      numbers.WriteValue(_key_rows[_survivor_idx[r]]);
    }
  }
}

duckdb::idx_t NativeIndexSource::Lookup(duckdb::ClientContext& context,
                                        duckdb::Vector& pk,
                                        duckdb::idx_t count) {
  if (_by_file) {
    const auto keys = _selected.size();
    _keys.Reset();
    {
      auto files = duckdb::FlatVector::Writer<uint64_t>(_keys.data[0], keys);
      for (const auto file : _key_files) {
        files.WriteValue(file);
      }
    }
    {
      auto rows = duckdb::FlatVector::Writer<int64_t>(_keys.data[1], keys);
      for (const auto row : _key_rows) {
        rows.WriteValue(row);
      }
    }
    _keys.SetChildCardinality(keys);
  } else {
    _keys.data[0].Reference(pk);
    _keys.SetChildCardinality(count);
  }

  auto& target = HasDerivedColumns() ? _lookup_target : _tf_target;
  if (HasDerivedColumns()) {
    _lookup_target.Reset();
  }
  duckdb::ThreadContext thread{context};
  duckdb::ExecutionContext exec{context, thread, nullptr};
  duckdb::TableFunctionInput in(_source->bind_data.get(), _local.get(),
                                _global.get());
  in.pk_survivors = std::span{_survivor_idx}.first(_keys.size());
  _lookup.in_out_function(exec, in, _keys, target);
  return target.size();
}

duckdb::idx_t NativeIndexSource::Materialize(duckdb::ClientContext& context,
                                             duckdb::Vector& pk,
                                             duckdb::idx_t count,
                                             duckdb::DataChunk& output) {
  if (count == 0 || _no_files) {
    return 0;
  }
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  if (_by_file) {
    if (!_source && !_fast_path.NamesReaderColumns()) {
      BindFiles(context, 0);
    }
    SelectFileKeys(context, pk, count);
    if (_selected.empty()) {
      return 0;
    }
    if (!_source && !_lookup_columns.empty()) {
      BindFiles(context, _key_files.front());
    }
  }
  AliasOutput(output);
  _survivor_idx.resize(count);
  auto rows = _selected.size();
  if (_lookup.in_out_function) {
    rows = Lookup(context, pk, count);
  } else {
    absl::c_iota(_survivor_idx, 0);
  }
  if (HasDerivedColumns()) {
    FillDerivedColumns(context, rows);
  }
  if (_by_file) {
    for (duckdb::idx_t r = 0; r < rows; ++r) {
      _survivor_idx[r] = _selected[_survivor_idx[r]];
    }
  }
  _tf_target.SetChildCardinality(rows);

  RunCastPass(output, rows);
  GatherNonLookupColumns(output, rows);
  return rows;
}

}  // namespace sdb::connector
