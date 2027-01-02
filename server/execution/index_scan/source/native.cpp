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

#include "server/execution/index_scan/source/native.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <ranges>
#include <string_view>

#include "iresearch/io/cache/external_file_cache_util.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/formats/multi_file/hive_partitioning.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/remote/iceberg/planning/files_reader.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

class IndexedFiles final : public duckdb::MultiFileList {
 public:
  IndexedFiles(std::span<const search::FileManifestEntry* const> files,
               const ViewFastPath& source, std::string_view index_name,
               duckdb::idx_t hit)
    : _files{files}, _source{source}, _index_name{index_name}, _hit{hit} {}

  duckdb::FileExpandResult GetExpandResult() const final {
    return _files.size() > 1 ? duckdb::FileExpandResult::MULTIPLE_FILES
                             : duckdb::FileExpandResult::SINGLE_FILE;
  }

  duckdb::idx_t GetTotalFileCount() const final { return _files.size(); }

  irs::TrackedVector<duckdb::OpenFileInfo> GetSchemaFiles(
    duckdb::ClientContext& context, duckdb::idx_t max_files) const final {
    if (!_source.samples_files) {
      return {GetFile(_hit)};
    }
    auto& fs = duckdb::FileSystem::GetFileSystem(context);
    irs::TrackedVector<duckdb::OpenFileInfo> files(
      std::min<size_t>(max_files, _files.size()));
    irs::ParallelFor(irs::QueryWorkers(context), files.size(), [&](size_t i) {
      auto file = GetFile(i);
      if (i == _hit || Readable(fs, file)) {
        files[i] = std::move(file);
      }
    });
    std::erase_if(files, [](const auto& file) { return file.path.empty(); });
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
    if (_source.ReadsIceberg()) {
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
      info->indexed_tail = entry.tail;
      info->file_size = version.file_size;
      info->last_modified = version.last_modified;
      if (!version.version_tag.empty() &&
          duckdb::FileSystem::IsRemoteFile(file.path)) {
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
  const ViewFastPath& _source;
  std::string_view _index_name;
  duckdb::idx_t _hit;
};

const std::string* FindPartition(
  const absl::btree_map<std::string, std::string>& partitions,
  std::string_view name) {
  const auto it = absl::c_find_if(partitions, [&](const auto& partition) {
    return duckdb::Identifier{partition.first} == name;
  });
  return it == partitions.end() ? nullptr : &it->first;
}

}  // namespace

NativeIndexSource::NativeIndexSource(duckdb::ClientContext& context,
                                     ViewFastPath fast_path,
                                     const search::FileManifest* file_manifest,
                                     std::string index_name,
                                     const LookupColumns& columns,
                                     duckdb::TableFilterSet* pushed_filters)
  : ViewIndexSourceBase{std::move(fast_path)},
    _index_name{std::move(index_name)} {
  SDB_ASSERT(file_manifest);
  ListFiles(context, *file_manifest);
  if (!_files.empty()) {
    ListColumns(context, columns, pushed_filters);
  }
}

void NativeIndexSource::ListFiles(duckdb::ClientContext& context,
                                  const search::FileManifest& manifest) {
  _files.reserve(manifest.entries.size());
  for (const auto& [id, entry] : manifest.entries) {
    if (_fast_path.server == 0) {
      ConnectionContext::Get(context).CheckFileAccess(
        entry.path, duckdb::RoleCapability::ReadServerFiles);
    }
    _files.push_back(&entry);
  }
  if (_fast_path.ReadsIceberg()) {
    _table = &manifest.table;
  }
  absl::c_sort(_files, [](const auto* a, const auto* b) {
    return a->file_id < b->file_id;
  });
  _file_positions.reserve(_files.size());
  for (const auto* file : _files) {
    _file_positions.emplace(file->file_id, _file_positions.size());
  }
}

duckdb::MultiFileOptions NativeIndexSource::FindFileOptions(
  duckdb::ClientContext& context, std::span<const AskedColumn> columns,
  const absl::btree_map<std::string, std::string>& partitions) const {
  auto options = FileOptionsOf(context, _fast_path);
  if (!_table && absl::c_any_of(columns, [&](const AskedColumn& column) {
        return FindPartition(partitions, column.name);
      })) {
    options.hive_types_autocast = false;
    IndexedFiles files{_files, _fast_path, _index_name, 0};
    options.AutoDetectHivePartitioning(files, context);
  } else {
    options.hive_partitioning = false;
  }
  return options;
}

void NativeIndexSource::ListColumns(duckdb::ClientContext& context,
                                    const LookupColumns& columns,
                                    const duckdb::TableFilterSet* filters) {
  const auto seen = ColumnsSeenBy(_fast_path);
  const auto names = seen | std::views::transform([](const auto* column) {
                       return std::string_view{column->name};
                     }) |
                     std::ranges::to<std::vector>();
  std::vector<AskedColumn> asked;
  InitProjection(context, columns, names, [&](duckdb::idx_t column) {
    const auto& [name, field] = asked.emplace_back(
      names[column], _table ? _table->Find(names[column]) : nullptr);
    if (_table && !field) [[unlikely]] {
      duckdb::ExternalFileCacheUtil::ThrowIndexOutOfDate(
        _index_name,
        absl::StrCat("it has no record of column \"", name, "\" of its table"));
    }
    return field && field->type.IsNested() ? field->type : seen[column]->type;
  });
  const auto partitions = duckdb::HivePartitioning::Parse(_files.front()->path);
  const auto options = FindFileOptions(context, asked, partitions);
  for (duckdb::idx_t column = 0; column != asked.size(); ++column) {
    const duckdb::Identifier name{asked[column].name};
    const auto* field = asked[column].field;
    auto filter = FilterOf(context, filters, column);
    if (options.file_row_number && name == "file_row_number") {
      _row_number.emplace(
        RowNumber{.column = column, .filter = std::move(filter)});
      if (_row_number->filter) {
        _row_number->filter_state = duckdb::ExpressionFilterState::Initialize(
          context, *_row_number->filter);
      }
    } else if (options.filename && name == options.filename_column) {
      _file_constants.push_back(
        {.column = column, .filter = std::move(filter)});
    } else if (const auto* partition = options.hive_partitioning
                                         ? FindPartition(partitions, name)
                                         : nullptr) {
      _file_constants.push_back({
        .column = column,
        .partition = *partition,
        .filter = std::move(filter),
      });
    } else if (field && absl::c_all_of(_files, [&](const auto* file) {
                 return file->partition_constants.contains(
                   field->GetIdentifierFieldId());
               })) {
      _file_constants.push_back({
        .column = column,
        .partition_field = field->GetIdentifierFieldId(),
        .filter = std::move(filter),
      });
    } else {
      _lookup_columns.push_back({
        .column = column,
        .source = asked[column],
        .filter = std::move(filter),
      });
    }
  }
}

std::unique_ptr<duckdb::ExpressionFilter> NativeIndexSource::FilterOf(
  duckdb::ClientContext& context, const duckdb::TableFilterSet* filters,
  duckdb::idx_t column) const {
  if (!filters) {
    return nullptr;
  }
  const auto filter = filters->TryGetFilterByColumnIndex(
    duckdb::ProjectionIndex(_real_proj_slots[column]));
  if (!filter) {
    return nullptr;
  }
  auto of_source = duckdb::ExpressionFilter::GetExpressionFilter(
                     *filter, "NativeIndexSource::FilterOf")
                     .Copy();
  if (_cast_executors[column]) {
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundReferenceExpression>(
      of_source->expr, [&](const duckdb::BoundReferenceExpression& value,
                           std::unique_ptr<duckdb::Expression>& reference) {
        reference = ValueOf(context, column, value.Index());
      });
  }
  return of_source;
}

void NativeIndexSource::BindFiles(duckdb::ClientContext& context,
                                  duckdb::idx_t hit) {
  auto files =
    std::make_shared<IndexedFiles>(_files, _fast_path, _index_name, hit);
  _source = _table ? BindIcebergFiles(context, _fast_path, std::move(files),
                                      FieldsToRead())
                   : BindFastPathSource(context, _fast_path, std::move(files));
  auto& multi_bd =
    irs::utils::downCast<duckdb::MultiFileBindData>(*_source->bind_data);
  const auto add_column = [&](std::string_view column,
                              const duckdb::LogicalType& type) {
    const duckdb::Identifier name{column};
    multi_bd.names.push_back(name);
    multi_bd.types.push_back(type);
    multi_bd.columns.push_back(
      duckdb::MultiFileColumnDefinition::CreateFromNameAndType(name, type));
    _source->names.push_back(name);
    _source->returned_types.push_back(type);
    return multi_bd.types.size() - 1;
  };
  const auto wanted = _lookup_columns |
                      std::views::transform([](const ReadColumn& read) {
                        return read.source.name;
                      }) |
                      std::ranges::to<std::vector>();
  const auto positions =
    duckdb::MatchNames(wanted, std::vector<std::string_view>{
                                 multi_bd.names.begin(), multi_bd.names.end()});
  auto& column_ids = _source->GetMutableColumnIds();
  auto filters = std::make_unique<duckdb::TableFilterSet>();
  std::vector<duckdb::LogicalType> types;
  types.reserve(_lookup_columns.size());
  for (duckdb::idx_t i = 0; i != _lookup_columns.size(); ++i) {
    auto& read = _lookup_columns[i];
    const auto& type = types.emplace_back(_scratch_types[read.column]);
    auto position = positions[i];
    if (position == duckdb::DConstants::INVALID_INDEX) {
      position = add_column(read.source.name, type);
    } else if (multi_bd.types[position] != type) {
      duckdb::TableFunctionMultiFileWrapper::SetColumnType(multi_bd, position,
                                                           type);
      _source->returned_types[position] = type;
    }
    column_ids.emplace_back(position);
    if (read.filter) {
      filters->PushFilter(duckdb::ProjectionIndex(i), std::move(read.filter));
    }
  }
  if (filters->HasFilters()) {
    _pushed_filters = std::move(filters);
  }
  SDB_ASSERT(_source->function.get_lookup_function);
  _lookup = _source->function.get_lookup_function(context, *_source);
  duckdb::TableFunctionInitInput init(_source->bind_data.get(),
                                      _source->GetColumnIds(), {},
                                      _pushed_filters.get());
  init.scope = _source->scope.get();
  if (_lookup.init_global) {
    _global = _lookup.init_global(context, init);
  }
  if (_lookup.init_local) {
    duckdb::ThreadContext thread{context};
    duckdb::ExecutionContext exec{context, thread, nullptr};
    _local = _lookup.init_local(exec, init, _global.get());
  }
  _keys.Initialize(context, std::vector<duckdb::LogicalType>{
                              duckdb::LogicalType::UBIGINT,
                              duckdb::LogicalType::BIGINT,
                            });
  if (HasDerivedColumns()) {
    _lookup_target.Initialize(context, types);
  }
}

std::shared_ptr<IcebergFilesInfo> NativeIndexSource::FieldsToRead() const {
  auto info = std::make_shared<IcebergFilesInfo>();
  info->name_mappings = _table->name_mappings;
  info->files = _files;
  for (const auto& read : _lookup_columns) {
    const auto& field = *read.source.field;
    if (absl::c_none_of(info->columns, [&](const auto& known) {
          return known.name == field.name;
        })) {
      info->columns.push_back(field);
    }
  }
  return info;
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
    const auto& type = _scratch_types[constant.column];
    duckdb::Value value{type};
    if (constant.partition_field) {
      value = _files[file]
                ->partition_constants.at(*constant.partition_field)
                .DefaultCastAs(type);
    } else if (!constant.partition) {
      value = duckdb::Value(path);
    } else if (const auto entry = partitions.find(*constant.partition);
               entry != partitions.end()) {
      value = duckdb::HivePartitioning::GetValue(context, *constant.partition,
                                                 entry->second, type);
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
  _row_number->filter_state->executor->FilterSelection(sel, numbers, selected,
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
    duckdb::VectorOperations::Copy(_lookup_target.data[k],
                                   _tf_target.data[_lookup_columns[k].column],
                                   rows, 0, 0);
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

duckdb::idx_t NativeIndexSource::Lookup(duckdb::ClientContext& context) {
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
  if (count == 0 || _files.empty()) {
    return 0;
  }
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  SelectFileKeys(context, pk, count);
  if (_selected.empty()) {
    return 0;
  }
  AliasOutput(output);
  _survivor_idx.resize(count);
  auto rows = _selected.size();
  if (_lookup_columns.empty()) {
    absl::c_iota(_survivor_idx, 0);
  } else {
    if (!_source) {
      BindFiles(context, _key_files.front());
    }
    rows = Lookup(context);
  }
  if (HasDerivedColumns()) {
    FillDerivedColumns(context, rows);
  }
  for (duckdb::idx_t r = 0; r < rows; ++r) {
    _survivor_idx[r] = _selected[_survivor_idx[r]];
  }
  _tf_target.SetChildCardinality(rows);

  RunCastPass(output, rows);
  GatherNonLookupColumns(output, rows);
  return rows;
}

}  // namespace sdb::connector
