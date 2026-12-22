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

#include "catalog/entry/search_table.h"

#include <absl/algorithm/container.h>
#include <absl/functional/any_invocable.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/catalog/catalog_entry/database_entry.hpp>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/catalog/dependency_list.hpp>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/enums/compression_type.hpp>
#include <iresearch/common/exception/binder_exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/string_util.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/constraints/foreign_key_constraint.hpp>
#include <iresearch/parser/constraints/not_null_constraint.hpp>
#include <iresearch/parser/constraints/unique_constraint.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/comment_on_column_info.hpp>
#include <iresearch/parser/parsed_data/create_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/parsed_expression_iterator.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/constraints/bound_check_constraint.hpp>
#include <iresearch/planner/constraints/bound_not_null_constraint.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/expression_binder/alter_binder.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/planner/operator/logical_update.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/enum_name.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/cluster.h"
#include "catalog/dependency.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/record.h"
#include "catalog/schema.h"
#include "catalog/sort_keys.h"
#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "connector/constraint_keys.h"
#include "connector/full_scanner.h"
#include "connector/primary_key.h"
#include "connector/row_position_deduplicator.h"
#include "connector/scan/scan_bind.h"
#include "connector/search_sink_rows.h"
#include "connector/search_table_backfill.h"
#include "pg/connection_context.h"
#include "query/config.h"
#include "query/config_variable_names.h"
#include "search/scorer_options.h"
#include "search/store.h"
#include "search/store_version.h"
#include "search/table_keys.h"

namespace sdb::catalog {
namespace {

using WithOptions =
  duckdb::case_insensitive_map_t<std::unique_ptr<duckdb::ParsedExpression>>;
using Constraints = std::vector<std::unique_ptr<duckdb::Constraint>>;

void RefreshTypeNames(duckdb::CatalogTransaction transaction,
                      duckdb::Catalog& catalog,
                      duckdb::LogicalDependencyList& dependencies) {
  duckdb::LogicalDependencyList current;
  for (auto dependency : dependencies.Set()) {
    if (dependency.oid &&
        dependency.entry.type == duckdb::CatalogType::TYPE_ENTRY &&
        (dependency.catalog.empty() ||
         dependency.catalog.GetIdentifierName() ==
           catalog.GetName().GetIdentifierName())) {
      if (auto subject = catalog.Cast<BaseCatalog>().LookupOid(
            transaction, dependency.oid)) {
        dependency.entry.name = subject->name;
        dependency.entry.schema_path = subject->ParentSchemaPath(transaction);
      }
    }
    current.AddDependency(dependency);
  }
  dependencies = std::move(current);
}

duckdb::optional_ptr<const duckdb::ConstantExpression> FindConstant(
  const WithOptions& options, std::string_view key) {
  const auto it = options.find(key);
  if (it == options.end() || !it->second ||
      it->second->GetExpressionType() !=
        duckdb::ExpressionType::VALUE_CONSTANT) {
    return nullptr;
  }
  return &it->second->Cast<duckdb::ConstantExpression>();
}

template<typename T>
T OptionValue(const WithOptions& options, std::string_view name) {
  return FindConstant(options, name)->GetLiteral().ToValue().GetValue<T>();
}

std::unique_ptr<duckdb::ConstantExpression> OptionConstant(
  const duckdb::Value& value) {
  if (value.IsNull()) {
    return duckdb::ConstantExpression::Null();
  }
  if (value.type().IsIntegral()) {
    return duckdb::ConstantExpression::Number(value.ToString());
  }
  return duckdb::ConstantExpression::String(value.ToString());
}

duckdb::Value BuiltinSetting(std::string_view name) {
  const auto* desc = FindVariable(name);
  SDB_ASSERT(desc && desc->default_value);
  return desc->default_value();
}

void BindOptions(duckdb::ClientContext& context, WithOptions& options,
                 bool session_defaults) {
  for (const auto name : kSearchTableSettings) {
    duckdb::Value value;
    if (const auto constant = FindConstant(options, name)) {
      value = connector::ValidateSetting(context, name,
                                         constant->GetLiteral().ToValue());
    } else if (session_defaults) {
      context.TryGetCurrentSetting(duckdb::Identifier{name}, value);
    } else {
      value = BuiltinSetting(name);
    }
    options.insert_or_assign(name, OptionConstant(value));
  }
  auto block_size = duckdb::Value::UINTEGER(DEFAULT_BLOCK_ALLOC_SIZE);
  if (const auto constant = FindConstant(options, kBlockSizeSetting)) {
    block_size = connector::ValidateSetting(context, kBlockSizeSetting,
                                            constant->GetLiteral().ToValue());
  } else if (session_defaults) {
    block_size = duckdb::Value::UINTEGER(static_cast<uint32_t>(
      duckdb::Settings::Get<duckdb::DefaultBlockSizeSetting>(context)));
  }
  options.insert_or_assign(kBlockSizeSetting, OptionConstant(block_size));
  if (const auto constant = FindConstant(options, kOptimizeTopKSetting)) {
    search::ParseScorerExpression(
      nullptr, constant->GetLiteral().ToValue().GetValue<std::string>());
  }
}

SearchTableOptions ResolveOptions(const WithOptions& options) {
  SearchTableOptions result{
    .compaction_interval_ms =
      OptionValue<uint32_t>(options, kCompactionIntervalSetting),
    .row_group_size = OptionValue<uint32_t>(options, kRowGroupSizeSetting),
    .segment_memory_max =
      OptionValue<uint64_t>(options, kSegmentMemoryMaxSetting),
    .compaction_max_segments =
      OptionValue<uint32_t>(options, kCompactionMaxSegmentsSetting),
    .compaction_max_segments_bytes =
      OptionValue<uint64_t>(options, kCompactionMaxSegmentsBytesSetting),
    .compaction_floor_segment_bytes =
      OptionValue<uint64_t>(options, kCompactionFloorSegmentBytesSetting),
  };
  if (const auto constant = FindConstant(options, kOptimizeTopKSetting)) {
    result.optimize_top_k =
      constant->GetLiteral().ToValue().GetValue<std::string>();
  }
  result.block_size = OptionValue<uint32_t>(options, kBlockSizeSetting);
  return result;
}

void RequireAlterableOption(std::string_view name) {
  if (absl::c_contains(kSearchTableMaintenanceSettings, name)) {
    return;
  }
  if (absl::c_contains(kSearchTableOptions, name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("option \"", name, "\" cannot be changed with ALTER TABLE"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("unrecognized parameter \"", name, "\""));
}

void SetOptions(duckdb::ClientContext& context, WithOptions& options,
                const duckdb::SetTableOptionsInfo& info) {
  const auto names = connector::SortedOptionNames(info.table_options);
  absl::c_for_each(names, RequireAlterableOption);
  for (const auto name : names) {
    const auto& expr = info.table_options.find(name)->second;
    if (!expr ||
        expr->GetExpressionType() != duckdb::ExpressionType::VALUE_CONSTANT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("option \"", name, "\" expects a constant value"));
    }
    options[name] = OptionConstant(connector::ValidateSetting(
      context, name,
      expr->Cast<duckdb::ConstantExpression>().GetLiteral().ToValue()));
  }
}

void ResetOptions(duckdb::ClientContext& context, WithOptions& options,
                  duckdb::ResetTableOptionsInfo& info) {
  const auto names = connector::SortedOptionNames(info.table_options);
  absl::c_for_each(names, RequireAlterableOption);
  for (const auto name : names) {
    duckdb::Value value;
    if (const auto it = info.values.find(name); it != info.values.end()) {
      value = it->second;
    } else {
      context.TryGetCurrentSetting(duckdb::Identifier{name}, value);
      info.values.emplace(name, value);
    }
    options[name] = OptionConstant(value);
  }
  SDB_IF_FAILURE("reset_options_without_values") { info.values.clear(); }
}

std::shared_ptr<const InvertedIndexConfig> PrimaryKeyConfig(
  const duckdb::TableCatalogEntry& table) {
  const auto key_columns = connector::primary_key::KeyColumns(table);
  std::vector<InvertedIndexKey> keys;
  keys.reserve(key_columns.size());
  InvertedIndexFields fields;
  fields.reserve(key_columns.size());
  for (const auto index : key_columns) {
    const auto column = connector::TableColumnId(table.GetColumn(index));
    fields.emplace(column, InvertedIndexField{{.indexed_term_dict = true}});
    keys.push_back({{.field_id = column, .column_id = column}, {}});
  }
  return std::make_shared<InvertedIndexConfig>(std::move(keys),
                                               std::move(fields));
}

irs::containers::FlatHashSet<duckdb::PhysicalType> LeafPhysicalTypes(
  const duckdb::LogicalType& type) {
  irs::containers::FlatHashSet<duckdb::PhysicalType> leaves;
  const auto collect = [&](this const auto& self,
                           const duckdb::LogicalType& t) -> void {
    switch (t.id()) {
      case duckdb::LogicalTypeId::ARRAY:
        return self(duckdb::ArrayType::GetChildType(t));
      case duckdb::LogicalTypeId::LIST:
      case duckdb::LogicalTypeId::MAP:
        return self(duckdb::ListType::GetChildType(t));
      case duckdb::LogicalTypeId::STRUCT:
      case duckdb::LogicalTypeId::TUPLE:
      case duckdb::LogicalTypeId::UNION:
        for (const auto& field : duckdb::StructType::GetChildTypes(t)) {
          self(field.second);
        }
        return;
      default:
        leaves.emplace(t.InternalType());
    }
  };
  collect(type);
  return leaves;
}

void CheckCompressionLevel(std::string_view column_name,
                           duckdb::CompressionType codec, uint32_t level) {
  if (level == 0) {
    return;
  }
  const uint32_t max_level = irs::codecs::MaxLevel(codec);
  const auto name =
    absl::AsciiStrToLower(duckdb::CompressionTypeToString(codec));
  if (max_level == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Column \"", column_name, "\": compression '", name,
                            "' takes no compression_level"));
  }
  if (level > max_level) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Column \"", column_name, "\": compression_level ", level,
              " is out of range for '", name, "' (1 to ", max_level, ")"));
  }
}

[[noreturn]] void ThrowCodecMismatch(std::string_view column_name,
                                     std::string_view codec,
                                     const duckdb::LogicalType& column_type,
                                     duckdb::PhysicalType physical) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                  ERR_MSG("Can't compress column \"", column_name,
                          "\" with type '", column_type.ToString(),
                          "' (physical: ", magic_enum::enum_name(physical),
                          ") using compression type '", codec, "'"));
}

}  // namespace

void RequireSearchTableIndexOption(std::string_view name) {
  if (absl::c_contains(kSearchTableMaintenanceSettings, name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(name, " is a table option"),
      ERR_HINT("Change it with ALTER TABLE ... SET (", name, " = ...)."));
  }
  if (absl::c_contains(kSearchTableOptions, name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(name, " is a table option"),
      ERR_HINT("Set it in CREATE TABLE ... WITH (", name, " = ...)."));
  }
  if (name == kSegmentDocsMaxSetting) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(name, " does not apply to an index on a table"));
  }
}

duckdb::CompressionType CheckColumnCodec(
  std::string_view column_name, duckdb::CompressionType codec,
  std::string_view codec_name, uint32_t level,
  const duckdb::LogicalType& column_type) {
  if (!irs::codecs::IsCodec(codec)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Column \"", column_name,
                            "\": unknown compression '", codec_name, "'"));
  }
  CheckCompressionLevel(column_name, codec, level);
  if (codec == duckdb::CompressionType::COMPRESSION_AUTO) {
    return codec;
  }
  const auto leaves = LeafPhysicalTypes(column_type);
  if (leaves.empty() ||
      !absl::c_all_of(leaves, [&](duckdb::PhysicalType physical) {
        return irs::codecs::Writes(codec, physical);
      })) {
    ThrowCodecMismatch(column_name, duckdb::CompressionTypeToString(codec),
                       column_type, column_type.InternalType());
  }
  return codec;
}

SearchTableEntry::SearchTableEntry(
  duckdb::Catalog& catalog, duckdb::SchemaCatalogEntry& schema,
  duckdb::BoundCreateTableInfo& info, duckdb::CatalogTransaction transaction,
  std::shared_ptr<search::Store> inherited_storage,
  std::shared_ptr<EntrySet> triggers)
  : duckdb::TableCatalogEntry{catalog, schema, info.Base()},
    _columns{std::move(info.Base().columns)},
    _storage{std::move(inherited_storage)},
    _triggers{triggers ? std::move(triggers)
                       : std::make_shared<EntrySet>(
                           catalog.IsCaseSensitive(),
                           catalog.Cast<BaseCatalog>().Oids(), oid, true)},
    _tablespace{info.Base().tablespace_oid} {
  auto& oids = catalog.GetDatabase().GetDatabaseManager();
  for (duckdb::idx_t i = 0; i < _columns.LogicalColumnCount(); ++i) {
    auto& column = _columns.GetColumnMutable(duckdb::LogicalIndex{i});
    if (column.CatalogOid()) {
      oids.ClaimOid(column.CatalogOid());
    } else {
      column.SetCatalogOid(oids.NextOid());
    }
  }
  const auto assign = [&](duckdb::idx_t& oid) {
    if (oid) {
      oids.ClaimOid(oid);
    } else {
      oid = oids.NextOid();
    }
  };
  for (auto& constraint : constraints) {
    assign(constraint->oid);
    if (constraint->type == duckdb::ConstraintType::UNIQUE) {
      assign(constraint->Cast<duckdb::UniqueConstraint>().index_oid);
    }
  }
  auto& base = info.Base();
  if (base.oid == 0) {
    ReadEntry<duckdb::DatabaseEntry>(
      catalog.GetName().GetIdentifierName(),
      [&](const duckdb::DatabaseEntry& database) {
        const auto& defaults = database.Options();
        for (const auto name : {kRowGroupSizeSetting, kBlockSizeSetting}) {
          const auto it = defaults.find(name);
          if (it != defaults.end() && !FindConstant(base.options, name)) {
            base.options.insert_or_assign(name, OptionConstant(it->second));
          }
        }
      });
  }
  BindOptions(*transaction.context, base.options, base.oid == 0);
  _options = ResolveOptions(base.options);
  const bool fresh = !_storage;
  _sort_keys =
    fresh && base.oid == 0
      ? ResolveSortKeys(*transaction.context, _columns, base.sort_keys)
      : StoredSortKeys(_columns, base.sort_keys);
  if (fresh) {
    auto& serene = catalog.Cast<SereneDBCatalog>();
    _storage = std::make_shared<search::Store>(
      serene.Directory(), serene.StoragePath(transaction, *this, _tablespace),
      catalog.InMemory(), catalog.GetAttached().IsReadOnly(), catalog.GetOid(),
      oid, _options, GetColumns(), SortSpecOf(_sort_keys, GetColumns()));
    _storage->MergeIndexConfig(oid, PrimaryKeyConfig(*this));
  }
  auto [specs, referencing] = search::ResolveTableKeys(*this, transaction);
  _keys = std::move(specs);
  _referencing = std::move(referencing);
  if (fresh) {
    ApplyKeys();
    if (base.oid == 0) {
      _storage->Open();
    }
  }
}

void SearchTableEntry::ApplyKeys() const {
  std::vector<ConstraintKey> keys;
  keys.reserve(_keys.size());
  for (const auto& spec : _keys) {
    keys.push_back(spec.key);
  }
  _storage->SetConstraintKeys(std::move(keys));
}

namespace {

void AppendIResearchBlockRows(
  irs::ReadContext* read, const irs::ColumnReader& node,
  duckdb::idx_t column_id, std::vector<duckdb::idx_t>& path, size_t segment,
  uint64_t row_base, const duckdb::virtual_column_map_t& virtual_columns,
  std::vector<duckdb::ColumnSegmentInfo>& out) {
  const auto blocks = node.DataBlocks();
  const auto type_name = node.Type().ToString();
  std::string path_str = "[";
  for (size_t i = 0; i < path.size(); ++i) {
    if (i > 0) {
      path_str += ", ";
    }
    const auto vc = path[i] >= duckdb::VIRTUAL_COLUMN_START
                      ? virtual_columns.find(path[i])
                      : virtual_columns.end();
    if (vc != virtual_columns.end()) {
      absl::StrAppend(&path_str, vc->second.name.GetIdentifierName());
    } else {
      absl::StrAppend(&path_str, path[i]);
    }
  }
  path_str += "]";
  for (size_t block = 0; block < blocks.size(); ++block) {
    const auto& meta = blocks[block];
    auto& info = out.emplace_back();
    info.row_group_index = segment;
    info.column_id = column_id;
    info.column_path = path_str;
    info.segment_idx = segment;
    info.segment_type = type_name;
    info.segment_start = row_base + node.DataBlockFirstRow(block);
    info.segment_count = meta.tuple_count;
    SDB_ASSERT(meta.codec);
    info.compression_type = duckdb::CompressionTypeToString(meta.codec->type);
    info.segment_stats = meta.statistics.ToStruct();
    info.has_updates = false;
    info.persistent = true;
    info.block_id = INVALID_BLOCK;
    info.block_offset = meta.file_offset;
    info.segment_info = absl::StrCat("byte_size: ", meta.byte_size);
    if (meta.shared_size != 0) {
      absl::StrAppend(&info.segment_info,
                      ", shared_offset: ", meta.shared_offset,
                      ", shared_size: ", meta.shared_size);
    }
    if (read && meta.byte_size != 0 &&
        meta.codec->decompression.get_segment_info) {
      const auto opened = node.OpenSegment(block, *read);
      for (const auto& [mode, count] :
           meta.codec->decompression.get_segment_info(*opened)) {
        absl::StrAppend(&info.segment_info, ", ", mode, ": ", count);
      }
    }
  }
}

void WalkIResearchColumn(irs::ReadContext* read, const irs::ColumnReader& node,
                         duckdb::idx_t column_id,
                         std::vector<duckdb::idx_t>& path, size_t segment,
                         uint64_t row_base,
                         const duckdb::virtual_column_map_t& virtual_columns,
                         std::vector<duckdb::ColumnSegmentInfo>& out) {
  AppendIResearchBlockRows(read, node, column_id, path, segment, row_base,
                           virtual_columns, out);
  node.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    path.emplace_back(sub.index);
    WalkIResearchColumn(read, sub.column, column_id, path, segment,
                        row_base + sub.first_row, virtual_columns, out);
    path.pop_back();
  });
}

}  // namespace

std::vector<duckdb::ColumnSegmentInfo> SearchTableEntry::ColumnSegmentRows(
  const duckdb::QueryContext&, const search::StoreVersion& reader,
  const duckdb::TableCatalogEntry& table, duckdb::column_t key_column,
  bool segment_info) {
  std::vector<duckdb::ColumnSegmentInfo> result;
  const auto locate = [&](irs::field_id id) -> std::optional<duckdb::idx_t> {
    if (id == connector::kGeneratedPKId) {
      return key_column;
    }
    for (const auto& column : table.GetColumns().Physical()) {
      if (connector::TableColumnId(column) == id) {
        return column.Physical().index;
      }
    }
    return std::nullopt;
  };
  const auto virtual_columns = table.GetVirtualColumns();
  uint64_t start = 0;
  const auto segments = reader.Segments();
  for (size_t segment = 0; segment != segments.size(); ++segment) {
    const auto& sub = segments[segment];
    std::optional<irs::ReadContext> read;
    if (segment_info) {
      read.emplace(sub.Base().Reader());
    }
    for (const auto* column : sub.Columns()) {
      const auto column_id = locate(column->Id());
      if (!column_id) {
        continue;
      }
      std::vector<duckdb::idx_t> path{*column_id};
      WalkIResearchColumn(read ? &*read : nullptr, *column, *column_id, path,
                          segment, start, virtual_columns, result);
    }
    start += sub.Docs();
  }
  return result;
}

bool SearchTableEntry::ScanColumnSegmentInfo(
  const duckdb::QueryContext& context,
  duckdb::ColumnSegmentInfoScanState& state,
  std::vector<duckdb::ColumnSegmentInfo>& result) {
  if (state.position++ != 0) {
    return false;
  }
  const auto latest = _storage->State();
  result =
    ColumnSegmentRows(context, *latest, *this, duckdb::COLUMN_IDENTIFIER_ROW_ID,
                      state.options.include_segment_info);
  return true;
}

duckdb::virtual_column_map_t SearchTableEntry::GetVirtualColumns() const {
  duckdb::virtual_column_map_t result;
  result.reserve(7);
  result.insert({connector::kColumnIdentifierTableOid,
                 duckdb::TableColumn{duckdb::Identifier{"tableoid"},
                                     duckdb::LogicalType::BIGINT}});
  result.insert({connector::kColumnIdentifierDocAddress,
                 duckdb::TableColumn{duckdb::Identifier{"rowid"},
                                     duckdb::LogicalType::ROW_TYPE}});
  AddPostgresSystemColumns(result);
  return result;
}

std::vector<duckdb::column_t> SearchTableEntry::GetRowIdColumns() const {
  return {connector::kColumnIdentifierDocAddress};
}

std::unique_ptr<duckdb::RowIdSet> SearchTableEntry::GetMatchedRowSet(
  duckdb::ClientContext& context, std::vector<duckdb::LogicalType>) const {
  auto& writes = SessionOf(context, catalog).SearchTxn();
  writes.RegisterWriter(_storage, *this);
  return std::make_unique<connector::RowPositionSet>(
    writes.PinnedVersion(context, *_storage).Segments());
}

void SearchTableEntry::BeforeDrop(duckdb::CatalogTransaction transaction) {
  if (transaction.HasContext()) {
    _storage->ClaimExclusive(transaction.GetContext(), name.GetIdentifierName(),
                             search::Store::Exclusive::Drop);
  }
}

void SearchTableEntry::OnDrop() { _storage->MarkDropped(); }

duckdb::optional_idx SearchTableEntry::GetDataVersion(
  duckdb::ClientContext& context) const {
  return SessionOf(context, catalog).SearchTxn().PlanVersion(*_storage);
}

duckdb::optional_idx SearchTableEntry::GetLayoutVersion(
  duckdb::ClientContext& context) const {
  return SessionOf(context, catalog).SearchTxn().LayoutVersion(*_storage);
}

void SearchTableEntry::Rollback(duckdb::CatalogEntry& prev_entry) {
  if (CreatedObject(prev_entry)) {
    OnDrop();
  }
}

bool SearchTableEntry::PatchesColumns(
  std::span<const duckdb::PhysicalIndex> columns) const {
  const auto& list = GetColumns();
  if (list.LogicalColumnCount() != list.PhysicalColumnCount() ||
      absl::c_any_of(GetConstraints(), [](const auto& constraint) {
        return constraint->type == duckdb::ConstraintType::CHECK;
      })) {
    return false;
  }
  const auto config = _storage->Config();
  SDB_ASSERT(config);
  return absl::c_all_of(columns, [&](duckdb::PhysicalIndex index) {
    const auto& column = list.GetColumn(index);
    const auto field = connector::TableColumnId(column);
    return irs::ColumnPatch::Patchable(column.Type()) &&
           !absl::c_contains(domain_columns, index) &&
           !config->ReadsColumn(field) &&
           absl::c_none_of(_keys,
                           [&](const search::KeySpec& spec) {
                             return absl::c_contains(spec.key.columns, field);
                           }) &&
           !SortsBy(column.Logical());
  });
}

void SearchTableEntry::BindUpdateConstraints(duckdb::Binder&,
                                             duckdb::LogicalGet& get,
                                             duckdb::LogicalProjection& proj,
                                             duckdb::LogicalUpdate& update,
                                             duckdb::ClientContext& context) {
  update.update_column_count = update.columns.size();
  update.update_is_del_and_insert =
    update.capture_old_rows ||
    duckdb::Settings::Get<duckdb::ForceUpdateToDelAndInsertSetting>(context) ||
    !PatchesColumns(update.columns);
  if (update.update_is_del_and_insert || update.return_chunk) {
    duckdb::LogicalUpdate::BindAllColumns(*this, get, proj, update);
  }
}

std::unique_ptr<duckdb::CreateInfo> SearchTableEntry::GetInfo() const {
  auto info = duckdb::TableCatalogEntry::GetInfo();
  if (absl::c_any_of(info->dependencies.Set(),
                     [](const duckdb::LogicalDependency& dependency) {
                       return dependency.oid &&
                              dependency.entry.type ==
                                duckdb::CatalogType::TYPE_ENTRY;
                     })) {
    const CommittedView view;
    RefreshTypeNames(view.Transaction(catalog.GetDatabase()), catalog,
                     info->dependencies);
  }
  auto& create = info->Cast<duckdb::CreateTableInfo>();
  for (auto& [name, value] : ExplicitOptions()) {
    create.options.insert_or_assign(name, OptionConstant(value));
  }
  create.sort_keys = SortOrdersOf(_sort_keys, GetColumns());
  info->tablespace_oid = _tablespace;
  return info;
}

std::vector<TableOption> SearchTableEntry::ExplicitOptions() const {
  std::vector<TableOption> explicit_options;
  for (const auto name : kSearchTableOptions) {
    auto value = Option(name);
    if (value.IsNull() ||
        (absl::c_contains(kSearchTableSettings, name) &&
         value == BuiltinSetting(name)) ||
        (name == kBlockSizeSetting &&
         _options.block_size == DEFAULT_BLOCK_ALLOC_SIZE)) {
      continue;
    }
    explicit_options.push_back({.name = name, .value = std::move(value)});
  }
  return explicit_options;
}

duckdb::Value SearchTableEntry::Option(std::string_view name) const {
  if (name == kCompactionIntervalSetting) {
    return duckdb::Value::UINTEGER(_options.compaction_interval_ms);
  }
  if (name == kRowGroupSizeSetting) {
    return duckdb::Value::UINTEGER(_options.row_group_size);
  }
  if (name == kBlockSizeSetting) {
    return duckdb::Value::UINTEGER(_options.block_size);
  }
  if (name == kSegmentMemoryMaxSetting) {
    return duckdb::Value::UBIGINT(_options.segment_memory_max);
  }
  if (name == kCompactionMaxSegmentsSetting) {
    return duckdb::Value::UINTEGER(_options.compaction_max_segments);
  }
  if (name == kCompactionMaxSegmentsBytesSetting) {
    return duckdb::Value::UBIGINT(_options.compaction_max_segments_bytes);
  }
  if (name == kCompactionFloorSegmentBytesSetting) {
    return duckdb::Value::UBIGINT(_options.compaction_floor_segment_bytes);
  }
  if (name == kOptimizeTopKSetting && !_options.optimize_top_k.empty()) {
    return duckdb::Value{_options.optimize_top_k};
  }
  return duckdb::Value{};
}

duckdb::TableFunction SearchTableEntry::GetScanFunction(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::FunctionData>& bind_data) {
  return connector::BindSearchTableScan(context, *this, bind_data);
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::Copy(
  duckdb::ClientContext& context) const {
  auto bound =
    duckdb::Binder::BindCreateTableCheckpoint(GetInfo(), ParentSchema(context));
  return Successor(context, *bound);
}

duckdb::TableStorageInfo SearchTableEntry::GetStorageInfo(
  duckdb::ClientContext& context) {
  duckdb::TableStorageInfo result;
  for (const auto& constraint : GetConstraints()) {
    if (constraint->type != duckdb::ConstraintType::UNIQUE) {
      continue;
    }
    const auto& unique = constraint->Cast<duckdb::UniqueConstraint>();
    duckdb::IndexInfo info{.is_unique = true,
                           .is_primary = unique.IsPrimaryKey(),
                           .is_foreign = false};
    for (const auto logical : unique.GetLogicalIndexes(GetColumns())) {
      info.column_set.insert(GetColumns().LogicalToPhysical(logical).index);
    }
    result.index_info.push_back(std::move(info));
  }
  const auto transaction = catalog.GetCatalogTransaction(context);
  auto& oids = catalog.Cast<BaseCatalog>().Oids();
  for (const auto& key : _storage->Config()->constraint_keys) {
    if (absl::c_any_of(_keys,
                       [&](const search::KeySpec& spec) {
                         return spec.key.field == key.field;
                       }) ||
        absl::c_linear_search(key.columns, irs::field_limits::invalid()) ||
        !oids.Find(transaction, key.field)) {
      continue;
    }
    duckdb::IndexInfo info{
      .is_unique = true, .is_primary = false, .is_foreign = false};
    for (const auto& column : _columns.Physical()) {
      if (absl::c_linear_search(key.columns,
                                connector::TableColumnId(column))) {
        info.column_set.insert(column.Physical().index);
      }
    }
    result.index_info.push_back(std::move(info));
  }
  return result;
}

void SearchTableEntry::RequireCurrentSchema() const {
  if (_schema_epoch != _storage->SchemaEpoch()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                    ERR_MSG("table \"", name.GetIdentifierName(),
                            "\" was altered by a concurrent transaction"),
                    ERR_HINT("Retry the transaction."));
  }
}

namespace {

class SearchAppend;

class SearchAppendSink final : public duckdb::TableAppendSink {
 public:
  explicit SearchAppendSink(SearchAppend& append) : _append{append} {}

  void Append(duckdb::DataChunk& chunk) final;
  void Seal() final { _rows.Seal(); }

  connector::SearchSinkRows& Rows() noexcept { return _rows; }

 private:
  SearchAppend& _append;
  connector::SearchSinkRows _rows;
};

class SearchAppend final : public duckdb::TableAppend {
 public:
  SearchAppend(duckdb::ClientContext& context, SearchTableEntry& table,
               std::shared_ptr<search::Store> store, search::Writes& writes)
    : _context{context}, _table{table}, _writes{writes} {
    _target.store = std::move(store);
    _target.catalog = &table.catalog;
    _target.table_id = table.oid;
    _target.buffer_bytes = _target.store->InlineRowsMax();
    _target.column_ids.reserve(table.GetColumns().PhysicalColumnCount());
    _target.types.reserve(table.GetColumns().PhysicalColumnCount());
    for (const auto& column : table.GetColumns().Physical()) {
      _target.column_ids.emplace_back(connector::TableColumnId(column));
      _target.types.push_back(column.Type());
    }
    _constraints =
      duckdb::Binder::CreateBinder(context)->BindConstraints(table);
  }

  std::unique_ptr<duckdb::TableAppendSink> NewSink() final {
    return std::make_unique<SearchAppendSink>(*this);
  }

  void Append(connector::SearchSinkRows& rows, duckdb::DataChunk& chunk) {
    duckdb::TableCatalogEntry::VerifyRowConstraints(_context, _table,
                                                    _constraints, chunk);
    rows.Append(_context, _target, chunk);
  }

  void Combine(duckdb::TableAppendSink& sink) final {
    irs::utils::downCast<SearchAppendSink>(sink).Rows().Combine(
      _context, _target, _writes);
  }

  void Finish() final {
    connector::FinishSearchSink(_context, _target, _writes);
  }

 private:
  duckdb::ClientContext& _context;
  SearchTableEntry& _table;
  search::Writes& _writes;
  connector::SearchSinkTable _target;
  std::vector<std::unique_ptr<duckdb::BoundConstraint>> _constraints;
};

void SearchAppendSink::Append(duckdb::DataChunk& chunk) {
  _append.Append(_rows, chunk);
}

}  // namespace

std::unique_ptr<duckdb::TableAppend> SearchTableEntry::BeginAppend(
  duckdb::ClientContext& context) {
  auto& transaction = SessionOf(context, catalog);
  transaction.SearchTxn().RegisterWriter(_storage, *this);
  RequireCurrentSchema();
  return std::make_unique<SearchAppend>(context, *this, _storage,
                                        transaction.SearchTxn());
}

namespace {

[[noreturn]] void ThrowUnsupportedAlter(const duckdb::AlterTableInfo& alter) {
  std::string_view change = "this ALTER TABLE";
  switch (alter.alter_table_type) {
    case duckdb::AlterTableType::ADD_CONSTRAINT:
      change = "ALTER TABLE ADD CONSTRAINT";
      break;
    case duckdb::AlterTableType::FOREIGN_KEY_CONSTRAINT:
      change = "a foreign key";
      break;
    case duckdb::AlterTableType::SET_PARTITIONED_BY:
      change = "SET PARTITIONED BY";
      break;
    case duckdb::AlterTableType::SET_SORTED_BY:
      change = "SET SORTED BY";
      break;
    default:
      break;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(change, " is not supported"));
}

[[noreturn]] void ThrowUndefinedConstraint(std::string_view constraint,
                                           std::string_view table) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("constraint \"", constraint, "\" of relation \"",
                          table, "\" does not exist"));
}

void RequireTopLevelColumn(const std::vector<duckdb::Identifier>& path,
                           std::string_view nested_change) {
  if (path.size() > 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(nested_change, " is not yet supported"));
  }
}

bool IsReplay(const duckdb::AlterInfo& info) {
  return info.bind_mode == duckdb::AlterBindMode::SKIP_BINDING;
}

bool IsNullConstant(duckdb::ClientContext& context,
                    const duckdb::Expression& expr) {
  duckdb::Value value;
  return expr.IsFoldable() &&
         duckdb::ExpressionExecutor::TryEvaluateFoldable(context, expr,
                                                         value) &&
         value.IsNull();
}

bool IsNotNullOn(const duckdb::Constraint& constraint,
                 duckdb::LogicalIndex column) {
  return constraint.type == duckdb::ConstraintType::NOT_NULL &&
         constraint.Cast<duckdb::NotNullConstraint>().index == column;
}

bool HasNotNull(const Constraints& constraints, duckdb::LogicalIndex column) {
  return absl::c_any_of(constraints, [&](const auto& constraint) {
    return IsNotNullOn(*constraint, column);
  });
}

auto FindConstraint(Constraints& constraints, std::string_view name) {
  return absl::c_find_if(constraints, [&](const auto& constraint) {
    return constraint->constraint_name == name;
  });
}

bool ConstraintUsesColumn(duckdb::ClientContext& context,
                          const duckdb::TableCatalogEntry& table,
                          const duckdb::Constraint& constraint,
                          duckdb::LogicalIndex column) {
  const auto& columns = table.GetColumns();
  switch (constraint.type) {
    case duckdb::ConstraintType::NOT_NULL:
      return IsNotNullOn(constraint, column);
    case duckdb::ConstraintType::CHECK:
      return !columns.GetColumn(column).Generated() &&
             duckdb::Binder::CreateTableBinder(context,
                                               table.ParentSchema(context))
               ->BindConstraint(constraint, table.name, columns)
               ->Cast<duckdb::BoundCheckConstraint>()
               .bound_columns.contains(columns.LogicalToPhysical(column));
    case duckdb::ConstraintType::UNIQUE:
      return absl::c_contains(
        constraint.Cast<duckdb::UniqueConstraint>().GetLogicalIndexes(columns),
        column);
    case duckdb::ConstraintType::FOREIGN_KEY: {
      const auto& fk = constraint.Cast<duckdb::ForeignKeyConstraint>();
      return fk.info.IsAppendConstraint() &&
             absl::c_any_of(fk.fk_columns, [&](const auto& name) {
               return columns.ColumnExists(name) &&
                      columns.GetColumn(name).Logical() == column;
             });
    }
    default:
      return false;
  }
}

bool DependsOn(const duckdb::ColumnList& columns,
               const duckdb::ColumnDefinition& generated,
               const duckdb::ColumnDefinition& column) {
  if (!generated.Generated() || generated.Logical() == column.Logical()) {
    return false;
  }
  const duckdb::IdentifierEquality same_name{columns.IsCaseSensitive()};
  std::vector<std::string> dependencies;
  generated.GetListOfDependencies(dependencies);
  return absl::c_any_of(dependencies, [&](const std::string& dependency) {
    return same_name(duckdb::Identifier{dependency}, column.Name());
  });
}

duckdb::optional_ptr<const duckdb::ColumnDefinition> GeneratedDependent(
  const duckdb::ColumnList& columns, const duckdb::ColumnDefinition& column) {
  for (const auto& generated : columns.Logical()) {
    if (DependsOn(columns, generated, column)) {
      return &generated;
    }
  }
  return nullptr;
}

std::vector<duckdb::LogicalIndex> WithGeneratedDependents(
  const duckdb::ColumnList& columns, duckdb::LogicalIndex column) {
  std::vector<duckdb::LogicalIndex> result{column};
  for (size_t i = 0; i != result.size(); ++i) {
    const auto& source = columns.GetColumn(result[i]);
    for (const auto& generated : columns.Logical()) {
      if (!absl::c_linear_search(result, generated.Logical()) &&
          DependsOn(columns, generated, source)) {
        result.push_back(generated.Logical());
      }
    }
  }
  return result;
}

bool ReferencesColumn(const duckdb::TableCatalogEntry& table,
                      const duckdb::ParsedExpression& expression,
                      const duckdb::Identifier& column,
                      const duckdb::IdentifierEquality& same_name) {
  bool references = false;
  duckdb::ParsedExpressionIterator::VisitExpression<
    duckdb::ColumnRefExpression>(
    expression, [&](const duckdb::ColumnRefExpression& reference) {
      references =
        references ||
        same_name(
          reference.ColumnNames()[catalog::ColumnPart(table, reference)],
          column);
    });
  return references;
}

void ForEachIndexOn(
  duckdb::ClientContext& context, const duckdb::TableCatalogEntry& table,
  const duckdb::ColumnDefinition& column,
  absl::FunctionRef<void(const duckdb::IndexCatalogEntry&)> visit) {
  const duckdb::IdentifierEquality same_name{
    table.GetColumns().IsCaseSensitive()};
  const auto uses_column = [&](const auto& expression) {
    return ReferencesColumn(table, *expression, column.Name(), same_name);
  };
  table.ParentSchema(context).Scan(
    context, duckdb::CatalogType::INDEX_ENTRY,
    [&](duckdb::CatalogEntry& entry) {
      const auto& index = entry.Cast<duckdb::IndexCatalogEntry>();
      if (index.table_oid == table.oid &&
          (absl::c_any_of(index.parsed_expressions, uses_column) ||
           (index.where_clause && uses_column(index.where_clause)))) {
        visit(index);
      }
    });
}

duckdb::optional_ptr<const duckdb::IndexCatalogEntry> IndexOn(
  duckdb::ClientContext& context, const duckdb::TableCatalogEntry& table,
  const duckdb::ColumnDefinition& column) {
  duckdb::optional_ptr<const duckdb::IndexCatalogEntry> found;
  ForEachIndexOn(context, table, column,
                 [&](const duckdb::IndexCatalogEntry& index) {
                   if (!found) {
                     found = &index;
                   }
                 });
  return found;
}

void RequireRetypable(duckdb::ClientContext& context,
                      const duckdb::TableCatalogEntry& table,
                      duckdb::LogicalIndex index) {
  const auto& column = table.GetColumns().GetColumn(index);
  if (column.Generated()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Changing types of generated columns is not supported yet"));
  }
  if (const auto dependent = GeneratedDependent(table.GetColumns(), column)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("This column is referenced by the generated column ",
              dependent->Name().GetIdentifierName(),
              ", so its type can not be changed"));
  }
  for (const auto& constraint : table.GetConstraints()) {
    if (!ConstraintUsesColumn(context, table, *constraint, index)) {
      continue;
    }
    if (constraint->type == duckdb::ConstraintType::CHECK) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Cannot change the type of a column that has a "
                              "CHECK constraint specified"));
    }
    if (constraint->type == duckdb::ConstraintType::UNIQUE) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Cannot change the type of a column that has a UNIQUE or "
                "PRIMARY KEY constraint specified"));
    }
    if (constraint->type == duckdb::ConstraintType::FOREIGN_KEY) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Cannot change the type of a column that has a FOREIGN KEY "
                "constraint specified"));
    }
  }
  if (const auto dependent = IndexOn(context, table, column)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cannot change the type of column \"",
              column.Name().GetIdentifierName(), "\": index \"",
              dependent->name.GetIdentifierName(), "\" depends on it"));
  }
}

duckdb::ColumnList ColumnsWithout(
  const duckdb::ColumnList& columns,
  std::span<const duckdb::LogicalIndex> dropped) {
  duckdb::ColumnList result{false, columns.IsCaseSensitive()};
  for (const auto& column : columns.Logical()) {
    if (!absl::c_linear_search(dropped, column.Logical())) {
      result.AddColumn(column.Copy());
    }
  }
  return result;
}

duckdb::LogicalIndex ShiftedAfterDrop(
  duckdb::LogicalIndex index, std::span<const duckdb::LogicalIndex> dropped) {
  return duckdb::LogicalIndex{
    index.index -
    static_cast<duckdb::idx_t>(absl::c_count_if(
      dropped, [&](duckdb::LogicalIndex gone) { return gone < index; }))};
}

void ShiftIndexColumns(duckdb::ClientContext& context,
                       duckdb::TableCatalogEntry& table,
                       std::span<const duckdb::LogicalIndex> dropped) {
  std::vector<std::unique_ptr<duckdb::CreateInfo>> shifted;
  table.catalog.ScanIndexes(
    context, table, [&](duckdb::IndexCatalogEntry& index) {
      auto columns = index.column_ids;
      for (auto& column : columns) {
        column = ShiftedAfterDrop(duckdb::LogicalIndex{column}, dropped).index;
      }
      if (columns != index.column_ids) {
        auto& info = shifted.emplace_back(index.GetInfo());
        info->Cast<duckdb::CreateIndexInfo>().column_ids = std::move(columns);
      }
    });
  auto& schema = table.ParentSchema(context);
  for (auto& info : shifted) {
    duckdb::ReplaceDefinitionInfo replace{std::move(info)};
    replace.allow_internal = true;
    schema.Alter(table.catalog.GetCatalogTransaction(context), replace);
  }
}

std::unique_ptr<duckdb::Constraint> ShiftedAfterDrop(
  const duckdb::Constraint& constraint,
  std::span<const duckdb::LogicalIndex> dropped) {
  auto copy = constraint.Copy();
  if (copy->type == duckdb::ConstraintType::NOT_NULL) {
    auto& not_null = copy->Cast<duckdb::NotNullConstraint>();
    not_null.index = ShiftedAfterDrop(not_null.index, dropped);
  } else if (copy->type == duckdb::ConstraintType::UNIQUE) {
    auto& unique = copy->Cast<duckdb::UniqueConstraint>();
    if (unique.HasIndex()) {
      unique.SetIndex(ShiftedAfterDrop(unique.GetIndex(), dropped));
    }
  }
  return copy;
}

Constraints ConstraintsAfterDrop(
  duckdb::ClientContext& context, const duckdb::TableCatalogEntry& table,
  std::span<const duckdb::LogicalIndex> dropped) {
  Constraints result;
  for (const auto& constraint : table.GetConstraints()) {
    const auto used = absl::c_find_if(dropped, [&](duckdb::LogicalIndex gone) {
      return ConstraintUsesColumn(context, table, *constraint, gone);
    });
    if (used == dropped.end()) {
      result.push_back(ShiftedAfterDrop(*constraint, dropped));
    } else if (constraint->type == duckdb::ConstraintType::UNIQUE) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
        ERR_MSG("Cannot drop column ",
                table.GetColumns().GetColumn(*used).Name().GetIdentifierName(),
                " because there is a ",
                constraint->Cast<duckdb::UniqueConstraint>().IsPrimaryKey()
                  ? "PRIMARY KEY"
                  : "UNIQUE",
                " constraint that depends on it"));
    }
  }
  return result;
}

std::vector<irs::ColumnstoreProjection> ConstrainedColumns(
  const duckdb::ColumnList& columns,
  const duckdb::BoundConstraint& constraint) {
  std::vector<irs::ColumnstoreProjection> projections;
  const auto read = [&](duckdb::PhysicalIndex index) {
    projections.push_back(irs::ColumnstoreProjection{
      .output_slot = index.index,
      .column_id = connector::TableColumnId(columns.GetColumn(index))});
  };
  if (constraint.type == duckdb::ConstraintType::NOT_NULL) {
    read(constraint.Cast<duckdb::BoundNotNullConstraint>().index);
  } else {
    absl::c_for_each(
      constraint.Cast<duckdb::BoundCheckConstraint>().bound_columns, read);
  }
  return projections;
}

void VerifyExistingChunk(duckdb::ClientContext& context,
                         const duckdb::TableCatalogEntry& table,
                         const duckdb::BoundConstraint& constraint,
                         duckdb::DataChunk& rows) {
  if (constraint.type == duckdb::ConstraintType::NOT_NULL) {
    const auto& not_null = constraint.Cast<duckdb::BoundNotNullConstraint>();
    if (duckdb::VectorOperations::HasNull(rows.data[not_null.index.index])) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
        ERR_MSG("column \"",
                table.GetColumns()
                  .GetColumn(not_null.index)
                  .Name()
                  .GetIdentifierName(),
                "\" of relation \"", table.name.GetIdentifierName(),
                "\" contains null values"));
    }
    return;
  }
  const auto& check = constraint.Cast<duckdb::BoundCheckConstraint>();
  duckdb::ExpressionExecutor executor{context, *check.expression};
  duckdb::Vector result{duckdb::LogicalType::INTEGER};
  executor.ExecuteExpression(rows, result);
  for (const auto entry : result.Values<int32_t>()) {
    if (entry.IsValid() && entry.GetValue() == 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CHECK_VIOLATION),
        ERR_MSG("check constraint \"", check.source.constraint_name,
                "\" of relation \"", table.name.GetIdentifierName(),
                "\" is violated by some row"));
    }
  }
}

}  // namespace

std::unique_ptr<duckdb::CreateTableInfo> SearchTableEntry::Definition() const {
  return irs::utils::downCast<duckdb::CreateTableInfo>(GetInfo());
}

std::unique_ptr<SearchTableEntry> SearchTableEntry::Successor(
  duckdb::ClientContext& context, duckdb::BoundCreateTableInfo& bound) const {
  auto successor = std::make_unique<SearchTableEntry>(
    catalog, ParentSchema(context), bound,
    catalog.GetCatalogTransaction(context), _storage, _triggers);
  successor->_schema_epoch = _schema_epoch;
  return successor;
}

std::unique_ptr<SearchTableEntry> SearchTableEntry::Altered(
  duckdb::ClientContext& context, const duckdb::AlterInfo& info,
  std::unique_ptr<duckdb::CreateTableInfo> definition,
  std::vector<std::unique_ptr<duckdb::Expression>>* bound_defaults) const {
  const auto transaction = catalog.GetCatalogTransaction(context);
  RefreshTypeNames(transaction, catalog, definition->dependencies);
  auto binder = duckdb::Binder::CreateBinder(context);
  std::vector<std::unique_ptr<duckdb::Expression>> unused_defaults;
  auto bound = binder->BindCreateTableInfo(
    std::move(definition), ParentSchema(context),
    bound_defaults ? *bound_defaults : unused_defaults, info.bind_mode);
  for (const auto& dependency : dependencies.Set()) {
    if (dependency.entry.type == duckdb::CatalogType::TABLESPACE_ENTRY) {
      bound->Base().dependencies.AddDependency(dependency);
    }
  }
  return Successor(context, *bound);
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::ChangeColumns(
  duckdb::ClientContext& context, const duckdb::AlterInfo& info,
  std::unique_ptr<SearchTableEntry> altered,
  absl::FunctionRef<void(SearchTableEntry&)> change_rows) {
  if (IsReplay(info)) {
    _storage->SetTableColumns(altered->_columns);
    altered->ApplyKeys();
    return altered;
  }
  altered->BeginSchemaChange(context);
  altered->ApplyKeys();
  change_rows(*altered);
  altered->AdoptAsWritten(context);
  return altered;
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AddVerifiedConstraint(
  duckdb::ClientContext& context, duckdb::AlterInfo& info,
  const duckdb::Constraint& constraint) {
  auto definition = Definition();
  definition->constraints.push_back(constraint.Copy());
  auto altered = Altered(context, info, std::move(definition));
  if (!IsReplay(info)) {
    altered->BeginSchemaChange(context);
    altered->VerifyExistingRows(
      context,
      *duckdb::Binder::CreateTableBinder(context, ParentSchema(context))
         ->BindConstraint(*altered->GetConstraints().back(), name,
                          altered->_columns));
    altered->AdoptAsWritten(context);
  }
  return altered;
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterEntry(
  duckdb::ClientContext& context, duckdb::AlterInfo& info) {
  if (info.type == duckdb::AlterType::SET_COLUMN_COMMENT) {
    return AlterColumnComment(context,
                              info.Cast<duckdb::SetColumnCommentInfo>());
  }
  if (info.type == duckdb::AlterType::ALTER_PERMISSIONS) {
    auto definition = Definition();
    definition->permissions = permissions;
    info.Cast<duckdb::AlterPermissionsInfo>().ApplyTo(
      definition->permissions, type, definition->columns);
    return Altered(context, info, std::move(definition));
  }
  if (info.type == duckdb::AlterType::REPLACE_DEFINITION) {
    return Successor(
      context, *duckdb::Binder::BindCreateTableCheckpoint(
                 info.Cast<duckdb::ReplaceDefinitionInfo>().definition->Copy(),
                 ParentSchema(context)));
  }
  if (info.type != duckdb::AlterType::ALTER_TABLE) {
    return duckdb::TableCatalogEntry::AlterEntry(context, info);
  }
  _storage->ClaimLayout(context, name.GetIdentifierName(),
                        search::TableChange::Layout);
  auto& alter = info.Cast<duckdb::AlterTableInfo>();
  switch (alter.alter_table_type) {
    case duckdb::AlterTableType::RENAME_TABLE:
      return duckdb::TableCatalogEntry::AlterEntry(context, info);
    case duckdb::AlterTableType::RENAME_COLUMN:
      return AlterRenameColumn(context, alter.Cast<duckdb::RenameColumnInfo>());
    case duckdb::AlterTableType::SET_TRIGGER_FIRING:
      AlterTriggers(context, alter,
                    alter.Cast<duckdb::SetTriggerFiringInfo>().trigger_name);
      return nullptr;
    case duckdb::AlterTableType::SET_DEFAULT:
      return AlterColumnDefault(context, alter.Cast<duckdb::SetDefaultInfo>());
    case duckdb::AlterTableType::SET_NOT_NULL:
      return AlterSetNotNull(context, alter.Cast<duckdb::SetNotNullInfo>());
    case duckdb::AlterTableType::DROP_NOT_NULL:
      return AlterDropNotNull(context, alter.Cast<duckdb::DropNotNullInfo>());
    case duckdb::AlterTableType::ADD_CONSTRAINT:
      return AlterAddConstraint(context,
                                alter.Cast<duckdb::AddConstraintInfo>());
    case duckdb::AlterTableType::DROP_CONSTRAINT:
      return AlterDropConstraint(context,
                                 alter.Cast<duckdb::DropConstraintInfo>());
    case duckdb::AlterTableType::RENAME_CONSTRAINT:
      return AlterRenameConstraint(context,
                                   alter.Cast<duckdb::RenameConstraintInfo>());
    case duckdb::AlterTableType::ADD_COLUMN:
      return AlterAddColumn(context, alter.Cast<duckdb::AddColumnInfo>());
    case duckdb::AlterTableType::REMOVE_COLUMN:
      return AlterDropColumn(context, alter.Cast<duckdb::RemoveColumnInfo>());
    case duckdb::AlterTableType::ALTER_COLUMN_TYPE:
      return AlterColumnType(context,
                             alter.Cast<duckdb::ChangeColumnTypeInfo>());
    case duckdb::AlterTableType::SET_COLUMN_COMPRESSION:
      return AlterColumnCompression(
        context, alter.Cast<duckdb::SetColumnCompressionInfo>());
    case duckdb::AlterTableType::SET_TABLE_OPTIONS:
    case duckdb::AlterTableType::RESET_TABLE_OPTIONS:
      return AlterOptions(context, alter);
    default:
      ThrowUnsupportedAlter(alter);
  }
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterColumnComment(
  duckdb::ClientContext& context, duckdb::SetColumnCommentInfo& info) {
  auto definition = Definition();
  definition->columns.GetColumnMutable(GetColumnIndex(info.column_name))
    .SetComment(info.comment_value);
  return Altered(context, info, std::move(definition));
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterRenameColumn(
  duckdb::ClientContext& context, duckdb::RenameColumnInfo& info) {
  GetColumnIndex(info.old_name);
  if (info.old_name.GetIdentifierName() == info.new_name.GetIdentifierName()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                    ERR_MSG("column \"", info.new_name.GetIdentifierName(),
                            "\" of relation \"", name.GetIdentifierName(),
                            "\" already exists"));
  }
  auto definition = Definition();
  RenameColumn(definition->columns, definition->constraints, info);
  definition->sort_keys = SortOrdersOf(_sort_keys, definition->columns);
  auto altered = Altered(context, info, std::move(definition));
  AlterTriggers(context, info, duckdb::Identifier{});
  return altered;
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterColumnDefault(
  duckdb::ClientContext& context, duckdb::SetDefaultInfo& info) {
  RequireTopLevelColumn(info.column_path,
                        "Setting a default value on a nested field");
  auto definition = Definition();
  auto& column =
    definition->columns.GetColumnMutable(GetColumnIndex(info.column_path[0]));
  if (column.Generated()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot set a default for generated column \"",
                            column.Name().GetIdentifierName(), "\""));
  }
  column.SetDefaultValue(info.expression ? info.expression->Copy() : nullptr);
  return Altered(context, info, std::move(definition));
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterSetNotNull(
  duckdb::ClientContext& context, duckdb::SetNotNullInfo& info) {
  RequireTopLevelColumn(info.column_path,
                        "Setting a NOT NULL constraint on a nested field");
  const auto column = GetColumnIndex(info.column_path[0]);
  if (_columns.GetColumn(column).Generated()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Unsupported constraint for generated column!"));
  }
  if (HasNotNull(GetConstraints(), column)) {
    return Altered(context, info, Definition());
  }
  return AddVerifiedConstraint(context, info,
                               duckdb::NotNullConstraint{column});
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterDropNotNull(
  duckdb::ClientContext& context, duckdb::DropNotNullInfo& info) {
  RequireTopLevelColumn(info.column_path,
                        "Dropping a NOT NULL constraint on a nested field");
  const auto column = GetColumnIndex(info.column_path[0]);
  if (const auto pk = GetPrimaryKey();
      pk && ConstraintUsesColumn(context, *this, *pk, column)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
      ERR_MSG("column \"", info.column_path[0].GetIdentifierName(),
              "\" is in a primary key"));
  }
  auto definition = Definition();
  std::erase_if(definition->constraints, [&](const auto& constraint) {
    return IsNotNullOn(*constraint, column);
  });
  return Altered(context, info, std::move(definition));
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterAddConstraint(
  duckdb::ClientContext& context, duckdb::AddConstraintInfo& info) {
  auto& oids = catalog.GetDatabase().GetDatabaseManager();
  auto& constraint = *info.constraint;
  if (!constraint.oid) {
    constraint.oid = oids.NextOid();
  }
  if (constraint.type == duckdb::ConstraintType::UNIQUE) {
    auto& unique = constraint.Cast<duckdb::UniqueConstraint>();
    if (!unique.index_oid) {
      unique.index_oid = oids.NextOid();
    }
  }
  switch (constraint.type) {
    case duckdb::ConstraintType::CHECK:
      return AddVerifiedConstraint(context, info, *info.constraint);
    case duckdb::ConstraintType::UNIQUE:
    case duckdb::ConstraintType::FOREIGN_KEY:
      return AddKeyConstraint(context, info);
    default:
      ThrowUnsupportedAlter(info);
  }
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AddKeyConstraint(
  duckdb::ClientContext& context, duckdb::AddConstraintInfo& info) {
  const auto& constraint = *info.constraint;
  if (constraint.type == duckdb::ConstraintType::UNIQUE &&
      constraint.Cast<duckdb::UniqueConstraint>().IsPrimaryKey() &&
      GetPrimaryKey()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
                    ERR_MSG("multiple primary keys for table \"",
                            name.GetIdentifierName(), "\" are not allowed"));
  }
  if (!IsReplay(info)) {
    _storage->ClaimLayout(context, name.GetIdentifierName(),
                          search::TableChange::Schema);
  }
  auto definition = Definition();
  definition->constraints.push_back(constraint.Copy());
  auto altered = Altered(context, info, std::move(definition));
  if (IsReplay(info)) {
    altered->ApplyKeys();
    return altered;
  }
  altered->BeginSchemaChange(context);
  altered->ApplyKeys();
  for (const auto& added : altered->GetConstraints()) {
    if (added->type == duckdb::ConstraintType::NOT_NULL &&
        !HasNotNull(GetConstraints(),
                    added->Cast<duckdb::NotNullConstraint>().index)) {
      altered->VerifyExistingRows(
        context,
        duckdb::BoundNotNullConstraint{altered->_columns.LogicalToPhysical(
          added->Cast<duckdb::NotNullConstraint>().index)});
    }
  }
  altered->Backfill(context, 0, nullptr);
  for (const auto& spec : altered->_keys) {
    if (absl::c_none_of(_keys, [&](const search::KeySpec& own) {
          return own.key.field == spec.key.field;
        })) {
      altered->VerifyKey(context, spec);
    }
  }
  altered->AdoptAsWritten(context);
  return altered;
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterDropConstraint(
  duckdb::ClientContext& context, duckdb::DropConstraintInfo& info) {
  auto definition = Definition();
  auto& constraints = definition->constraints;
  const auto it = FindConstraint(constraints, info.constraint_name);
  if (it == constraints.end()) {
    if (info.if_constraint_not_found) {
      return nullptr;
    }
    ThrowUndefinedConstraint(info.constraint_name, name.GetIdentifierName());
  }
  const bool key = (*it)->type == duckdb::ConstraintType::UNIQUE ||
                   (*it)->type == duckdb::ConstraintType::FOREIGN_KEY;
  std::vector<std::string> own_references;
  if ((*it)->type == duckdb::ConstraintType::UNIQUE && !IsReplay(info)) {
    const auto field = (*it)->oid;
    auto transaction = catalog.GetCatalogTransaction(context);
    transaction.view.visibility_bound = duckdb::VisibilityBound::AllCommitted();
    const auto children = search::LiveReferencing(
      *this, _storage->ReferencingKeys(), field, transaction);
    if (!info.cascade && !children.empty()) {
      const auto index = absl::StrCat("index ", info.constraint_name);
      const duckdb::CatalogEntryRetriever retriever{context};
      std::vector<std::string> lines;
      size_t hidden = 0;
      for (const auto& child : children) {
        if (retriever.Shows(*child.table)) {
          lines.push_back(absl::StrCat(
            "constraint ", child.spec->constraint, " on table ",
            child.table->name.GetIdentifierName(), " depends on ", index));
        } else {
          ++hidden;
        }
      }
      if (hidden) {
        lines.push_back(OthersDependOn(hidden, index));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
        ERR_MSG("cannot drop constraint ", info.constraint_name, " on table ",
                name.GetIdentifierName(),
                " because other objects depend on it"),
        ERR_DETAIL(absl::StrJoin(lines, "\n")),
        ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
    }
    for (const auto& child : children) {
      if (child.table->Storage() == _storage) {
        own_references.push_back(child.spec->constraint);
        continue;
      }
      duckdb::DropConstraintInfo drop{
        duckdb::AlterEntryData{
          duckdb::QualifiedName{catalog.GetName(),
                                child.table->ParentSchema(context).name,
                                child.table->name},
          duckdb::OnEntryNotFound::THROW_EXCEPTION},
        child.spec->constraint, false, false};
      catalog.Alter(context, drop);
    }
  }
  if (key && !IsReplay(info)) {
    _storage->ClaimLayout(context, name.GetIdentifierName(),
                          search::TableChange::Schema);
  }
  constraints.erase(it);
  for (const auto& reference : own_references) {
    constraints.erase(FindConstraint(constraints, reference));
  }
  auto altered = Altered(context, info, std::move(definition));
  if (key) {
    if (!IsReplay(info)) {
      altered->BeginSchemaChange(context);
    }
    altered->ApplyKeys();
    if (!IsReplay(info)) {
      altered->AdoptAsWritten(context);
    }
  }
  return altered;
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterRenameConstraint(
  duckdb::ClientContext& context, duckdb::RenameConstraintInfo& info) {
  auto definition = Definition();
  auto& constraints = definition->constraints;
  const auto it = FindConstraint(constraints, info.old_name);
  if (it == constraints.end()) {
    ThrowUndefinedConstraint(info.old_name, name.GetIdentifierName());
  }
  (*it)->constraint_name = info.new_name;
  return Altered(context, info, std::move(definition));
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterAddColumn(
  duckdb::ClientContext& context, duckdb::AddColumnInfo& info) {
  auto& column = info.new_column;
  if (info.if_column_not_exists && ColumnExists(column.Name())) {
    return nullptr;
  }
  if (!column.CatalogOid()) {
    column.SetCatalogOid(catalog.GetDatabase().GetDatabaseManager().NextOid());
  }
  auto definition = Definition();
  definition->columns.AddColumn(column.Copy());
  std::vector<std::unique_ptr<duckdb::Expression>> defaults;
  return ChangeColumns(
    context, info, Altered(context, info, std::move(definition), &defaults),
    [&](SearchTableEntry& altered) {
      _storage->AddTableColumns(altered._columns);
      if (auto& value = defaults.back(); !IsNullConstant(context, *value)) {
        Backfill(context, connector::TableColumnId(column), std::move(value));
      } else {
        connector::RewriteOwnRows(context, BackfillTarget(context, 0, nullptr));
      }
      altered.ReplaceStoreColumnsAtCommit(context);
    });
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterDropColumn(
  duckdb::ClientContext& context, duckdb::RemoveColumnInfo& info) {
  const auto removed =
    GetColumnIndex(info.removed_column, info.if_column_exists);
  if (!removed.IsValid()) {
    return nullptr;
  }
  const auto dropped = WithGeneratedDependents(_columns, removed);
  if (dropped.size() > 1 && !info.cascade) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
                    ERR_MSG("Cannot drop column: column is a dependency of 1 "
                            "or more generated column(s)"));
  }
  for (const auto column : dropped) {
    RequireOutsideSortKey(column, "drop");
  }
  std::vector<duckdb::QualifiedName> indexes;
  if (!IsReplay(info)) {
    DropColumnReaders(catalog.GetCatalogTransaction(context), *this, dropped,
                      info.cascade);
    for (const auto column : dropped) {
      ForEachIndexOn(context, *this, _columns.GetColumn(column),
                     [&](const duckdb::IndexCatalogEntry& index) {
                       duckdb::QualifiedName name{catalog.GetName(),
                                                  ParentSchema(context).name,
                                                  index.name};
                       if (!absl::c_linear_search(indexes, name)) {
                         indexes.push_back(std::move(name));
                       }
                     });
    }
  }
  for (const auto& index : indexes) {
    duckdb::DropInfo drop;
    drop.type = duckdb::CatalogType::INDEX_ENTRY;
    drop.SetQualifiedName(index);
    catalog.DropEntry(context, drop);
  }
  std::vector<duckdb::Identifier> cleared;
  if (!IsReplay(info)) {
    ShiftIndexColumns(context, *this, dropped);
    cleared = DropOwnedSequences(catalog.GetCatalogTransaction(context), *this,
                                 dropped, info.cascade);
  }
  auto definition = Definition();
  definition->columns = ColumnsWithout(_columns, dropped);
  for (const auto& name : cleared) {
    definition->columns.GetColumnMutable(name).SetDefaultValue(nullptr);
  }
  definition->constraints = ConstraintsAfterDrop(context, *this, dropped);
  return ChangeColumns(
    context, info, Altered(context, info, std::move(definition)),
    [&](SearchTableEntry& altered) {
      altered.ReplaceStoreColumnsAtCommit(context);
      connector::RewriteOwnRows(context,
                                altered.BackfillTarget(context, 0, nullptr));
    });
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterColumnType(
  duckdb::ClientContext& context, duckdb::ChangeColumnTypeInfo& info) {
  RequireTopLevelColumn(info.column_path,
                        "Changing the type of a nested field");
  auto binder =
    duckdb::Binder::CreateTableBinder(context, ParentSchema(context));
  const auto changed = GetColumnIndex(info.column_path[0]);
  RequireRetypable(context, *this, changed);
  RequireOutsideSortKey(changed, "alter");
  auto conversion = BindConversion(*binder, context, info);
  if (!info.catalog_oid) {
    info.catalog_oid = catalog.GetDatabase().GetDatabaseManager().NextOid();
  }
  auto definition = Definition();
  auto& column = definition->columns.GetColumnMutable(changed);
  column.SetType(info.target_type);
  column.SetCatalogOid(info.catalog_oid);
  return ChangeColumns(
    context, info, Altered(context, info, std::move(definition)),
    [&](SearchTableEntry& altered) {
      _storage->AddTableColumns(altered._columns);
      Backfill(context,
               connector::TableColumnId(altered._columns.GetColumn(changed)),
               std::move(conversion));
      if (HasNotNull(GetConstraints(), changed)) {
        altered.VerifyExistingRows(
          context,
          duckdb::BoundNotNullConstraint{_columns.LogicalToPhysical(changed)});
      }
      altered.ReplaceStoreColumnsAtCommit(context);
    });
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterOptions(
  duckdb::ClientContext& context, duckdb::AlterTableInfo& info) {
  auto definition = Definition();
  if (info.alter_table_type == duckdb::AlterTableType::SET_TABLE_OPTIONS) {
    SetOptions(context, definition->options,
               info.Cast<duckdb::SetTableOptionsInfo>());
  } else {
    ResetOptions(context, definition->options,
                 info.Cast<duckdb::ResetTableOptionsInfo>());
  }
  auto altered = Altered(context, info, std::move(definition));
  SessionOf(context, catalog)
    .DeferToCommit([storage = _storage, options = altered->_options] {
      storage->ApplyOptions(options);
    });
  return altered;
}

std::unique_ptr<duckdb::CatalogEntry> SearchTableEntry::AlterColumnCompression(
  duckdb::ClientContext& context, duckdb::SetColumnCompressionInfo& info) {
  auto definition = Definition();
  auto& column =
    definition->columns.GetColumnMutable(GetColumnIndex(info.column_name));
  if (column.Category() == duckdb::TableColumnType::GENERATED_VIRTUAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot SET COMPRESSION for generated column \"",
                            column.Name().GetIdentifierName(), "\""));
  }
  column.SetCompressionType(info.compression_type);
  column.SetCompressionLevel(info.compression_level);
  auto altered = Altered(context, info, std::move(definition));
  altered->ReplaceStoreColumnsAtCommit(context);
  return altered;
}

std::unique_ptr<duckdb::Expression> SearchTableEntry::BindConversion(
  duckdb::Binder& binder, duckdb::ClientContext& context,
  duckdb::ChangeColumnTypeInfo& info) {
  std::vector<duckdb::LogicalIndex> referenced;
  duckdb::AlterBinder expression_binder{binder, context, *this, referenced,
                                        info.target_type};
  auto expression = info.expression->Copy();
  auto conversion = expression_binder.Bind(expression);
  if (info.target_type == duckdb::LogicalType::UNKNOWN) {
    info.target_type = conversion->GetReturnType();
  }
  duckdb::ExpressionIterator::VisitExpressionMutable<
    duckdb::BoundReferenceExpression>(
    conversion, [&](duckdb::BoundReferenceExpression& reference, auto&) {
      reference.IndexMutable() =
        _columns.LogicalToPhysical(referenced[reference.Index()]).index;
    });
  return conversion;
}

bool SearchTableEntry::SortsBy(duckdb::LogicalIndex column) const {
  return absl::c_any_of(
    _sort_keys, [&](const SortKey& key) { return key.column == column; });
}

void SearchTableEntry::RequireOutsideSortKey(duckdb::LogicalIndex column,
                                             std::string_view change) const {
  if (SortsBy(column)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_TABLE_DEFINITION),
      ERR_MSG("cannot ", change, " column \"",
              _columns.GetColumn(column).Name().GetIdentifierName(),
              "\" because it is part of the sort key of relation \"",
              name.GetIdentifierName(), "\""));
  }
}

void SearchTableEntry::BeginSchemaChange(duckdb::ClientContext& context) {
  _storage->ClaimLayout(context, name.GetIdentifierName(),
                        search::TableChange::Schema);
  _schema_epoch = _storage->SchemaEpoch();
  _storage->AdvanceVersion(context);
}

connector::SearchBackfillTarget SearchTableEntry::BackfillTarget(
  duckdb::ClientContext& context, irs::field_id field,
  std::unique_ptr<duckdb::Expression> value) const {
  connector::SearchBackfillTarget target{
    .shard = _storage,
    .catalog = &catalog,
    .table_id = oid,
    .column_types = GetTypes(),
    .group_bytes = connector::SearchBackfillGroupBytes(context),
  };
  target.column_ids.reserve(_columns.PhysicalColumnCount());
  for (const auto& column : _columns.Physical()) {
    target.column_ids.emplace_back(connector::TableColumnId(column));
  }
  if (value) {
    target.added_ids.emplace_back(field);
    target.added.push_back(std::move(value));
  }
  return target;
}

void SearchTableEntry::Backfill(
  duckdb::ClientContext& context, irs::field_id field,
  std::unique_ptr<duckdb::Expression> value) const {
  connector::RunSearchTableBackfill(
    context, BackfillTarget(context, field, std::move(value)), nullptr);
}

search::StoreRead SearchTableEntry::RowsWithOwn(
  duckdb::ClientContext& context) const {
  return SessionOf(context, catalog).SearchTxn().LatestView(context, *_storage);
}

void SearchTableEntry::AdoptAsWritten(duckdb::ClientContext& context) const {
  SessionOf(context, catalog).SearchTxn().AdoptTable(_storage, *this);
}

void SearchTableEntry::VerifyKey(duckdb::ClientContext& context,
                                 const search::KeySpec& spec) const {
  if (spec.kind == search::KeyKind::Reference) {
    SessionOf(context, catalog)
      .SearchTxn()
      .VerifyReferences(context, *this, spec);
    return;
  }
  SessionOf(context, catalog).SearchTxn().VerifyUniqueKey(context, *this, spec);
}

void SearchTableEntry::ReplaceStoreColumnsAtCommit(
  duckdb::ClientContext& context) const {
  SessionOf(context, catalog)
    .DeferToCommit([storage = _storage, columns = _columns.Copy()] {
      storage->SetTableColumns(columns);
    });
}

void SearchTableEntry::VerifyExistingRows(
  duckdb::ClientContext& context,
  const duckdb::BoundConstraint& constraint) const {
  const auto projections = ConstrainedColumns(_columns, constraint);
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::Get(context), GetTypes());
  irs::ColFilterStateCache filter_states;
  duckdb::SelectionVector live_rows{STANDARD_VECTOR_SIZE +
                                    irs::doc_limits::kDocsSlack};
  const auto rows = RowsWithOwn(context);
  rows.Version().Open();
  for (const auto& segment : rows.Version().Segments()) {
    connector::ScanLiveRows(
      context, segment, 0, segment.Docs(), projections, filter_states,
      live_rows, chunk,
      [&](duckdb::DataChunk& rows, uint64_t, std::span<const duckdb::sel_t>) {
        context.InterruptCheck();
        VerifyExistingChunk(context, *this, constraint, rows);
        return true;
      });
  }
}

void SearchTableEntry::AlterTriggers(duckdb::ClientContext& context,
                                     duckdb::AlterTableInfo& info,
                                     const duckdb::Identifier& name) {
  const auto transaction = catalog.GetCatalogTransaction(context);
  std::vector<std::reference_wrapper<duckdb::CatalogEntry>> targets;
  _triggers->Scan(transaction, [&](duckdb::CatalogEntry& trigger) {
    if (name.empty() || _triggers->SameName(trigger.name, name)) {
      targets.emplace_back(trigger);
    }
  });
  if (!name.empty() && targets.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
      ERR_MSG("trigger \"", name.GetIdentifierName(), "\" for table \"",
              this->name.GetIdentifierName(), "\" does not exist"));
  }
  const bool firing =
    info.alter_table_type == duckdb::AlterTableType::SET_TRIGGER_FIRING;
  for (auto& target : targets) {
    std::unique_ptr<duckdb::CatalogEntry> altered;
    if (info.alter_table_type == duckdb::AlterTableType::RENAME_COLUMN) {
      const auto& rename = info.Cast<duckdb::RenameColumnInfo>();
      auto definition = target.get().GetInfo();
      auto& trigger = definition->Cast<duckdb::CreateTriggerInfo>();
      if (FollowTriggerColumnRename(transaction, target.get(), trigger, *this,
                                    rename.old_name, rename.new_name)) {
        altered = std::make_unique<duckdb::TriggerCatalogEntry>(
          catalog, ParentSchema(transaction), trigger);
      }
    } else {
      altered = target.get().AlterEntry(transaction, info);
    }
    if (!altered) {
      continue;
    }
    altered->oid = target.get().oid;
    std::string record;
    if (firing) {
      auto own = info.Copy();
      own->Cast<duckdb::SetTriggerFiringInfo>().trigger_name =
        target.get().name;
      record = SerializeAlter(*own);
    }
    _triggers->Alter(transaction, std::move(altered), std::move(record));
  }
}

duckdb::optional_ptr<duckdb::CatalogEntry> SearchTableEntry::CreateTrigger(
  duckdb::CatalogTransaction transaction, duckdb::CreateTriggerInfo& info) {
  auto trigger = std::make_unique<duckdb::TriggerCatalogEntry>(
    catalog, ParentSchema(transaction), info);
  const auto trigger_name = trigger->name;
  DeclareModified(transaction, catalog);
  if (_triggers->Get(transaction, trigger_name)) {
    if (info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT) {
      return nullptr;
    }
    if (info.on_conflict == duckdb::OnCreateConflict::REPLACE_ON_CONFLICT) {
      _triggers->Drop(transaction, trigger_name);
    }
  }
  auto* result = trigger.get();
  if (!_triggers->Create(transaction, std::move(trigger))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
                    ERR_MSG("trigger \"", trigger_name.GetIdentifierName(),
                            "\" for relation \"", name.GetIdentifierName(),
                            "\" already exists"));
  }
  result->SetAsRoot(&transaction, nullptr);
  return result;
}

void SearchTableEntry::ScanTriggers(
  duckdb::CatalogTransaction transaction,
  const std::function<void(duckdb::CatalogEntry&)>& callback) const {
  _triggers->Scan(transaction, callback);
}

duckdb::optional_ptr<duckdb::CatalogEntry> SearchTableEntry::GetTrigger(
  duckdb::CatalogTransaction transaction,
  const duckdb::Identifier& name) const {
  return _triggers->Get(transaction, name);
}

void SearchTableEntry::ReplaceTrigger(duckdb::CatalogTransaction transaction,
                                      duckdb::CreateTriggerInfo& info) {
  const auto existing = _triggers->Get(transaction, info.GetTriggerName());
  SDB_ASSERT(existing);
  auto record = SerializeAlter(duckdb::ReplaceDefinitionInfo{info.Copy()});
  auto replacement = std::make_unique<duckdb::TriggerCatalogEntry>(
    catalog, ParentSchema(transaction), info);
  replacement->oid = existing->oid;
  DeclareModified(transaction, catalog);
  _triggers->Alter(transaction, std::move(replacement), std::move(record));
}

void SearchTableEntry::MoveTriggers(duckdb::CatalogTransaction transaction) {
  std::vector<std::reference_wrapper<duckdb::CatalogEntry>> triggers;
  _triggers->Scan(transaction, [&](duckdb::CatalogEntry& trigger) {
    triggers.emplace_back(trigger);
  });
  auto& schema = ParentSchema(transaction);
  for (auto& trigger : triggers) {
    auto info = trigger.get().GetInfo();
    auto moved = std::make_unique<duckdb::TriggerCatalogEntry>(
      catalog, schema, info->Cast<duckdb::CreateTriggerInfo>());
    moved->oid = trigger.get().oid;
    _triggers->Alter(transaction, std::move(moved), {});
  }
}

bool SearchTableEntry::DropTrigger(duckdb::CatalogTransaction transaction,
                                   const duckdb::Identifier& name, bool) {
  DeclareModified(transaction, catalog);
  return _triggers->Drop(transaction, name);
}

std::vector<std::reference_wrapper<duckdb::TableCatalogEntry>>
SearchTableEntry::ReferencingTables(duckdb::ClientContext& context) {
  auto transaction = catalog.GetCatalogTransaction(context);
  transaction.view.visibility_bound = duckdb::VisibilityBound::AllCommitted();
  const auto referencing = _storage->ReferencingKeys();
  std::vector<std::reference_wrapper<duckdb::TableCatalogEntry>> tables;
  for (const auto& spec : _keys) {
    if (spec.kind != search::KeyKind::Unique) {
      continue;
    }
    for (const auto& child : search::LiveReferencing(
           *this, referencing, spec.key.field, transaction)) {
      if (child.table->Storage() != _storage &&
          absl::c_none_of(tables, [&](const auto& table) {
            return table.get().oid == child.table->oid;
          })) {
        tables.emplace_back(*child.table);
      }
    }
  }
  return tables;
}

}  // namespace sdb::catalog
