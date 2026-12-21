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

#include <array>
#include <cstdint>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/insertion_order_preserving_map.hpp>
#include <iresearch/common/table_column.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/comment_on_column_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <iresearch/storage/table_storage_info.hpp>
#include <iresearch/types.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/entry_set.h"
#include "catalog/persistence/search_table.h"
#include "catalog/sort_keys.h"
#include "connector/search_table_backfill.h"
#include "query/config_variable_names.h"
#include "search/key_spec.h"
#include "search/store_commit.h"
#include "search/store_version.h"

namespace duckdb {

class ClientContext;
struct CreateInfo;
struct CreateTableInfo;
struct BoundCreateTableInfo;

}  // namespace duckdb
namespace sdb::search {

class Store;

}  // namespace sdb::search
namespace sdb::catalog {

inline constexpr auto kSearchTableMaintenanceSettings = std::to_array({
  kCompactionIntervalSetting,
  kCompactionMaxSegmentsSetting,
  kCompactionMaxSegmentsBytesSetting,
  kCompactionFloorSegmentBytesSetting,
});

inline constexpr auto kSearchTableSettings = std::to_array({
  kCompactionIntervalSetting,
  kCompactionMaxSegmentsSetting,
  kCompactionMaxSegmentsBytesSetting,
  kCompactionFloorSegmentBytesSetting,
  kRowGroupSizeSetting,
  kSegmentMemoryMaxSetting,
});

inline constexpr auto kSearchTableOptions = std::to_array({
  kCompactionIntervalSetting,
  kCompactionMaxSegmentsSetting,
  kCompactionMaxSegmentsBytesSetting,
  kCompactionFloorSegmentBytesSetting,
  kRowGroupSizeSetting,
  kBlockSizeSetting,
  kSegmentMemoryMaxSetting,
  kOptimizeTopKSetting,
});

void RequireSearchTableIndexOption(std::string_view name);
duckdb::CompressionType CheckColumnCodec(
  std::string_view column_name, duckdb::CompressionType codec,
  std::string_view codec_name, uint32_t level,
  const duckdb::LogicalType& column_type);

struct TableOption {
  std::string_view name;
  duckdb::Value value;
};

using persistence::SearchTableOptions;

SearchTableOptions CreatedTableOptions(duckdb::ClientContext& context,
                                       const duckdb::Catalog& catalog,
                                       const duckdb::CreateTableInfo& info);

class SearchTableEntry final : public duckdb::TableCatalogEntry {
 public:
  SearchTableEntry(duckdb::Catalog& catalog, duckdb::SchemaCatalogEntry& schema,
                   duckdb::BoundCreateTableInfo& info,
                   duckdb::CatalogTransaction transaction,
                   std::shared_ptr<search::Store> inherited_storage = {},
                   std::shared_ptr<EntrySet> triggers = {});

  const duckdb::ColumnList& GetColumns() const final { return _columns; }

  std::unique_ptr<duckdb::BaseStatistics> GetStatistics(
    duckdb::ClientContext&, duckdb::column_t) final {
    return nullptr;
  }

  duckdb::TableFunction GetScanFunction(
    duckdb::ClientContext& context,
    std::unique_ptr<duckdb::FunctionData>& bind_data) final;

  duckdb::TableStorageInfo GetStorageInfo(duckdb::ClientContext&) final;

  bool ScanColumnSegmentInfo(
    const duckdb::QueryContext& context,
    duckdb::ColumnSegmentInfoScanState& state,
    std::vector<duckdb::ColumnSegmentInfo>& result) final;

  static std::vector<duckdb::ColumnSegmentInfo> ColumnSegmentRows(
    const duckdb::QueryContext& context, const search::StoreVersion& reader,
    const duckdb::TableCatalogEntry& table, duckdb::column_t key_column,
    bool segment_info);

  std::unique_ptr<duckdb::CatalogEntry> Copy(
    duckdb::ClientContext& context) const final;

  std::unique_ptr<duckdb::CatalogEntry> AlterEntry(
    duckdb::ClientContext& context, duckdb::AlterInfo& info) final;

  std::unique_ptr<duckdb::CreateInfo> GetInfo() const final;

  duckdb::Value Option(std::string_view name) const;
  const SearchTableOptions& StorageOptions() const noexcept { return _options; }
  std::vector<TableOption> ExplicitOptions() const;

  duckdb::virtual_column_map_t GetVirtualColumns() const final;

  std::vector<duckdb::column_t> GetRowIdColumns() const final;

  std::unique_ptr<duckdb::RowIdSet> GetMatchedRowSet(
    duckdb::ClientContext& context,
    std::vector<duckdb::LogicalType> row_id_types) const final;

  std::unique_ptr<duckdb::TableAppend> BeginAppend(
    duckdb::ClientContext& context) final;

  void BeforeDrop(duckdb::CatalogTransaction transaction) final;
  void OnDrop() final;
  duckdb::optional_idx GetDataVersion(
    duckdb::ClientContext& context) const final;
  duckdb::optional_idx GetLayoutVersion(
    duckdb::ClientContext& context) const final;

  void Rollback(duckdb::CatalogEntry& prev_entry) final;

  void BindUpdateConstraints(duckdb::Binder& binder, duckdb::LogicalGet& get,
                             duckdb::LogicalProjection& proj,
                             duckdb::LogicalUpdate& update,
                             duckdb::ClientContext& context) final;

  duckdb::optional_ptr<duckdb::CatalogEntry> CreateTrigger(
    duckdb::CatalogTransaction transaction,
    duckdb::CreateTriggerInfo& info) final;
  void ScanTriggers(
    duckdb::CatalogTransaction transaction,
    const std::function<void(duckdb::CatalogEntry&)>& callback) const final;
  duckdb::optional_ptr<duckdb::CatalogEntry> GetTrigger(
    duckdb::CatalogTransaction transaction,
    const duckdb::Identifier& name) const final;
  bool DropTrigger(duckdb::CatalogTransaction transaction,
                   const duckdb::Identifier& name, bool cascade) final;
  void ReplaceTrigger(duckdb::CatalogTransaction transaction,
                      duckdb::CreateTriggerInfo& info);
  void MoveTriggers(duckdb::CatalogTransaction transaction);
  std::vector<std::reference_wrapper<duckdb::TableCatalogEntry>>
  ReferencingTables(duckdb::ClientContext& context) final;

  const auto& Storage() const noexcept { return _storage; }
  duckdb::idx_t Tablespace() const noexcept { return _tablespace; }
  void RequireCurrentSchema() const;
  const std::vector<search::KeySpec>& KeySpecs() const noexcept {
    return _keys;
  }
  search::StoreRead RowsWithOwn(duckdb::ClientContext& context) const;
  void AdoptAsWritten(duckdb::ClientContext& context) const;
  bool PatchesColumns(std::span<const duckdb::PhysicalIndex> columns) const;

 private:
  std::unique_ptr<duckdb::CreateTableInfo> Definition() const;
  std::unique_ptr<SearchTableEntry> Successor(
    duckdb::ClientContext& context, duckdb::BoundCreateTableInfo& bound) const;
  std::unique_ptr<SearchTableEntry> Altered(
    duckdb::ClientContext& context, const duckdb::AlterInfo& info,
    std::unique_ptr<duckdb::CreateTableInfo> definition,
    std::vector<std::unique_ptr<duckdb::Expression>>* bound_defaults =
      nullptr) const;
  std::unique_ptr<duckdb::CatalogEntry> ChangeColumns(
    duckdb::ClientContext& context, const duckdb::AlterInfo& info,
    std::unique_ptr<SearchTableEntry> altered,
    absl::FunctionRef<void(SearchTableEntry&)> change_rows);
  std::unique_ptr<duckdb::CatalogEntry> AddVerifiedConstraint(
    duckdb::ClientContext& context, duckdb::AlterInfo& info,
    const duckdb::Constraint& constraint);

  std::unique_ptr<duckdb::CatalogEntry> AlterColumnComment(
    duckdb::ClientContext& context, duckdb::SetColumnCommentInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterRenameColumn(
    duckdb::ClientContext& context, duckdb::RenameColumnInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterColumnDefault(
    duckdb::ClientContext& context, duckdb::SetDefaultInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterSetNotNull(
    duckdb::ClientContext& context, duckdb::SetNotNullInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterDropNotNull(
    duckdb::ClientContext& context, duckdb::DropNotNullInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterAddConstraint(
    duckdb::ClientContext& context, duckdb::AddConstraintInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterDropConstraint(
    duckdb::ClientContext& context, duckdb::DropConstraintInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterRenameConstraint(
    duckdb::ClientContext& context, duckdb::RenameConstraintInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterAddColumn(
    duckdb::ClientContext& context, duckdb::AddColumnInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterDropColumn(
    duckdb::ClientContext& context, duckdb::RemoveColumnInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterColumnType(
    duckdb::ClientContext& context, duckdb::ChangeColumnTypeInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterOptions(
    duckdb::ClientContext& context, duckdb::AlterTableInfo& info);
  std::unique_ptr<duckdb::CatalogEntry> AlterColumnCompression(
    duckdb::ClientContext& context, duckdb::SetColumnCompressionInfo& info);

  std::unique_ptr<duckdb::Expression> BindConversion(
    duckdb::Binder& binder, duckdb::ClientContext& context,
    duckdb::ChangeColumnTypeInfo& info);
  bool SortsBy(duckdb::LogicalIndex column) const;
  void RequireOutsideSortKey(duckdb::LogicalIndex column,
                             std::string_view change) const;

  void BeginSchemaChange(duckdb::ClientContext& context);
  void ApplyKeys() const;
  std::unique_ptr<duckdb::CatalogEntry> AddKeyConstraint(
    duckdb::ClientContext& context, duckdb::AddConstraintInfo& info);
  void VerifyKey(duckdb::ClientContext& context,
                 const search::KeySpec& spec) const;
  connector::SearchBackfillTarget BackfillTarget(
    duckdb::ClientContext& context, irs::field_id field,
    std::unique_ptr<duckdb::Expression> value) const;
  void Backfill(duckdb::ClientContext& context, irs::field_id field,
                std::unique_ptr<duckdb::Expression> value) const;
  void ReplaceStoreColumnsAtCommit(duckdb::ClientContext& context) const;
  void VerifyExistingRows(duckdb::ClientContext& context,
                          const duckdb::BoundConstraint& constraint) const;
  void AlterTriggers(duckdb::ClientContext& context,
                     duckdb::AlterTableInfo& info,
                     const duckdb::Identifier& name);

  duckdb::ColumnList _columns;
  std::shared_ptr<search::Store> _storage;
  std::shared_ptr<EntrySet> _triggers;
  SearchTableOptions _options;
  duckdb::idx_t _tablespace;
  uint64_t _schema_epoch = 0;
  std::vector<search::KeySpec> _keys;
  std::vector<std::shared_ptr<const search::Referencing>> _referencing;
  std::vector<SortKey> _sort_keys;
};

inline bool IsSearchTable(const duckdb::CatalogEntry& entry) {
  return dynamic_cast<const SearchTableEntry*>(&entry) != nullptr;
}

}  // namespace sdb::catalog
