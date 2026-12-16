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

#include "search/store_layout.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/formats/column/codecs/codec_type.hpp>

#include "catalog/transaction.h"
#include "connector/column_id.h"
#include "pg/connection_context.h"
#include "search/store.h"
#include "search/writes.h"

namespace sdb::search {
namespace {

catalog::CompressionByColumn DeclaredCompression(
  const duckdb::ColumnList& columns) {
  catalog::CompressionByColumn compression;
  for (const auto& column : columns.Logical()) {
    const auto type = column.CompressionType();
    SDB_ASSERT(irs::codecs::IsCodec(type));
    if (type != duckdb::CompressionType::COMPRESSION_AUTO) {
      compression.emplace(connector::TableColumnId(column),
                          catalog::DeclaredCodec{
                            .type = type,
                            .compression_level = column.CompressionLevel(),
                          });
    }
  }
  return compression;
}

irs::containers::FlatHashSet<irs::field_id> TableColumns(
  const duckdb::ColumnList& columns) {
  irs::containers::FlatHashSet<irs::field_id> ids;
  for (const auto& column : columns.Physical()) {
    ids.insert(connector::TableColumnId(column));
  }
  return ids;
}

template<typename Config>
std::vector<Config> WithConfig(std::vector<Config> configs, Config config) {
  const auto it = absl::c_lower_bound(
    configs, config.oid,
    [](const Config& other, duckdb::idx_t oid) { return other.oid < oid; });
  if (it != configs.end() && it->oid == config.oid) {
    *it = std::move(config);
  } else {
    configs.insert(it, std::move(config));
  }
  return configs;
}

}  // namespace

StoreLayout::StoreLayout(duckdb::idx_t id,
                         std::optional<irs::ScorerOptions> top_k)
  : _id{id}, _topk_options{std::move(top_k)} {}

StoreLayout::StoreLayout(duckdb::idx_t id,
                         std::optional<irs::ScorerOptions> top_k,
                         const duckdb::ColumnList& columns,
                         uint32_t row_group_size, uint32_t block_size)
  : _id{id},
    _topk_options{std::move(top_k)},
    _table_columns{TableColumns(columns)},
    _row_group_size{row_group_size},
    _block_size{block_size},
    _compression{DeclaredCompression(columns)} {}

Store& StoreLayout::Self() noexcept { return static_cast<Store&>(*this); }

void StoreLayout::ResetConfig() {
  absl::MutexLock lock{&_layout_mutex};
  RebuildConfig(std::vector<IndexConfig>{}, std::nullopt);
}

irs::containers::FlatHashSet<irs::field_id> StoreLayout::TableColumnIds()
  const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _table_columns ? *_table_columns
                        : irs::containers::FlatHashSet<irs::field_id>{};
}

std::shared_ptr<const catalog::InvertedIndexConfig>
StoreLayout::CompactionConfig() {
  absl::MutexLock lock{&_layout_mutex};
  if (_layout.compaction_stale) {
    _layout.compaction_config =
      _layout.retired.empty() ? _layout.config
                              : MergeConfigs(_layout.configs, _layout.retired);
    _layout.compaction_stale = false;
  }
  return _layout.compaction_config;
}

auto StoreLayout::TryClaimReindex() noexcept -> ReindexClaim {
  uint32_t idle = 0;
  if (!_reindex_state.compare_exchange_strong(idle, kReindexing)) {
    return {};
  }
  return ReindexClaim{&Self()};
}

auto StoreLayout::ClaimReindex(duckdb::ClientContext& context) -> ReindexClaim {
  _reindex_state.fetch_add(kReindexWaiter);
  absl::Cleanup leave = [this] { _reindex_state.fetch_sub(kReindexWaiter); };
  absl::MutexLock lock{&duckdb::ClientContext::AwaitMutex()};
  context.Await([this] { return !(_reindex_state.load() & kReindexing); });
  [[maybe_unused]] const auto previous = _reindex_state.fetch_or(kReindexing);
  SDB_ASSERT(!(previous & kReindexing));
  return ReindexClaim{&Self()};
}

void StoreLayout::ReindexReleaser::operator()(Store* store) const noexcept {
  SDB_ASSERT(store);
  if (static_cast<StoreLayout*>(store)->_reindex_state.fetch_and(
        ~kReindexing) >= kReindexWaiter) {
    duckdb::ClientContext::Notify();
  }
}

void StoreLayout::AdvanceVersion(duckdb::ClientContext& context) {
  absl::MutexLockMaybe commits{Self().HasVersions() ? &Self().CommitMutex()
                                                    : nullptr};
  const auto before = _version.fetch_add(1);
  ConnectionContext::Get(context).Transaction().SearchTxn().FollowVersion(
    Self(), before);
}

std::shared_ptr<const catalog::InvertedIndexConfig> StoreLayout::Config()
  const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.config;
}

StoreLayout::VersionedConfig StoreLayout::ConfigToWrite() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return {.config = _layout.config, .version = _version.load()};
}

bool StoreLayout::IsCurrentConfig(const irs::IndexFieldOptions* options) const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.compaction_config.get() == options;
}

std::shared_ptr<const catalog::InvertedIndexConfig> StoreLayout::MergeConfigs(
  std::span<const IndexConfig> configs, std::span<const IndexConfig> retired,
  std::span<const duckdb::idx_t> skip) const {
  std::vector<catalog::InvertedIndexKey> keys;
  catalog::InvertedIndexFields fields;
  auto constraint_keys = _constraint_keys;
  const auto add = [&](const IndexConfig& index) {
    for (const auto& [id, field] : index.config->fields) {
      fields.emplace(id, field);
    }
    keys.insert(keys.end(), index.config->keys.begin(),
                index.config->keys.end());
    constraint_keys.insert(constraint_keys.end(),
                           index.config->constraint_keys.begin(),
                           index.config->constraint_keys.end());
  };
  for (const auto& index : configs) {
    if (index.oid != _id && !absl::c_contains(skip, index.oid)) {
      add(index);
    }
  }
  absl::c_for_each(retired, add);
  for (const auto& index : configs) {
    if (index.oid == _id) {
      add(index);
    }
  }
  for (const auto& key : constraint_keys) {
    fields.emplace(key.field,
                   catalog::InvertedIndexField{{.indexed_term_dict = true}});
  }
  auto merged = std::make_shared<catalog::InvertedIndexConfig>(
    std::move(keys), std::move(fields));
  merged->pk = catalog::PkColumnKind::None;
  merged->top_k_scorer = _topk_options;
  merged->row_group_size = _row_group_size;
  merged->codec_params.segment_target = 2 * _block_size;
  merged->declared_compression = _compression;
  merged->table_columns = *_table_columns;
  merged->constraint_keys = std::move(constraint_keys);
  return merged;
}

template<typename Configs>
void StoreLayout::RebuildConfig(Configs&& configs,
                                std::optional<duckdb::idx_t> building_index) {
  auto config = MergeConfigs(configs, {});
  auto scan_config =
    building_index ? MergeConfigs(configs, {}, {&*building_index, 1}) : config;
  auto compaction_config =
    _layout.retired.empty() ? config : MergeConfigs(configs, _layout.retired);
  auto kept_config = _layout.dropping.empty()
                       ? nullptr
                       : MergeConfigs(configs, {}, _layout.dropping);
  SDB_IF_FAILURE("SearchTable::RebuildConfig") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  _layout.configs = std::forward<Configs>(configs);
  _layout.building_index = building_index;
  _layout.config = std::move(config);
  _layout.scan_config = std::move(scan_config);
  _layout.compaction_config = std::move(compaction_config);
  _layout.compaction_stale = false;
  _layout.kept_config = std::move(kept_config);
  ScanConfigChanged();
}

void StoreLayout::ScanConfigChanged() {
  if (_layout.owner != kNoLayoutOwner) {
    _layout.owner_changed = true;
    return;
  }
  _layout.published_config = _layout.scan_config;
  if (Self().HasVersions()) {
    Self().SetConfig(_layout.published_config);
  }
}

void StoreLayout::MergeIndexConfig(
  duckdb::idx_t index_oid,
  std::shared_ptr<const catalog::InvertedIndexConfig> config) {
  absl::MutexLock lock{&_layout_mutex};
  RebuildConfig(
    WithConfig(_layout.configs, IndexConfig{index_oid, std::move(config)}),
    _layout.building_index);
}

void StoreLayout::ClaimLayout(duckdb::ClientContext& context,
                              std::string_view name, TableChange change) {
  if (Self().Dropped()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
      ERR_MSG("could not serialize access due to concurrent update of \"", name,
              "\""));
  }
  ConnectionContext::Get(context).Transaction().ClaimSearchLayout(
    Self().shared_from_this(), name, change);
}

void StoreLayout::ClaimExclusive(duckdb::ClientContext& context,
                                 std::string_view name, Exclusive kind) {
  auto& session = ConnectionContext::Get(context).Transaction();
  session.ClaimSearchLayout(Self().shared_from_this(), name,
                            TableChange::Layout);
  session.SearchTxn().ClaimExclusive(Self().shared_from_this(), kind);
  absl::MutexLock lock{&_layout_mutex};
  _layout.exclusive = kind;
}

StoreLayout::Exclusive StoreLayout::ExclusiveClaim() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.owner == kNoLayoutOwner ? Exclusive::None : _layout.exclusive;
}

bool StoreLayout::AcquireLayout(duckdb::transaction_t owner,
                                std::string_view name, TableChange change) {
  SDB_ASSERT(owner != kNoLayoutOwner);
  absl::MutexLock lock{&_layout_mutex};
  const bool acquired = _layout.owner != owner;
  if (acquired && _layout.owner != kNoLayoutOwner) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_IN_USE),
      ERR_MSG("table \"", name, "\" is being changed by another transaction"),
      ERR_HINT("Retry once that transaction commits or rolls back."));
  }
  if (acquired) {
    _layout.config_undo = {
      .configs = _layout.configs,
      .config = _layout.config,
      .scan_config = _layout.scan_config,
    };
    _layout.owner = owner;
  }
  if (change == TableChange::Schema) {
    SDB_ASSERT(IsSearchTable());
    if (!_layout.schema_undo) {
      _layout.schema_undo = SchemaUndo{
        .epoch = _schema_epoch.load(),
        .table_columns = *_table_columns,
        .compression = _compression,
        .constraint_keys = _constraint_keys,
      };
    }
    _schema_epoch.fetch_add(1);
  }
  return acquired;
}

void StoreLayout::ReleaseLayout(duckdb::transaction_t owner,
                                bool committed) noexcept {
  absl::MutexLockMaybe commits{
    !committed && Self().HasVersions() ? &Self().CommitMutex() : nullptr};
  absl::MutexLock lock{&_layout_mutex};
  SDB_ASSERT(_layout.owner == owner);
  if (committed) {
    AdoptOwnConfig();
  }
  _layout.owner = kNoLayoutOwner;
  _layout.exclusive = Exclusive::None;
  _layout.owner_changed = false;
  _layout.dropping.clear();
  _layout.kept_config.reset();
  auto schema = std::exchange(_layout.schema_undo, std::nullopt);
  auto undo = std::exchange(_layout.config_undo, {});
  if (committed) {
    return;
  }
  if (_layout.config != undo.config) {
    _layout.configs = std::move(undo.configs);
    _layout.config = std::move(undo.config);
    _layout.scan_config = std::move(undo.scan_config);
    _layout.compaction_config.reset();
    _layout.compaction_stale = true;
  }
  if (schema) {
    _schema_epoch.store(schema->epoch);
    _table_columns = std::move(schema->table_columns);
    _compression = std::move(schema->compression);
    _constraint_keys = std::move(schema->constraint_keys);
    _version.fetch_add(1);
  }
}

std::shared_ptr<const catalog::InvertedIndexConfig> StoreLayout::OwnScanConfig(
  duckdb::transaction_t owner) const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return _layout.owner == owner && _layout.owner_changed ? _layout.scan_config
                                                         : nullptr;
}

void StoreLayout::CommitLayout(duckdb::transaction_t owner) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (_layout.owner == owner) {
    AdoptOwnConfig();
  }
}

void StoreLayout::AdoptOwnConfig() noexcept {
  if (!_layout.owner_changed ||
      _layout.published_config == _layout.scan_config) {
    return;
  }
  _layout.published_config = _layout.scan_config;
  if (Self().HasVersions()) {
    Self().SetConfig(_layout.published_config);
  }
}

void StoreLayout::AddTableColumns(const duckdb::ColumnList& columns) {
  absl::MutexLock lock{&_layout_mutex};
  _table_columns->merge(TableColumns(columns));
  _compression.merge(DeclaredCompression(columns));
  RebuildConfig(_layout.configs, _layout.building_index);
}

void StoreLayout::SetTableColumns(const duckdb::ColumnList& columns) {
  absl::MutexLock lock{&_layout_mutex};
  _table_columns = TableColumns(columns);
  _compression = DeclaredCompression(columns);
  RebuildConfig(_layout.configs, _layout.building_index);
}

void StoreLayout::SetConstraintKeys(std::vector<catalog::ConstraintKey> keys) {
  absl::MutexLock lock{&_layout_mutex};
  const auto same = [](const catalog::ConstraintKey& lhs,
                       const catalog::ConstraintKey& rhs) {
    return lhs.field == rhs.field && lhs.columns == rhs.columns &&
           lhs.types == rhs.types && lhs.expressions == rhs.expressions;
  };
  if (absl::c_equal(keys, _constraint_keys, same)) {
    return;
  }
  _constraint_keys = std::move(keys);
  RebuildConfig(_layout.configs, _layout.building_index);
}

void StoreLayout::AddReferencing(std::weak_ptr<const Referencing> referencing) {
  absl::MutexLock lock{&_referencing_mutex};
  std::erase_if(_referencing,
                [](const auto& entry) { return entry.expired(); });
  _referencing.push_back(std::move(referencing));
}

std::vector<std::shared_ptr<const Referencing>> StoreLayout::ReferencingKeys()
  const {
  std::vector<std::shared_ptr<const Referencing>> live;
  absl::MutexLock lock{&_referencing_mutex};
  std::erase_if(_referencing, [&](const auto& entry) {
    auto referencing = entry.lock();
    if (!referencing) {
      return true;
    }
    live.push_back(std::move(referencing));
    return false;
  });
  return live;
}

bool StoreLayout::HasReferencing() const {
  absl::ReaderMutexLock lock{&_referencing_mutex};
  return absl::c_any_of(_referencing,
                        [](const auto& entry) { return !entry.expired(); });
}

StoreLayout::BuildClaim StoreLayout::BeginIndexBuild(
  duckdb::ClientContext& context, duckdb::idx_t index_oid,
  std::shared_ptr<const catalog::InvertedIndexConfig> config) {
  BuildClaim claim{*this, index_oid};
  absl::MutexLockMaybe commits{Self().HasVersions() ? &Self().CommitMutex()
                                                    : nullptr};
  uint64_t before = 0;
  {
    absl::MutexLock lock{&_layout_mutex};
    SDB_ASSERT(!_layout.building_index);
    RebuildConfig(
      WithConfig(_layout.configs, IndexConfig{index_oid, std::move(config)}),
      index_oid);
    before = _version.fetch_add(1);
  }
  ConnectionContext::Get(context).Transaction().SearchTxn().FollowVersion(
    Self(), before);
  return claim;
}

void StoreLayout::FinishIndexBuild(duckdb::idx_t index_oid) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (_layout.building_index != index_oid) {
    return;
  }
  _layout.building_index.reset();
  _layout.scan_config = _layout.config;
  ScanConfigChanged();
}

void StoreLayout::AbortIndexBuild(duckdb::idx_t index_oid) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (_layout.building_index != index_oid) {
    return;
  }
  _layout.building_index.reset();
  std::erase_if(_layout.configs, [&](const IndexConfig& index) {
    return index.oid == index_oid;
  });
  _layout.config = _layout.scan_config;
  _layout.compaction_stale = true;
}

StoreLayout::BuildClaim::~BuildClaim() {
  if (_layout) {
    _layout->AbortIndexBuild(_index_oid);
  }
}

void StoreLayout::BuildClaim::Finish() {
  if (auto* layout = std::exchange(_layout, nullptr)) {
    layout->FinishIndexBuild(_index_oid);
  }
}

bool StoreLayout::BuildInFlight() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return static_cast<bool>(_layout.building_index);
}

bool StoreLayout::HasIndexes() const {
  absl::ReaderMutexLock lock{&_layout_mutex};
  return absl::c_any_of(_layout.configs, [&](const IndexConfig& index) {
    return index.oid != _id;
  });
}

void StoreLayout::PrepareIndexRemoval(duckdb::idx_t index_oid) {
  absl::MutexLock lock{&_layout_mutex};
  if (absl::c_none_of(_layout.configs, [&](const IndexConfig& index) {
        return index.oid == index_oid;
      })) {
    return;
  }
  auto dropping = _layout.dropping;
  dropping.push_back(index_oid);
  _layout.kept_config = MergeConfigs(_layout.configs, {}, dropping);
  _layout.dropping = std::move(dropping);
}

void StoreLayout::RemoveIndexConfig(duckdb::idx_t index_oid) {
  absl::MutexLock lock{&_layout_mutex};
  const auto it = absl::c_find_if(
    _layout.configs,
    [&](const IndexConfig& index) { return index.oid == index_oid; });
  if (it == _layout.configs.end()) {
    return;
  }
  _layout.retired.push_back(*it);
  _layout.configs.erase(it);
  if (_layout.building_index == index_oid) {
    _layout.building_index.reset();
  }
  if (_layout.owner == kNoLayoutOwner) {
    RebuildConfig(_layout.configs, _layout.building_index);
    return;
  }
  if (std::erase(_layout.dropping, index_oid) == 0 ||
      !_layout.dropping.empty()) {
    return;
  }
  _layout.config = std::move(_layout.kept_config);
  _layout.scan_config = _layout.config;
  _layout.compaction_config.reset();
  _layout.compaction_stale = true;
  ScanConfigChanged();
}

void StoreLayout::ReleaseRetiredConfig(duckdb::idx_t index_oid) noexcept {
  absl::MutexLock lock{&_layout_mutex};
  if (std::erase_if(_layout.retired, [&](const IndexConfig& index) {
        return index.oid == index_oid;
      }) != 0) {
    _layout.compaction_stale = true;
  }
}

}  // namespace sdb::search
