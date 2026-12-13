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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <iresearch/common/constants.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/column_list.hpp>
#include <iresearch/search/scorers/scorer_options.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "search/key_spec.h"
#include "search/store_version.h"

namespace sdb::search {

class Store;

enum class TableChange : uint8_t {
  Layout,
  Schema,
};

class StoreLayout {
 public:
  static constexpr duckdb::transaction_t kNoLayoutOwner =
    std::numeric_limits<duckdb::transaction_t>::max();

  StoreLayout(const StoreLayout&) = delete;
  StoreLayout& operator=(const StoreLayout&) = delete;

  uint32_t RowGroupSize() const noexcept { return _row_group_size; }
  const std::optional<irs::ScorerOptions>& TopKScorer() const noexcept {
    return _topk_options;
  }

  // A search table's merged index layout: the configs of its indexes, with a
  // build in flight hidden from scans until it finishes.
  std::shared_ptr<const catalog::InvertedIndexConfig> Config() const;
  struct VersionedConfig {
    std::shared_ptr<const catalog::InvertedIndexConfig> config;
    uint64_t version = 0;
  };
  VersionedConfig ConfigToWrite() const;
  void MergeIndexConfig(
    duckdb::idx_t index_oid,
    std::shared_ptr<const catalog::InvertedIndexConfig> config);
  void RemoveIndexConfig(duckdb::idx_t index_oid);
  void ReleaseRetiredConfig(duckdb::idx_t index_oid) noexcept;

  enum class Exclusive : uint8_t {
    None,
    Drop,
  };

  void ClaimLayout(duckdb::ClientContext& context, std::string_view name,
                   TableChange change);
  void ClaimExclusive(duckdb::ClientContext& context, std::string_view name,
                      Exclusive kind);
  [[nodiscard]] bool AcquireLayout(duckdb::transaction_t owner,
                                   std::string_view name, TableChange change);
  void ReleaseLayout(duckdb::transaction_t owner, bool committed) noexcept;
  std::shared_ptr<const catalog::InvertedIndexConfig> OwnScanConfig(
    duckdb::transaction_t owner) const;
  void CommitLayout(duckdb::transaction_t owner) noexcept;
  void PublishLayout(Tick commit);
  Exclusive ExclusiveClaim() const;

  uint64_t SchemaEpoch() const noexcept { return _schema_epoch.load(); }
  uint64_t Version() const noexcept { return _version.load(); }
  void AdvanceVersion(duckdb::ClientContext& context);
  void AddTableColumns(const duckdb::ColumnList& columns);
  void SetTableColumns(const duckdb::ColumnList& columns);
  void SetConstraintKeys(std::vector<catalog::ConstraintKey> keys);

  // The foreign keys referencing this table's unique keys, while a catalog
  // version declaring one is alive.
  void AddReferencing(std::weak_ptr<const Referencing> referencing);
  std::vector<std::shared_ptr<const Referencing>> ReferencingKeys() const;
  bool HasReferencing() const;

  class [[nodiscard]] BuildClaim {
   public:
    BuildClaim() noexcept = default;
    BuildClaim(BuildClaim&& other) noexcept
      : _layout{std::exchange(other._layout, nullptr)},
        _index_oid{other._index_oid} {}
    BuildClaim& operator=(BuildClaim&& other) noexcept {
      BuildClaim{std::move(other)}.Swap(*this);
      return *this;
    }
    ~BuildClaim();

    void Finish();

   private:
    friend class StoreLayout;

    BuildClaim(StoreLayout& layout, duckdb::idx_t index_oid) noexcept
      : _layout{&layout}, _index_oid{index_oid} {}

    void Swap(BuildClaim& other) noexcept {
      std::swap(_layout, other._layout);
      std::swap(_index_oid, other._index_oid);
    }

    StoreLayout* _layout = nullptr;
    duckdb::idx_t _index_oid = 0;
  };

  BuildClaim BeginIndexBuild(
    duckdb::ClientContext& context, duckdb::idx_t index_oid,
    std::shared_ptr<const catalog::InvertedIndexConfig> config);
  bool BuildInFlight() const;
  bool HasIndexes() const;

  // One REINDEX at a time per index, across all connections: claim the
  // store for the whole refresh (observe -> delta/rebuild -> publish).
  struct ReindexReleaser {
    void operator()(Store* store) const noexcept;
  };
  using ReindexClaim = std::unique_ptr<Store, ReindexReleaser>;

  [[nodiscard]] ReindexClaim TryClaimReindex() noexcept;
  [[nodiscard]] ReindexClaim ClaimReindex(duckdb::ClientContext& context);

  struct ReindexPass {
    std::string action;
    int64_t files_added = 0;
    int64_t files_changed = 0;
    int64_t files_removed = 0;
    int64_t files_rescanned = 0;
  };
  void RecordReindexPass(ReindexPass pass);
  std::optional<ReindexPass> LastReindexPass() const;

 protected:
  StoreLayout(duckdb::idx_t id, std::optional<irs::ScorerOptions> top_k);
  StoreLayout(duckdb::idx_t id, std::optional<irs::ScorerOptions> top_k,
              const duckdb::ColumnList& columns, uint32_t row_group_size,
              uint32_t block_size);
  ~StoreLayout() = default;

  bool IsSearchTable() const noexcept {
    return static_cast<bool>(_table_columns);
  }
  bool IsCurrentConfig(const irs::IndexFieldOptions* options) const;
  std::shared_ptr<const catalog::InvertedIndexConfig> CompactionConfig();
  void ResetConfig();
  irs::containers::FlatHashSet<irs::field_id> TableColumnIds() const;
  template<typename Visit>
  void WithPublishedConfig(Visit&& visit) {
    absl::MutexLock lock{&_layout_mutex};
    visit(_layout.published_config);
  }

  duckdb::idx_t _id;
  std::optional<irs::ScorerOptions> _topk_options;
  std::optional<irs::containers::FlatHashSet<irs::field_id>> _table_columns;
  uint32_t _row_group_size = 0;
  uint32_t _block_size = 0;

 private:
  static constexpr uint32_t kReindexing = 1;
  static constexpr uint32_t kReindexWaiter = 2;

  struct IndexConfig {
    duckdb::idx_t oid;
    std::shared_ptr<const catalog::InvertedIndexConfig> config;
  };
  struct SchemaUndo {
    uint64_t epoch = 0;
    irs::containers::FlatHashSet<irs::field_id> table_columns;
    catalog::CompressionByColumn compression;
    std::vector<catalog::ConstraintKey> constraint_keys;
  };
  struct Layout {
    duckdb::transaction_t owner = kNoLayoutOwner;
    Exclusive exclusive = Exclusive::None;
    std::optional<SchemaUndo> schema_undo;
    std::vector<IndexConfig> configs;
    std::vector<IndexConfig> retired;
    std::optional<duckdb::idx_t> building_index;
    bool compaction_stale = false;
    bool owner_changed = false;
    std::shared_ptr<const catalog::InvertedIndexConfig> config;
    std::shared_ptr<const catalog::InvertedIndexConfig> scan_config;
    std::shared_ptr<const catalog::InvertedIndexConfig> published_config;
    std::shared_ptr<const catalog::InvertedIndexConfig> compaction_config;
  };

  Store& Self() noexcept;
  template<typename Configs>
  void RebuildConfig(Configs&& configs,
                     std::optional<duckdb::idx_t> building_index)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_layout_mutex);
  std::shared_ptr<const catalog::InvertedIndexConfig> MergeConfigs(
    std::span<const IndexConfig> configs, std::span<const IndexConfig> retired,
    std::optional<duckdb::idx_t> skip) const
    ABSL_SHARED_LOCKS_REQUIRED(_layout_mutex);
  void FinishIndexBuild(duckdb::idx_t index_oid) noexcept;
  void AbortIndexBuild(duckdb::idx_t index_oid) noexcept;
  void ScanConfigChanged() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_layout_mutex);
  void AdoptOwnConfig() noexcept ABSL_EXCLUSIVE_LOCKS_REQUIRED(_layout_mutex);

  catalog::CompressionByColumn _compression;
  mutable absl::Mutex _layout_mutex;
  Layout _layout ABSL_GUARDED_BY(_layout_mutex);
  std::vector<catalog::ConstraintKey> _constraint_keys
    ABSL_GUARDED_BY(_layout_mutex);
  mutable absl::Mutex _referencing_mutex;
  mutable std::vector<std::weak_ptr<const Referencing>> _referencing
    ABSL_GUARDED_BY(_referencing_mutex);
  std::atomic<uint64_t> _schema_epoch{0};
  std::atomic<uint64_t> _version{0};
  std::atomic<uint32_t> _reindex_state{0};
  mutable absl::Mutex _reindex_pass_mutex;
  std::optional<ReindexPass> _reindex_pass ABSL_GUARDED_BY(_reindex_pass_mutex);
};

}  // namespace sdb::search
