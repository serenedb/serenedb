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

#pragma once

#include <span>

#include "server/remote/iceberg/planning/delete_planner.hpp"
#include "server/remote/iceberg/planning/manifest_read_state.hpp"
#include "server/remote/iceberg/planning/manifest_store.hpp"
#include "server/remote/iceberg/planning/scan_plan_state.hpp"
#include "server/remote/iceberg/planning/scan_planning.hpp"

namespace duckdb {

class IcebergScanOrder;
struct IcebergTableFilters;

class IcebergScanPlanProvider {
 public:
  virtual ~IcebergScanPlanProvider() = default;

  static std::unique_ptr<IcebergScanPlanProvider> Create(
    IcebergScanPlanState& shared_state, IcebergScanPlanContext context,
    const IcebergTableFilters& table_filters,
    const IcebergScanOrder& scan_order)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(shared_state.lock);

  virtual void LoadManifestList() = 0;
  virtual void StartDataManifestScan(
    const std::vector<bool>& matching_manifests, idx_t filter_count) = 0;
  virtual void ReadDeleteManifests(std::span<const idx_t> manifest_indexes,
                                   idx_t filter_count) = 0;
  virtual irs::TrackedVector<IcebergDeleteFileReference> GetDeleteFiles(
    std::span<const idx_t> manifest_indexes) = 0;
  virtual bool TryGetNextBatch(IcebergDataViewCursor& cursor) = 0;
  virtual void FinishScanTasks() = 0;
  virtual void StartPrefetch() {}
  virtual void StopPrefetch() {}
  virtual bool DeleteFileAppliesToDataFile(
    const std::string& data_file_path,
    const IcebergFileIdentity& delete_file) const = 0;
  virtual const irs::TrackedVector<IcebergManifestListEntry>&
  DataManifests() = 0;
  virtual const irs::TrackedVector<IcebergManifestListEntry>&
  DeleteManifests() = 0;
  virtual irs::TrackedVector<
    std::reference_wrapper<const IcebergManifestListEntry>>
  TransactionDataManifests() {
    return {};
  }
  virtual irs::TrackedVector<
    std::reference_wrapper<const IcebergManifestListEntry>>
  TransactionDeleteManifests() {
    return {};
  }
};

class ClientSideScanPlanProvider final : public IcebergScanPlanProvider {
 public:
  ClientSideScanPlanProvider(IcebergScanPlanState& shared_state,
                             IcebergScanPlanContext context);

  void LoadManifestList() override ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);
  void StartDataManifestScan(const std::vector<bool>& matching_manifests,
                             idx_t filter_count) override
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);
  void ReadDeleteManifests(std::span<const idx_t> manifest_indexes,
                           idx_t filter_count) override {
    store.ReadDeleteManifests(manifest_indexes, filter_count);
  }
  irs::TrackedVector<IcebergDeleteFileReference> GetDeleteFiles(
    std::span<const idx_t> manifest_indexes) override
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);
  bool TryGetNextBatch(IcebergDataViewCursor& cursor) override
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);
  void FinishScanTasks() override ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);
  void StartPrefetch() override ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock) {
    store.StartPrefetch();
  }
  void StopPrefetch() override ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock) {
    store.StopPrefetch();
  }
  bool DeleteFileAppliesToDataFile(
    const std::string& data_file_path,
    const IcebergFileIdentity& delete_file) const override {
    return true;
  }
  const irs::TrackedVector<IcebergManifestListEntry>& DataManifests() override
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);
  const irs::TrackedVector<IcebergManifestListEntry>& DeleteManifests() override
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);

  irs::TrackedVector<std::reference_wrapper<const IcebergManifestListEntry>>
  TransactionDataManifests() override ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);
  irs::TrackedVector<std::reference_wrapper<const IcebergManifestListEntry>>
  TransactionDeleteManifests() override
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(store.lock);

 private:
  IcebergManifestStore& store;
};

class ServerSideScanPlanProvider final : public IcebergScanPlanProvider {
 public:
  explicit ServerSideScanPlanProvider(IcebergServerSideScanPlan plan_p)
    : plan(std::move(plan_p)) {}

  void LoadManifestList() override {}
  void StartDataManifestScan(const std::vector<bool>& matching_manifests,
                             idx_t filter_count) override;
  void ReadDeleteManifests(std::span<const idx_t> manifest_indexes,
                           idx_t filter_count) override {}
  irs::TrackedVector<IcebergDeleteFileReference> GetDeleteFiles(
    std::span<const idx_t> manifest_indexes) override;
  bool TryGetNextBatch(IcebergDataViewCursor& cursor) override {
    return cursor.has_current_batch || read_state.TryReadBatch(cursor);
  }
  void FinishScanTasks() override {}
  bool DeleteFileAppliesToDataFile(
    const std::string& data_file_path,
    const IcebergFileIdentity& delete_file) const override;
  const irs::TrackedVector<IcebergManifestListEntry>& DataManifests() override {
    return plan.data_manifests;
  }
  const irs::TrackedVector<IcebergManifestListEntry>& DeleteManifests()
    override {
    return plan.delete_manifests;
  }

 private:
  //! Declared before parsed delete data so its manifest-entry references are
  //! destroyed first.
  IcebergServerSideScanPlan plan;
  ManifestEntryReadState read_state;
  bool data_manifest_scan_started = false;
};

}  // namespace duckdb
