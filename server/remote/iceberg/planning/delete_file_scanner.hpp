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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/sync/blocking_once.hpp"
#include "server/remote/iceberg/deletes/data.hpp"
#include "server/remote/iceberg/deletes/equality.hpp"
#include "server/remote/iceberg/deletes/file.hpp"

namespace duckdb {

using position_delete_map_t =
  irs::TrackedFlatHashMap<std::string, std::shared_ptr<IcebergDeleteData>>;

struct IcebergDeletePlan {
  //! Equality-delete values are materialized separately from positional
  //! deletes, which become a DeleteFilter.
  irs::TrackedVector<std::reference_wrapper<const IcebergEqualityDeleteFile>>
    equality_deletes;
  std::unique_ptr<DeleteFilter> positional_deletes;
};

//! Only execution dependencies: no manifest discovery, filtering, or scan-plan
//! provider.
struct IcebergDeleteExecutionContext {
  ClientContext& context;
  FileSystem& fs;
  const IcebergTableMetadata& metadata;
};

struct IcebergDeleteFileBatch;

//! Execution state for one delete file. This deliberately lives outside scan
//! planning: it caches the result of reading the selected delete descriptor.
//! Contents are immutable once the batch is read.
struct IcebergDeleteFileLoad {
  IcebergDeleteFile file;
  IcebergDeleteFileBatch& batch;
  std::unique_ptr<IcebergEqualityDeleteFile> equality_delete;
  position_delete_map_t positional_deletes;
};

//! Delete files that one thread reads together
struct IcebergDeleteFileBatch {
  irs::BlockingOnce attempt;
  irs::TrackedVector<std::reference_wrapper<IcebergDeleteFileLoad>> files;
};

//! Materialized delete contents and synchronization for executing planned
//! tasks. The scan planner only selects descriptors; this state reads and
//! caches them.
class IcebergDeleteExecutionState {
 public:
  IcebergDeletePlan ProcessDeletes(
    const IcebergDeleteExecutionContext& context,
    const std::string& data_file_path,
    std::span<const IcebergDeleteFile> descriptors);
  std::shared_ptr<IcebergDeleteData> GetExistingPositionalDeleteData(
    std::string_view file_path) const;

 private:
  mutable absl::Mutex lock;
  //! Assembled task results retained for DELETE/UPDATE, never used to filter
  //! another task.
  position_delete_map_t positional_delete_data;
  //! File identities select buckets; complete descriptors retain scan
  //! semantics.
  irs::TrackedFlatHashMap<
    IcebergFileIdentity,
    irs::TrackedVector<std::unique_ptr<IcebergDeleteFileLoad>>>
    descriptor_loads;
  std::vector<std::unique_ptr<IcebergDeleteFileBatch>> batches;
};

}  // namespace duckdb
