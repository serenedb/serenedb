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

#include <absl/synchronization/mutex.h>

#include <set>
#include <span>

#include "iresearch/types/hash.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/remote/iceberg/deletes/equality.hpp"

namespace duckdb {

//! Stable Iceberg identity and physical probe type; reader-local column
//! positions are deliberately excluded.
struct ProbeColumn {
  int32_t field_id;
  LogicalType type;

  bool operator==(const ProbeColumn& other) const = default;
};

//! Identifies one reusable hash table by its exact delete-file set and
//! canonical key layout.
struct EqualityDeleteFastFilterKey {
  irs::TrackedVector<const IcebergEqualityDeleteFile*> delete_files;
  std::vector<ProbeColumn> columns;

  bool operator==(const EqualityDeleteFastFilterKey& other) const = default;
};

}  // namespace duckdb
namespace std {

template<>
struct hash<duckdb::EqualityDeleteFastFilterKey> {
  size_t operator()(const duckdb::EqualityDeleteFastFilterKey& key) const {
    duckdb::hash_t result = hash<size_t>()(key.delete_files.size());
    for (auto delete_file : key.delete_files) {
      result = duckdb::CombineHash(
        result,
        duckdb::Hash<uint64_t>(reinterpret_cast<uintptr_t>(delete_file)));
    }
    result = duckdb::CombineHash(result, hash<size_t>()(key.columns.size()));
    for (auto& column : key.columns) {
      result =
        duckdb::CombineHash(result, duckdb::Hash<int32_t>(column.field_id));
      result = duckdb::CombineHash(result, column.type.Hash());
    }
    return result;
  }
};

}  // namespace std
namespace duckdb {

class IcebergEqualityDeleteFastFilterCache;

//! A hash-table fast path for equality deletes. Unsupported layouts remain on
//! the upstream bound-expression path, so this never broadens the supported
//! type surface.
class IcebergEqualityDeleteFastFilter {
 public:
  //! Per-reader probe mappings plus a mask identifying delete files removed
  //! from the expression fallback.
  struct BuildResult {
    std::shared_ptr<IcebergEqualityDeleteFastFilter> filter;
    std::vector<bool> accelerated_files;
  };

  //! Removes matching rows from `sel` and returns the number of remaining rows.
  idx_t Filter(DataChunk& keys, SelectionVector& sel, idx_t count) const;

 private:
  friend class IcebergEqualityDeleteFastFilterCache;

  //! Immutable, shareable hash table for one canonical equality-field layout.
  struct Layout {
    std::vector<LogicalType> types;
    std::unique_ptr<GroupedAggregateHashTable> hash_table;
  };

  //! Reader-local column positions paired with a shared immutable layout.
  struct ProbeLayout {
    std::vector<idx_t> column_indices;
    std::shared_ptr<const Layout> layout;
  };

  //! Cached layout and a per-delete-file mask for files successfully inserted
  //! into it.
  struct LayoutBuildResult {
    std::shared_ptr<const Layout> layout;
    std::vector<bool> accelerated_files;
  };

  //! A reader may probe several layouts when applicable delete files use
  //! different equality fields.
  std::vector<ProbeLayout> layouts;
};

//! Query-local cache of reusable layout hash tables. Reader-specific mappings
//! are never cached here.
class IcebergEqualityDeleteFastFilterCache {
 public:
  IcebergEqualityDeleteFastFilter::BuildResult GetOrCreate(
    std::span<const std::reference_wrapper<const IcebergEqualityDeleteFile>>
      delete_files,
    const irs::containers::FlatHashMap<int32_t, idx_t>& field_indexes,
    std::span<const LogicalType> target_types,
    const std::set<int32_t>& local_field_ids, ClientContext& context,
    Allocator& allocator);

 private:
  //! One builder publishes each layout key; waiters share its result while
  //! unrelated layouts build concurrently.
  struct LayoutLoadState {
    absl::Mutex lock;
    bool complete = false;
    ErrorData error;
    std::string error_context;
    IcebergEqualityDeleteFastFilter::LayoutBuildResult result;
  };

  absl::Mutex lock;
  irs::TrackedFlatHashMap<EqualityDeleteFastFilterKey,
                          std::shared_ptr<LayoutLoadState>>
    layouts ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
