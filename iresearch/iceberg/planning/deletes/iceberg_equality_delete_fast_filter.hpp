////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <set>
#include <span>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/iceberg/core/deletes/iceberg_equality_delete.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

//! Stable Iceberg identity and physical probe type; reader-local column
//! positions are deliberately excluded.
struct ProbeColumn {
  int32_t field_id;
  LogicalType type;

  bool operator==(const ProbeColumn& other) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const ProbeColumn& value) {
    return H::combine(std::move(state), value.field_id, value.type);
  }
};

//! Identifies one reusable hash table by its exact delete-file set and
//! canonical key layout.
struct EqualityDeleteFastFilterKey {
  std::vector<const IcebergEqualityDeleteFile*> delete_files;
  std::vector<ProbeColumn> columns;

  bool operator==(const EqualityDeleteFastFilterKey& other) const = default;
  template<typename H>
  friend H AbslHashValue(H state, const EqualityDeleteFastFilterKey& value) {
    return H::combine(std::move(state), value.delete_files, value.columns);
  }
};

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
  irs::containers::FlatHashMap<EqualityDeleteFastFilterKey,
                               std::shared_ptr<LayoutLoadState>>
    layouts ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
