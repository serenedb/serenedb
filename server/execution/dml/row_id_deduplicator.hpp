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

#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/vector/data_chunk.hpp"

namespace duckdb {

class ClientContext;
class GroupedAggregateHashTable;

//! Registers row IDs across chunks. The caller owns locking and decides whether
//! duplicates are kept or rejected.
class RowIdDeduplicator {
 public:
  RowIdDeduplicator(ClientContext& context,
                    std::vector<LogicalType> row_id_types);
  ~RowIdDeduplicator();

  //! Registers the trailing row-ID columns in input, starting at row_id_start.
  idx_t Register(DataChunk& input, idx_t row_id_start,
                 optional_ptr<SelectionVector> sel = nullptr);

 private:
  idx_t Register(DataChunk& row_ids, optional_ptr<SelectionVector> sel);

 private:
  std::vector<LogicalType> row_id_types;
  std::unique_ptr<GroupedAggregateHashTable> hash_table;
  Vector addresses;
  SelectionVector new_groups;
  DataChunk row_id_chunk;
};

//! The row ids a statement's threads register; a table whose row ids allow it
//! provides a cheaper one.
class RowIdSet {
 public:
  virtual ~RowIdSet() = default;

  //! Registers the trailing row-ID columns of input, starting at row_id_start,
  //! and returns how many were new. May slice input to the new rows.
  virtual idx_t Register(DataChunk& input, idx_t row_id_start) = 0;
};

//! A RowIdDeduplicator under a lock: works for any row-ID layout.
class LockedRowIdSet final : public RowIdSet {
 public:
  LockedRowIdSet(ClientContext& context, std::vector<LogicalType> row_id_types)
    : rows(context, std::move(row_id_types)) {}

  idx_t Register(DataChunk& input, idx_t row_id_start) final;

 private:
  absl::Mutex lock;
  RowIdDeduplicator rows;
};

}  // namespace duckdb
