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

#include "server/execution/collection/column_data_scan_states.hpp"

namespace duckdb {

class ColumnDataCollection;

class ColumnDataChunkIterationHelper {
 public:
  ColumnDataChunkIterationHelper(const ColumnDataCollection& collection_p,
                                 std::vector<column_t> column_ids_p)
    : collection(collection_p), column_ids(std::move(column_ids_p)) {}

 private:
  const ColumnDataCollection& collection;
  std::vector<column_t> column_ids;

 private:
  class ColumnDataChunkIterator;

  class ColumnDataChunkIterator {
   public:
    ColumnDataChunkIterator(
      optional_ptr<const ColumnDataCollection> collection_p,
      std::vector<column_t> column_ids);
    //! enable move constructor
    ColumnDataChunkIterator(ColumnDataChunkIterator&& other) noexcept;

    optional_ptr<const ColumnDataCollection> collection;
    ColumnDataScanState scan_state;
    std::unique_ptr<DataChunk> scan_chunk;
    idx_t row_index{0};

   public:
    void Next();

    ColumnDataChunkIterator& operator++();
    bool operator==(const ColumnDataChunkIterator& other) const {
      return collection == other.collection && row_index == other.row_index;
    }
    DataChunk& operator*() const { return *scan_chunk; }
  };

 public:
  ColumnDataChunkIterator begin() {  // NOLINT: match stl API
    return ColumnDataChunkIterator(&collection, column_ids);
  }
  ColumnDataChunkIterator end() {  // NOLINT: match stl API
    return ColumnDataChunkIterator(nullptr, std::vector<column_t>());
  }
};

}  // namespace duckdb
