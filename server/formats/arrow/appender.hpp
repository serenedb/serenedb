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
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/to_arrow_schema.hpp"

namespace duckdb {

struct ArrowAppendData;

class ArrowTypeExtensionData;

//! The ArrowAppender class can be used to incrementally construct an arrow
//! array by appending data chunks into it
class ArrowAppender {
 public:
  ArrowAppender(std::vector<LogicalType> types_p, const idx_t initial_capacity,
                ClientProperties options,
                irs::containers::FlatHashMap<
                  idx_t, const std::shared_ptr<ArrowTypeExtensionData>>
                  extension_type_cast);
  ~ArrowAppender();

 public:
  //! Append a data chunk to the underlying arrow array
  void Append(DataChunk& input, idx_t from, idx_t to, idx_t input_size);
  //! Returns the underlying arrow array
  ArrowArray Finalize();
  idx_t RowCount() const;
  //! The bytes of each column's variable-size data, for an appender of the next
  //! batch to reserve
  std::vector<idx_t> AuxSizes() const;
  void ReserveAux(std::span<const idx_t> sizes);
  static void ReleaseArray(ArrowArray* array);
  static ArrowArray* FinalizeChild(
    const LogicalType& type, std::unique_ptr<ArrowAppendData> append_data_p);
  static std::unique_ptr<ArrowAppendData> InitializeChild(
    const LogicalType& type, const idx_t capacity, ClientProperties& options,
    const std::shared_ptr<ArrowTypeExtensionData>& extension_type = nullptr);
  static void AddChildren(ArrowAppendData& data, const idx_t count);

 private:
  //! The types of the chunks that will be appended in
  std::vector<LogicalType> types;
  //! The root arrow append data
  std::vector<std::unique_ptr<ArrowAppendData>> root_data;
  //! The total row count that has been appended
  idx_t row_count = 0;

  ClientProperties options;
};

}  // namespace duckdb
