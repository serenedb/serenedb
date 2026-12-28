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

#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"

namespace duckdb {

template<typename PARQUET_PHYSICAL_TYPE, typename DUCKDB_PHYSICAL_TYPE,
         DUCKDB_PHYSICAL_TYPE (*FUNC)(const PARQUET_PHYSICAL_TYPE& input)>
class CallbackColumnReader
  : public TemplatedColumnReader<
      DUCKDB_PHYSICAL_TYPE,
      CallbackParquetValueConversion<PARQUET_PHYSICAL_TYPE,
                                     DUCKDB_PHYSICAL_TYPE, FUNC>> {
  using BaseType =
    TemplatedColumnReader<DUCKDB_PHYSICAL_TYPE,
                          CallbackParquetValueConversion<
                            PARQUET_PHYSICAL_TYPE, DUCKDB_PHYSICAL_TYPE, FUNC>>;

 public:
  static constexpr const PhysicalType TYPE = PhysicalType::INVALID;

 public:
  CallbackColumnReader(const ParquetReader& reader,
                       const ParquetColumnSchema& schema)
    : TemplatedColumnReader<
        DUCKDB_PHYSICAL_TYPE,
        CallbackParquetValueConversion<PARQUET_PHYSICAL_TYPE,
                                       DUCKDB_PHYSICAL_TYPE, FUNC>>(reader,
                                                                    schema) {}

 protected:
  void Dictionary(std::shared_ptr<ResizeableBuffer> dictionary_data,
                  idx_t num_entries) {
    BaseType::AllocateDict(num_entries * sizeof(DUCKDB_PHYSICAL_TYPE));
    auto dict_ptr = (DUCKDB_PHYSICAL_TYPE*)this->dict->ptr;
    for (idx_t i = 0; i < num_entries; i++) {
      dict_ptr[i] = FUNC(dictionary_data->read<PARQUET_PHYSICAL_TYPE>());
    }
  }
};

}  // namespace duckdb
