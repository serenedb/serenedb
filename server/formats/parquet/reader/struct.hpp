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
#include "server/formats/parquet/reader/group.hpp"
#include "server/formats/parquet/reader/templated.hpp"

namespace duckdb {

class StructColumnReader : public GroupColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::STRUCT;

 public:
  StructColumnReader(
    const ParquetReader& reader, const ParquetColumnSchema& schema,
    std::vector<std::unique_ptr<ColumnReader>> child_readers_p);

  idx_t Read(ColumnReaderInput& input, Vector& result) override;
};

}  // namespace duckdb
