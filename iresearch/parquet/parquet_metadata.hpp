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

#include "iresearch/function/function_set.hpp"
#include "iresearch/parquet/parquet_reader.hpp"

namespace duckdb {

class ParquetMetaDataFunction : public TableFunction {
 public:
  ParquetMetaDataFunction();
};

class ParquetSchemaFunction : public TableFunction {
 public:
  ParquetSchemaFunction();
};

class ParquetKeyValueMetadataFunction : public TableFunction {
 public:
  ParquetKeyValueMetadataFunction();
};

class ParquetFileMetadataFunction : public TableFunction {
 public:
  ParquetFileMetadataFunction();
};

class ParquetBloomProbeFunction : public TableFunction {
 public:
  ParquetBloomProbeFunction();
};

class ParquetFullMetadataFunction : public TableFunction {
 public:
  ParquetFullMetadataFunction();
};

}  // namespace duckdb
