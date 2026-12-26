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

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_list.hpp"

namespace duckdb {

class AvroScan;

class BaseManifestReader {
 public:
  BaseManifestReader(const AvroScan& scan);
  virtual ~BaseManifestReader();

 public:
  bool Finished() const;

 protected:
  void ScanInternal();

 private:
  void InitializeInternal();

 protected:
  const AvroScan& scan;
  DataChunk chunk;
  std::unique_ptr<LocalTableFunctionState> local_state;
  const idx_t iceberg_version;
  idx_t offset = 0;
  bool initialized = false;
  bool finished = false;
};

}  // namespace duckdb
