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

#include "server/formats/multi_file/data.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_list.hpp"

namespace duckdb {

class AvroScan;

class BaseManifestReader {
 public:
  BaseManifestReader(const AvroScan& scan);
  virtual ~BaseManifestReader() = default;

 public:
  bool Finished() const { return initialized && finished; }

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
