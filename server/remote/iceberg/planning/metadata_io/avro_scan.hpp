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

#include "iresearch/types/column_index.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/remote/iceberg/file_scan.hpp"
#include "server/remote/iceberg/planning/manifest_read_state.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_list.hpp"

namespace duckdb {

class AvroScan {
 public:
  AvroScan(std::string path, ClientContext& context,
           std::shared_ptr<IcebergAvroScanInfo> avro_scan_info);

 public:
  static std::unique_ptr<AvroScan> ScanManifestList(
    const IcebergSnapshotScanInfo& snapshot_info,
    const IcebergTableMetadata& metadata, ClientContext& context,
    std::string path, std::vector<IcebergManifestListEntry>& result);
  static std::unique_ptr<AvroScan> ScanManifest(
    const IcebergSnapshotScanInfo& snapshot_info,
    std::vector<IcebergManifestListEntry>& manifest_files,
    const IcebergOptions& options, const std::string& iceberg_path,
    const IcebergTableMetadata& metadata, ClientContext& context,
    optional_ptr<ManifestEntryReadState> read_state = nullptr,
    std::vector<idx_t> manifest_indexes = {});

 public:
  void ReadAll() const;

 public:
  ClientContext& context;
  std::shared_ptr<IcebergAvroScanInfo> scan_info;
  IcebergFileScan files;
  std::unique_ptr<GlobalTableFunctionState> global_state;
  std::vector<column_t> column_ids;
};

class AvroScanReader {
 public:
  explicit AvroScanReader(const AvroScan& scan) : _scan{scan} {}

  bool Finished() const { return _finished; }
  void Read();

 private:
  void Initialize();
  void AddEntries(IcebergManifestFileScanInfo& scan_info);

  const AvroScan& _scan;
  DataChunk _chunk;
  std::unique_ptr<LocalTableFunctionState> _local_state;
  optional_idx _batch;
  bool _initialized = false;
  bool _finished = false;
};

}  // namespace duckdb
