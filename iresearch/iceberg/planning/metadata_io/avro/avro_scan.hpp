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

#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"

#include "iresearch/iceberg/common/iceberg_file_scan.hpp"
#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_list.hpp"
#include "iresearch/iceberg/planning/iceberg_manifest_read_state.hpp"

namespace duckdb {

class BaseManifestReader;

class AvroScan {
public:
	AvroScan(const std::string &path, ClientContext &context, std::shared_ptr<IcebergAvroScanInfo> avro_scan_info);

public:
	static std::unique_ptr<AvroScan> ScanManifestList(const IcebergSnapshotScanInfo &snapshot_info,
	                                             const IcebergTableMetadata &metadata, ClientContext &context,
	                                             const std::string &path, std::vector<IcebergManifestListEntry> &result);
	static std::unique_ptr<AvroScan> ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
	                                         std::vector<IcebergManifestListEntry> &manifest_files,
	                                         const IcebergOptions &options, const std::string &iceberg_path,
	                                         const IcebergTableMetadata &metadata, ClientContext &context,
	                                         optional_ptr<ManifestEntryReadState> read_state = nullptr,
	                                         std::vector<idx_t> manifest_indexes = {});

public:
	void InitializeChunk(DataChunk &chunk) const;
	const std::vector<column_t> &GetColumnIds() const;
	idx_t IcebergVersion() const;

public:
	ClientContext &context;
	std::shared_ptr<IcebergAvroScanInfo> scan_info;
	IcebergFileScan files;
	std::unique_ptr<GlobalTableFunctionState> global_state;
	std::vector<column_t> column_ids;
};

} // namespace duckdb
