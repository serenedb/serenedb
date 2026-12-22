#pragma once

#include "iresearch/vector/vector.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/types/column_index.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/catalog/entry/table_function.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/execution/context.hpp"
#include "server/execution/thread_context.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/parser/expression/constant.hpp"

#include "server/remote/iceberg/planning/metadata_io/avro_multi_file_list.hpp"
#include "server/remote/iceberg/planning/manifest_read_state.hpp"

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
	                                         const IcebergOptions &options, FileSystem &fs, const std::string &iceberg_path,
	                                         const IcebergTableMetadata &metadata, ClientContext &context,
	                                         optional_ptr<ManifestEntryReadState> read_state = nullptr,
	                                         std::vector<idx_t> manifest_indexes = {});

public:
	void InitializeChunk(DataChunk &chunk) const;
	const std::vector<column_t> &GetColumnIds() const;
	idx_t IcebergVersion() const;

public:
	std::string path;
	optional_ptr<const TableFunction> avro_scan;
	ClientContext &context;
	std::unique_ptr<FunctionData> bind_data;
	std::unique_ptr<GlobalTableFunctionState> global_state;
	std::vector<LogicalType> return_types;
	std::vector<Identifier> return_names;
	std::vector<column_t> column_ids;

	std::shared_ptr<IcebergAvroScanInfo> scan_info;
	bool finished = false;
};

} // namespace duckdb
