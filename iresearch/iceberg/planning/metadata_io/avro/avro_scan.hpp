#pragma once

#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"

#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_list.hpp"
#include "iresearch/iceberg/planning/iceberg_manifest_read_state.hpp"

namespace duckdb {

class BaseManifestReader;

class AvroScan {
public:
	AvroScan(const string &path, ClientContext &context, shared_ptr<IcebergAvroScanInfo> avro_scan_info);

public:
	static unique_ptr<AvroScan> ScanManifestList(const IcebergSnapshotScanInfo &snapshot_info,
	                                             const IcebergTableMetadata &metadata, ClientContext &context,
	                                             const string &path, vector<IcebergManifestListEntry> &result);
	static unique_ptr<AvroScan> ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
	                                         vector<IcebergManifestListEntry> &manifest_files,
	                                         const IcebergOptions &options, FileSystem &fs, const string &iceberg_path,
	                                         const IcebergTableMetadata &metadata, ClientContext &context,
	                                         optional_ptr<ManifestEntryReadState> read_state = nullptr,
	                                         vector<idx_t> manifest_indexes = {});

public:
	void InitializeChunk(DataChunk &chunk) const;
	bool Finished() const;
	const vector<column_t> &GetColumnIds() const;
	idx_t IcebergVersion() const;

public:
	string path;
	optional_ptr<const TableFunction> avro_scan;
	ClientContext &context;
	unique_ptr<FunctionData> bind_data;
	unique_ptr<GlobalTableFunctionState> global_state;
	vector<LogicalType> return_types;
	vector<Identifier> return_names;
	vector<column_t> column_ids;

	shared_ptr<IcebergAvroScanInfo> scan_info;
	bool finished = false;
};

} // namespace duckdb
