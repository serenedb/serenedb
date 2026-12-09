#include "iresearch/iceberg/planning/metadata_io/avro/avro_scan.hpp"

#include "iresearch/main/extension_helper.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/main/database.hpp"

#include "iresearch/iceberg/iceberg_extension.hpp"
#include "iresearch/iceberg/planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"
#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_reader.hpp"
#include "iresearch/iceberg/planning/metadata_io/avro/iceberg_avro_multi_file_list.hpp"

namespace duckdb {

namespace {

struct ManifestFileVirtualColumn {
	column_t id;
	const char *name;
	LogicalType type;
};

} // namespace

AvroScan::AvroScan(const string &path, ClientContext &context, shared_ptr<IcebergAvroScanInfo> avro_scan_info)
    : context(context), scan_info(avro_scan_info) {
	auto avro_scan_entry =
	    Catalog::GetBuiltinEntry<TableFunctionCatalogEntry>(DatabaseInstance::GetDatabase(context), "read_avro");
	if (!avro_scan_entry) {
		throw InvalidInputException("Function with name \"read_avro\" not found!");
	}
	avro_scan = *avro_scan_entry->functions.functions[0];

	vector<Value> children;
	children.reserve(1);
	children.push_back(Value(path));
	named_argument_map_t named_params;
	vector<LogicalType> input_types;
	vector<Identifier> input_names;

	const bool is_manifest_list = avro_scan_info->type == AvroScanInfoType::MANIFEST_LIST;

	TableFunctionRef empty;
	TableFunction dummy_table_function;
	dummy_table_function.name = Identifier(is_manifest_list ? "IcebergManifestList" : "IcebergManifest");
	dummy_table_function.get_multi_file_reader = IcebergAvroMultiFileReader::CreateInstance;
	dummy_table_function.function_info = avro_scan_info;
	BoundTableFunction bound_table_function(dummy_table_function);

	TableFunctionBindInput bind_input(children, named_params, input_types, input_names, nullptr, nullptr,
	                                  bound_table_function, empty);
	bind_data = avro_scan->bind(context, bind_input, return_types, return_names);

	for (idx_t i = 0; i < return_types.size(); i++) {
		column_ids.push_back(i);
	}

	TableFunctionInitInput input(bind_data.get(), column_ids, vector<idx_t>(), nullptr);
	global_state = avro_scan->init_global(context, input);
}

unique_ptr<AvroScan> AvroScan::ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
                                            vector<IcebergManifestListEntry> &manifest_files,
                                            const IcebergOptions &options, FileSystem &fs, const string &iceberg_path,
                                            const IcebergTableMetadata &metadata, ClientContext &context,
                                            optional_ptr<ManifestEntryReadState> read_state,
                                            vector<idx_t> manifest_indexes) {
	D_ASSERT(!manifest_files.empty());
	auto avro_scan_info = make_shared_ptr<IcebergManifestFileScanInfo>(
	    metadata, snapshot_info, manifest_files, options, fs, iceberg_path, read_state, std::move(manifest_indexes));
	return make_uniq<AvroScan>("placeholder", context, std::move(avro_scan_info));
}

unique_ptr<AvroScan> AvroScan::ScanManifestList(const IcebergSnapshotScanInfo &snapshot_info,
                                                const IcebergTableMetadata &metadata, ClientContext &context,
                                                const string &path, vector<IcebergManifestListEntry> &result) {
	auto avro_scan_info = make_shared_ptr<IcebergManifestListScanInfo>(metadata, snapshot_info, result);
	return make_uniq<AvroScan>(path, context, std::move(avro_scan_info));
}

void AvroScan::InitializeChunk(DataChunk &chunk) const {
	chunk.Initialize(context, return_types, STANDARD_VECTOR_SIZE);
}

bool AvroScan::Finished() const {
	return finished;
}

const vector<column_t> &AvroScan::GetColumnIds() const {
	return column_ids;
}

idx_t AvroScan::IcebergVersion() const {
	return scan_info->IcebergVersion();
}

} // namespace duckdb
