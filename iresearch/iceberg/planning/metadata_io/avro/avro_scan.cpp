#include "iresearch/iceberg/planning/metadata_io/avro/avro_scan.hpp"

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/main/database.hpp"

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

AvroScan::AvroScan(const std::string &path, ClientContext &context, std::shared_ptr<IcebergAvroScanInfo> avro_scan_info)
    : context(context), scan_info(avro_scan_info) {
	auto avro_scan_entry =
	    Catalog::GetBuiltinEntry<TableFunctionCatalogEntry>(DatabaseInstance::GetDatabase(context), "read_avro");
	if (!avro_scan_entry) {
		throw InvalidInputException("Function with name \"read_avro\" not found!");
	}
	avro_scan = *avro_scan_entry->functions.functions[0];

	std::vector<Value> children;
	children.reserve(1);
	children.push_back(Value(path));
	named_argument_map_t named_params;
	std::vector<LogicalType> input_types;
	std::vector<Identifier> input_names;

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

	irs::containers::ReserveMore(column_ids, return_types.size());
	for (idx_t i = 0; i < return_types.size(); i++) {
		column_ids.push_back(i);
	}

	TableFunctionInitInput input(bind_data.get(), column_ids, std::vector<idx_t>(), nullptr);
	global_state = avro_scan->init_global(context, input);
}

std::unique_ptr<AvroScan> AvroScan::ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
                                            std::vector<IcebergManifestListEntry> &manifest_files,
                                            const IcebergOptions &options, FileSystem &fs, const std::string &iceberg_path,
                                            const IcebergTableMetadata &metadata, ClientContext &context,
                                            optional_ptr<ManifestEntryReadState> read_state,
                                            std::vector<idx_t> manifest_indexes) {
	D_ASSERT(!manifest_files.empty());
	auto avro_scan_info = std::make_shared<IcebergManifestFileScanInfo>(
	    metadata, snapshot_info, manifest_files, options, fs, iceberg_path, read_state, std::move(manifest_indexes));
	return std::make_unique<AvroScan>("placeholder", context, std::move(avro_scan_info));
}

std::unique_ptr<AvroScan> AvroScan::ScanManifestList(const IcebergSnapshotScanInfo &snapshot_info,
                                                const IcebergTableMetadata &metadata, ClientContext &context,
                                                const std::string &path, std::vector<IcebergManifestListEntry> &result) {
	auto avro_scan_info = std::make_shared<IcebergManifestListScanInfo>(metadata, snapshot_info, result);
	return std::make_unique<AvroScan>(path, context, std::move(avro_scan_info));
}

void AvroScan::InitializeChunk(DataChunk &chunk) const {
	chunk.Initialize(context, return_types, STANDARD_VECTOR_SIZE);
}

const std::vector<column_t> &AvroScan::GetColumnIds() const {
	return column_ids;
}

idx_t AvroScan::IcebergVersion() const {
	return scan_info->IcebergVersion();
}

} // namespace duckdb
