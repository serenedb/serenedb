#include "iresearch/iceberg/planning/metadata_io/deletes/iceberg_deletes_file_reader.hpp"

#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/database.hpp"

#include "iresearch/iceberg/function/iceberg_functions.hpp"

namespace duckdb {

static void IcebergDeletesScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                                        const BoundTableFunction &function) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("IcebergDeletesScan serialization not implemented"));
}
static std::unique_ptr<FunctionData> IcebergDeletesScanDeserialize(Deserializer &deserializer,
                                                              BoundTableFunction &function) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("IcebergDeletesScan deserialization not implemented"));
}

TableFunctionSet IcebergFunctions::GetIcebergDeletesScanFunction(ClientContext &context) {
	// The iceberg_scan function is constructed by grabbing the parquet scan from the Catalog, then injecting the
	// IcebergMultiFileReader into it to create a Iceberg-based multi file read
	//! FIXME: delete files could also be made without row_ids,
	//! in which case we need to rely on the `'schema.column-mapping.default'` property just like data files do.
	auto parquet_scan =
	    Catalog::GetBuiltinEntry<TableFunctionCatalogEntry>(DatabaseInstance::GetDatabase(context), "parquet_scan");
	if (!parquet_scan) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Function with name \"parquet_scan\" not found!"));
	}
	auto parquet_scan_copy = parquet_scan->functions;

	parquet_scan_copy.ApplyToFunctions([](TableFunction &function) {
		// Register the MultiFileReader as the driver for reads
		function.get_multi_file_reader = IcebergDeleteFileReader::CreateInstance;
		function.late_materialization = false;

		// Unset all of these: they are either broken, very inefficient.
		// TODO: implement/fix these
		function.serialize = IcebergDeletesScanSerialize;
		function.deserialize = IcebergDeletesScanDeserialize;

		function.statistics = nullptr;
		function.table_scan_progress = nullptr;
		function.get_bind_info = nullptr;

		// Schema param is just confusing here, so the options are rebuilt without it
		auto &signature = function.GetSignature();
		signature.ExtendTypedKwargs([](TypedKwargs &options) {
			TypedKwargs without_schema;
			for (auto &option : options.GetOptions()) {
				if (option.name == "schema") {
					continue;
				}
				without_schema.Add(option.name, option.type);
				for (auto &alias : option.aliases) {
					without_schema.Alias(alias);
				}
			}
			options = std::move(without_schema);
		});
		function.SetName("iceberg_deletes_scan");
	});

	parquet_scan_copy.SetName("iceberg_deletes_scan");
	return parquet_scan_copy;
}

IcebergDeleteFileReader::IcebergDeleteFileReader(std::shared_ptr<TableFunctionInfo> function_info)
    : function_info(function_info) {
}

std::unique_ptr<MultiFileReader> IcebergDeleteFileReader::CreateInstance(const BoundTableFunction &table) {
	return std::make_unique<IcebergDeleteFileReader>(table.function_info);
}

std::shared_ptr<MultiFileList> IcebergDeleteFileReader::CreateFileList(ClientContext &context, const std::vector<std::string> &paths,
                                                                  const FileGlobInput &glob_input) {
	if (!function_info) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("IcebergDeleteFileReader must be called with function info"));
	}
	auto &iceberg_delete_function_info = function_info->Cast<IcebergDeleteScanInfo>();
	if (paths.size() != iceberg_delete_function_info.file_infos.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Iceberg delete scan received ", paths.size(), " paths but ",
		                        iceberg_delete_function_info.file_infos.size(), " open-file entries"));
	}
	auto open_files = iceberg_delete_function_info.file_infos;
	auto res = std::make_unique<SimpleMultiFileList>(std::move(open_files));
	return std::move(res);
}

bool IcebergDeleteFileReader::Bind(MultiFileOptions &options, MultiFileList &files, std::vector<LogicalType> &return_types,
                                   std::vector<Identifier> &names, MultiFileReaderBindData &bind_data) {
	if (!function_info) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("IcebergDeleteFileReader must be called with function info"));
	}
	auto &scan_info = function_info->Cast<IcebergDeleteScanInfo>();
	if (scan_info.schema.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Iceberg delete scan requires a global schema"));
	}

	for (auto &column : scan_info.schema) {
		return_types.push_back(column.type);
		names.push_back(column.name);
	}
	bind_data.schema = scan_info.schema;
	bind_data.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
	return true;
}

} // namespace duckdb
