//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/iceberg_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/printer.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

struct IcebergResolvedMetadata {
	IcebergResolvedMetadata(string table_location_p, IcebergTableMetadata metadata_p)
	    : table_location(std::move(table_location_p)), metadata(std::move(metadata_p)) {
	}

	string table_location;
	IcebergTableMetadata metadata;
};

class IcebergUtils {
public:
	//! Downloads a file fully into a string
	static string FileToString(const string &path, FileSystem &fs);
	//! Downloads a gz file fully into a string
	static string GzFileToString(const string &path, FileSystem &fs);
	//! Somewhat hacky function that allows relative paths in iceberg tables to be resolved,
	//! used for the allow_moved_paths debug option which allows us to test with iceberg tables that
	//! were moved without their paths updated
	static string GetFullPath(const string &iceberg_path, const string &relative_file_path, FileSystem &fs);
	static string GetStorageLocation(CatalogEntryRetriever &retriever, const string &input);
	static IcebergResolvedMetadata ResolveTableMetadata(CatalogEntryRetriever &retriever, const string &input,
	                                                    const IcebergOptions &options);
	static optional_ptr<CatalogEntry> GetTableEntry(CatalogEntryRetriever &retriever, string &input_string,
	                                                AclMode use = AclMode::NoRights);
	static optional_ptr<SchemaCatalogEntry> GetSchemaEntry(CatalogEntryRetriever &retriever, string &input_string,
	                                                       AclMode use = AclMode::NoRights);
	static idx_t CountOccurrences(const string &input, const string &to_find);
	static CopyFunctionCatalogEntry &GetCopyFunction(ClientContext &context, const Identifier &name);
	static idx_t ParseByteSizeOptionallyFormatted(const string &input);
	static int64_t AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes);
	static timestamp_ms_t GetTransactionStartTimeMS(ClientContext &context);
};

} // namespace duckdb
