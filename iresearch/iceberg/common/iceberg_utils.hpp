//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/iceberg_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <optional>

#include "iresearch/common/printer.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

struct IcebergResolvedMetadata {
	IcebergResolvedMetadata(std::string table_location_p, IcebergTableMetadata metadata_p)
	    : table_location(std::move(table_location_p)), metadata(std::move(metadata_p)) {
	}

	std::string table_location;
	IcebergTableMetadata metadata;
};

class IcebergUtils {
public:
	//! Downloads a file fully into a string
	static std::string FileToString(const std::string &path, FileSystem &fs);
	//! Downloads a gz file fully into a string
	static std::string GzFileToString(const std::string &path, FileSystem &fs);
	//! Somewhat hacky function that allows relative paths in iceberg tables to be resolved,
	//! used for the allow_moved_paths debug option which allows us to test with iceberg tables that
	//! were moved without their paths updated
	static std::string GetFullPath(std::string_view iceberg_path, std::string_view recorded_location,
	                               std::string_view recorded_path);
	//! The name if the input is "catalog.schema.name", nothing if it is something else, such as a path
	static std::optional<QualifiedName> ParseFullName(const std::string &input);
	static std::string GetStorageLocation(CatalogEntryRetriever &retriever, const std::string &input);
	static IcebergResolvedMetadata ResolveTableMetadata(CatalogEntryRetriever &retriever, const std::string &input,
	                                                    const IcebergOptions &options);
	static optional_ptr<CatalogEntry> GetTableEntry(CatalogEntryRetriever &retriever, std::string &input_string,
	                                                AclMode use = AclMode::NoRights);
	static IcebergTableSchemaVersion &RequireIcebergTable(CatalogEntry &entry, const TableFunctionBindInput &input);
	static optional_ptr<SchemaCatalogEntry> GetSchemaEntry(CatalogEntryRetriever &retriever, std::string &input_string,
	                                                       AclMode use = AclMode::NoRights);
	static idx_t CountOccurrences(const std::string &input, const std::string &to_find);
	static CopyFunctionCatalogEntry &GetCopyFunction(ClientContext &context, const Identifier &name);
	static idx_t ParseByteSizeOptionallyFormatted(const std::string &input);
	static int64_t AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes);
	static timestamp_ms_t GetTransactionStartTimeMS(ClientContext &context);
};

} // namespace duckdb
