#include "iresearch/common/path.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"

#include "iresearch/duckdb.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/gzip_file_system.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/common/operator/add.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <optional>
#include <string_view>
#include <vector>

namespace duckdb {

int64_t IcebergUtils::AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes) {
	if (file_size_in_bytes < 0) {
		throw InvalidConfigurationException("Iceberg content file has negative 'file_size_in_bytes': %lld",
		                                    file_size_in_bytes);
	}
	int64_t updated;
	if (!TryAddOperator::Operation(total, file_size_in_bytes, updated)) {
		throw InvalidConfigurationException("Iceberg content file sizes exceed the supported BIGINT range");
	}
	return updated;
}

timestamp_ms_t IcebergUtils::GetTransactionStartTimeMS(ClientContext &context) {
	auto &meta_transaction = MetaTransaction::Get(context);
	auto transaction_start = meta_transaction.GetCurrentTransactionStartTimestamp();
	return timestamp_ms_t(Timestamp::GetEpochMs(transaction_start));
}

idx_t IcebergUtils::ParseByteSizeOptionallyFormatted(const std::string &input) {
	idx_t result;
	auto error = StringUtil::TryParseFormattedBytes(input, result);
	if (error.empty()) {
		return result;
	}

	int64_t parsed = 0;
	if (fast_float::from_chars_advanced(input.data(), input.data() + input.size(), parsed,
	                                    fast_float::parse_options {fast_float::chars_format::allow_leading_plus |
	                                                               fast_float::chars_format::skip_white_space})
	        .ec != std::errc {}) {
		throw InvalidConfigurationException("Invalid format for 'write.target-file-size-bytes' (%s), error: %s", input,
		                                    error);
	}
	return parsed;
}

CopyFunctionCatalogEntry &IcebergUtils::GetCopyFunction(ClientContext &context, const Identifier &name) {
	D_ASSERT(!name.empty());
	auto entry = Catalog::GetBuiltinEntry<CopyFunctionCatalogEntry>(context, name, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		throw NotImplementedException("Writing \"%s\" files is not supported", name.GetIdentifierName());
	}
	return *entry;
}

idx_t IcebergUtils::CountOccurrences(const std::string &input, const std::string &to_find) {
	size_t pos = input.find(to_find);
	idx_t count = 0;
	while (pos != std::string::npos) {
		pos = input.find(to_find, pos + to_find.length()); // move past current match
		count++;
	}
	return count;
}

std::string IcebergUtils::FileToString(const std::string &path, FileSystem &fs) {
	// This function is used to read table metadata files (e.g., metadata.json).
	//
	// We intentionally avoid calling GetFileSize() to pre-allocate the result buffer because
	// GetFileSize() triggers a HEAD request on object stores (S3, GCS, etc.), adding an extra
	// round trip on the critical path of queries.
	//
	// Table metadata is typically small (a few KB) and there is only one per query, so
	// progressively reallocating the result string has minimal cost compared to the latency
	// of an additional network request.
	//
	// We read directly into the result string's buffer to avoid an intermediate copy,
	// growing the buffer 2x when space runs out (amortized O(1) per byte).
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	std::string result;
	idx_t capacity = 32768;
	idx_t size = 0;
	result.resize(capacity);

	while (true) {
		if (size == capacity) {
			capacity *= 2;
			result.resize(capacity);
		}
		auto bytes_read = handle->Read(&result[size], capacity - size);
		if (bytes_read == 0) {
			break;
		}
		size += bytes_read;
	}
	result.resize(size);
	return result;
}

static std::string ExtractIcebergScanPath(const std::string &sql) {
	auto lower_sql = absl::AsciiStrToLower(sql);
	auto start = lower_sql.find("iceberg_scan('");
	if (start == std::string::npos) {
		throw InvalidInputException("Could not find ICEBERG_SCAN in referenced view");
	}
	start += 14;
	auto end = sql.find("\'", start);
	if (end == std::string::npos) {
		throw InvalidInputException("Could not find end of the ICEBERG_SCAN in referenced view");
	}
	return sql.substr(start, end - start);
}

static bool HasEmptyPart(const std::vector<Identifier> &name) {
	return absl::c_any_of(name, [](const Identifier &part) { return part.empty(); });
}

static std::vector<Identifier> ParseEntryName(const std::string &input_string, const char *kind) {
	auto qualified_name = QualifiedName::ParseComponents(input_string);
	if (qualified_name.empty() || HasEmptyPart(qualified_name)) {
		throw InvalidInputException("Invalid %s name '%s': empty identifier", kind, input_string);
	}
	return qualified_name;
}

std::optional<QualifiedName> IcebergUtils::ParseFullName(const std::string &input) {
	const auto parts = QualifiedName::ParseComponents(input);
	if (parts.size() != 3 || HasEmptyPart(parts)) {
		return std::nullopt;
	}
	return QualifiedName(parts[0], parts[1], parts[2]);
}

optional_ptr<CatalogEntry> IcebergUtils::GetTableEntry(CatalogEntryRetriever &retriever, std::string &input_string,
                                                       AclMode use) {
	auto &context = retriever.GetContext();
	auto qualified_name = ParseEntryName(input_string, "table");
	auto default_db = DatabaseManager::GetDefaultDatabase(context);
	auto &catalog = Catalog::GetCatalog(context, Identifier(default_db));
	switch (qualified_name.size()) {
	case 3: {
		auto lookup_info = EntryLookupInfo(CatalogType::TABLE_ENTRY,
		                                   QualifiedName(qualified_name[0], qualified_name[1], qualified_name[2]));
		return retriever.GetEntry(use, lookup_info, OnEntryNotFound::THROW_EXCEPTION);
	}
	case 2: {
		// make sure default catalog is iceberg
		auto lookup_info = EntryLookupInfo(
		    CatalogType::TABLE_ENTRY,
		    QualifiedName(Identifier(default_db), Identifier(qualified_name[0]), Identifier(qualified_name[1])));
		return retriever.GetEntry(use, lookup_info, OnEntryNotFound::THROW_EXCEPTION);
	}
	case 1: {
		auto schema = catalog.GetDefaultSchema();
		if (!schema) {
			throw InvalidInputException(
			    "Cannot resolve table name %s - catalog %s has no default schema, qualify the name with a schema",
			    input_string, catalog.GetName());
		}
		auto lookup_info = EntryLookupInfo(
		    CatalogType::TABLE_ENTRY, QualifiedName(Identifier(default_db), *schema, Identifier(qualified_name[0])));
		return retriever.GetEntry(use, lookup_info, OnEntryNotFound::THROW_EXCEPTION);
	}
	default:
		throw InvalidInputException("Too many identifiers in table name %s", input_string);
	}
}

IcebergTableSchemaVersion &IcebergUtils::RequireIcebergTable(CatalogEntry &entry, const TableFunctionBindInput &input) {
	if (entry.type != CatalogType::TABLE_ENTRY || entry.ParentCatalog().GetCatalogType() != "iceberg") {
		throw InvalidInputException("Cannot call %s on non-iceberg table",
		                            input.table_function.GetName().GetIdentifierName());
	}
	return entry.Cast<IcebergTableSchemaVersion>();
}

optional_ptr<SchemaCatalogEntry> IcebergUtils::GetSchemaEntry(CatalogEntryRetriever &retriever, std::string &input_string,
                                                              AclMode use) {
	auto qualified_name = ParseEntryName(input_string, "schema");
	auto default_db = DatabaseManager::GetDefaultDatabase(retriever.GetContext());

	switch (qualified_name.size()) {
	case 1: {
		// input: schema
		// we assume the catalog from context
		return retriever.GetSchema(
		    use,
		    EntryLookupInfo(CatalogType::SCHEMA_ENTRY,
		                    QualifiedName(Identifier(default_db), Identifier(), Identifier(qualified_name[0]))),
		    OnEntryNotFound::THROW_EXCEPTION);
	}
	default: {
		// input: catalog.schema (schema may contain dots for nested namespaces)
		auto catalog_name = qualified_name[0];
		auto schema_name =
		    absl::StrJoin(qualified_name.begin() + 1, qualified_name.end(), ".", IdentifierNameFormatter());
		auto lookup_info = EntryLookupInfo(CatalogType::SCHEMA_ENTRY,
		                                   QualifiedName(catalog_name, Identifier(), Identifier(schema_name)));
		return retriever.GetSchema(use, lookup_info, OnEntryNotFound::THROW_EXCEPTION);
	}
	}
}

std::string IcebergUtils::GetStorageLocation(CatalogEntryRetriever &retriever, const std::string &input) {
	auto &context = retriever.GetContext();
	const auto table_name = ParseFullName(input);
	std::string storage_location = input;

	do {
		if (!table_name) {
			break;
		}
		//! Fully qualified table reference, let's do a lookup
		EntryLookupInfo table_info(CatalogType::TABLE_ENTRY, *table_name);
		auto catalog_entry = retriever.GetEntry(AclMode::NoRights, table_info, OnEntryNotFound::RETURN_NULL);
		if (!catalog_entry) {
			break;
		}
		if (catalog_entry->type == CatalogType::VIEW_ENTRY) {
			//! This is a view, which we will assume is wrapping an ICEBERG_SCAN(...) query
			auto &view_entry = catalog_entry->Cast<ViewCatalogEntry>();
			auto &sql = view_entry.sql;
			storage_location = ExtractIcebergScanPath(sql);
			break;
		}
		if (catalog_entry->type == CatalogType::TABLE_ENTRY) {
			//! This is a IRCTableEntry, set up the scan from this
			auto &table = catalog_entry->Cast<TableCatalogEntry>();
			if (table.catalog.GetCatalogType() != "iceberg") {
				throw InvalidInputException("Table %s is not an Iceberg table", input);
			}
			auto &table_entry = catalog_entry->Cast<IcebergTableSchemaVersion>();
			storage_location = table_entry.table_info.table_metadata.GetLocation();
			// Prepare Iceberg Scan from entry will create the secret needed to access the table
			table_entry.PrepareIcebergScanFromEntry(context);
			break;
		}
	} while (false);
	return storage_location;
}

namespace {

std::optional<std::string_view> RelativeTo(std::string_view location, std::string_view path) {
	if (absl::ConsumePrefix(&path, absl::StripSuffix(location, "/")) && absl::StartsWith(path, "/")) {
		return path.substr(std::min(path.find_first_not_of('/'), path.size()));
	}
	return std::nullopt;
}

std::string TableRoot(const std::string &metadata_file, const IcebergTableMetadata &metadata, FileSystem &fs) {
	constexpr std::string_view kDefault = "metadata";
	const auto path = Path::FromString(metadata_file);
	const auto &parts = path.GetPathSegments();
	const auto recorded = metadata.GetMetadataPath(fs);
	for (const auto directory : {RelativeTo(metadata.GetLocation(), recorded).value_or(kDefault), kDefault}) {
		const std::vector<std::string_view> steps = absl::StrSplit(directory, '/', absl::SkipEmpty());
		if (parts.size() > steps.size() && std::equal(steps.rbegin(), steps.rend(), parts.rbegin() + 1)) {
			return path.Parent(static_cast<int>(steps.size()) + 1).ToString();
		}
	}
	return path.Parent().ToString();
}

}

IcebergResolvedMetadata IcebergUtils::ResolveTableMetadata(CatalogEntryRetriever &retriever, const std::string &input,
                                                           const IcebergOptions &options) {
	auto &context = retriever.GetContext();
	if (const auto table_name = ParseFullName(input)) {
		EntryLookupInfo table_info(CatalogType::TABLE_ENTRY, *table_name);
		auto catalog_entry = retriever.GetEntry(AclMode::NoRights, table_info, OnEntryNotFound::RETURN_NULL);
		if (catalog_entry && catalog_entry->type == CatalogType::TABLE_ENTRY) {
			auto &table = catalog_entry->Cast<TableCatalogEntry>();
			if (table.catalog.GetCatalogType() != "iceberg") {
				throw InvalidInputException("Table %s is not an Iceberg table", input);
			}

			auto &iceberg_table = catalog_entry->Cast<IcebergTableSchemaVersion>();
			iceberg_table.PrepareIcebergScanFromEntry(context);
			auto &metadata = iceberg_table.table_info.table_metadata;
			return IcebergResolvedMetadata(metadata.GetLocation(), metadata.Copy());
		}
	}

	auto table_location = GetStorageLocation(retriever, input);
	auto &fs = FileSystem::GetFileSystem(context);
	auto caching_fs = std::make_shared<CachingFileSystemWrapper>(fs, *context.db);
	auto metadata_path = IcebergTableMetadata::GetMetaDataPath(context, table_location, fs, options);
	auto table_metadata = IcebergTableMetadata::Parse(metadata_path, *caching_fs, options.metadata_compression_codec);
	auto metadata = IcebergTableMetadata::FromTableMetadata(table_metadata);
	if (options.allow_moved_paths && table_location == metadata_path) {
		table_location = TableRoot(metadata_path, metadata, fs);
	}
	return IcebergResolvedMetadata(std::move(table_location), std::move(metadata));
}

// Function to decompress a gz file content string
std::string IcebergUtils::GzFileToString(const std::string &path, FileSystem &fs) {
	// Initialize zlib variables
	std::string gzipped_string = FileToString(path, fs);
	return GZipFileSystem::UncompressGZIPString(gzipped_string);
}

std::string IcebergUtils::GetFullPath(std::string_view iceberg_path, std::string_view recorded_location,
                                      std::string_view recorded_path) {
	if (const auto relative = RelativeTo(recorded_location, recorded_path)) {
		return FileSystem::JoinPath(iceberg_path, *relative);
	}

	const auto lower = absl::AsciiStrToLower(recorded_path);
	const auto start = std::max(lower.rfind("/metadata/") + 1, lower.rfind("/data/") + 1);
	if (start != 0 || absl::StartsWith(lower, "data/") || absl::StartsWith(lower, "metadata/")) {
		return FileSystem::JoinPath(iceberg_path, recorded_path.substr(start));
	}

	throw InvalidConfigurationException("Could not create full path from Iceberg Path (%s) and the relative path (%s)",
	                                    std::string {iceberg_path}, std::string {recorded_path});
}

} // namespace duckdb
