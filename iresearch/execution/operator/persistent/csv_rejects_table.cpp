#include "iresearch/main/appender.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/function/table/read_csv.hpp"
#include "iresearch/execution/operator/persistent/csv_rejects_table.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

TableCatalogEntry &CSVRejectsTable::GetErrorsTable(ClientContext &context) {
	auto &temp_catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());
	auto &table_entry =
	    temp_catalog.GetEntry<TableCatalogEntry>(context, *temp_catalog.GetDefaultSchema(), Identifier(errors_table));
	return table_entry;
}

TableCatalogEntry &CSVRejectsTable::GetScansTable(ClientContext &context) {
	auto &temp_catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());
	auto &table_entry =
	    temp_catalog.GetEntry<TableCatalogEntry>(context, *temp_catalog.GetDefaultSchema(), Identifier(scan_table));
	return table_entry;
}

std::shared_ptr<CSVRejectsTable> CSVRejectsTable::GetOrCreate(ClientContext &context, const std::string &rejects_scan,
                                                         const std::string &rejects_error) {
	// Check that these names can't be the same
	if (rejects_scan == rejects_error) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("The names of the rejects scan and rejects error tables can't be the same. Use "
		                        "different names for these tables."));
	}
	// length-prefix the scan name so that different name pairs can't produce the same key
	auto upper_scan = absl::AsciiStrToUpper(rejects_scan);
	auto key = absl::StrCat("CSV_REJECTS_TABLE_CACHE_ENTRY_", upper_scan.size(), "_", upper_scan, "_",
	                        absl::AsciiStrToUpper(rejects_error));
	auto &cache = ObjectCache::GetObjectCache(context);
	auto &catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());
	auto rejects_scan_exist =
	    catalog.GetEntry<TableCatalogEntry>(context, *catalog.GetDefaultSchema(), Identifier(rejects_scan),
	                                        OnEntryNotFound::RETURN_NULL) != nullptr;
	auto rejects_error_exist =
	    catalog.GetEntry<TableCatalogEntry>(context, *catalog.GetDefaultSchema(), Identifier(rejects_error),
	                                        OnEntryNotFound::RETURN_NULL) != nullptr;
	if ((rejects_scan_exist || rejects_error_exist) && !cache.Get<CSVRejectsTable>(key)) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_DUPLICATE_TABLE),
		    ERR_MSG(rejects_scan_exist ? "Reject Scan Table name \"" : "",
		            rejects_scan_exist ? rejects_scan : std::string_view {},
		            rejects_scan_exist ? "\" is already in use. " : "",
		            rejects_error_exist ? "Reject Error Table name \"" : "",
		            rejects_error_exist ? rejects_error : std::string_view {},
		            rejects_error_exist ? "\" is already in use. " : "",
		            "Either drop the used name(s), or give other name options in the CSV Reader function.\n"));
	}

	return cache.GetOrCreate<CSVRejectsTable>(key, rejects_scan, rejects_error);
}

idx_t CSVRejectsTable::GetFileIndexBase(idx_t query_id, const void *scan_key, idx_t file_count) {
	const absl::MutexLock lock(file_index_lock);
	if (file_index_query_id != query_id) {
		// the file indexes are unique within a query
		file_index_query_id = query_id;
		next_file_index = 0;
		scan_file_index_base.clear();
	}
	if (!scan_key) {
		// we cannot tell which scan this file belongs to - give it an index of its own
		return next_file_index++;
	}
	auto entry = scan_file_index_base.find(scan_key);
	if (entry != scan_file_index_base.end()) {
		return entry->second;
	}
	const idx_t base = next_file_index;
	next_file_index += MaxValue<idx_t>(file_count, 1);
	scan_file_index_base.emplace(scan_key, base);
	return base;
}

void CSVRejectsTable::InitializeTable(ClientContext &context, const ReadCSVData &data) {
	// every file of a scan initializes the table it reports its rejects to, and files are opened in parallel
	const absl::MutexLock lock(write_lock);
	// (Re)Create the temporary rejects table
	auto &catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());

	// Create CSV_ERROR_TYPE ENUM
	std::string enum_name = "CSV_ERROR_TYPE";
	constexpr uint8_t number_of_accepted_errors = 7;
	Vector order_errors(LogicalType::VARCHAR, number_of_accepted_errors);
	order_errors.SetValue(0, "CAST");
	order_errors.SetValue(1, "MISSING COLUMNS");
	order_errors.SetValue(2, "TOO MANY COLUMNS");
	order_errors.SetValue(3, "UNQUOTED VALUE");
	order_errors.SetValue(4, "LINE SIZE OVER MAXIMUM");
	order_errors.SetValue(5, "INVALID ENCODING");
	order_errors.SetValue(6, "INVALID STATE");

	LogicalType enum_type = LogicalType::ENUM(enum_name, order_errors, number_of_accepted_errors);
	auto type_info = std::make_unique<CreateTypeInfo>(enum_name, enum_type);
	type_info->SetQualifiedName(
	    QualifiedName(Identifier::TempCatalog(), *catalog.GetDefaultSchema(), Identifier(enum_name)));
	type_info->temporary = true;
	type_info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateType(context, *type_info);

	// Create Rejects Scans Table
	{
		auto info = std::make_unique<CreateTableInfo>(
		    QualifiedName(Identifier::TempCatalog(), *catalog.GetDefaultSchema(), Identifier(scan_table)));
		info->temporary = true;
		info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
		// 0. Scan ID
		info->columns.AddColumn(ColumnDefinition("scan_id", LogicalType::UBIGINT));
		// 1. File ID (within the scan)
		info->columns.AddColumn(ColumnDefinition("file_id", LogicalType::UBIGINT));
		// 2. File Path
		info->columns.AddColumn(ColumnDefinition("file_path", LogicalType::VARCHAR));
		// 3. Delimiter
		info->columns.AddColumn(ColumnDefinition("delimiter", LogicalType::VARCHAR));
		// 4. Quote
		info->columns.AddColumn(ColumnDefinition("quote", LogicalType::VARCHAR));
		// 5. Escape
		info->columns.AddColumn(ColumnDefinition("escape", LogicalType::VARCHAR));
		// 6. NewLine Delimiter
		info->columns.AddColumn(ColumnDefinition("newline_delimiter", LogicalType::VARCHAR));
		// 7. Skip Rows
		info->columns.AddColumn(ColumnDefinition("skip_rows", LogicalType::UINTEGER));
		// 8. Has Header
		info->columns.AddColumn(ColumnDefinition("has_header", LogicalType::BOOLEAN));
		// 9. List<Struct<Column-Name:Types>>
		info->columns.AddColumn(ColumnDefinition("columns", LogicalType::VARCHAR));
		// 10. Date Format
		info->columns.AddColumn(ColumnDefinition("date_format", LogicalType::VARCHAR));
		// 11. Timestamp Format
		info->columns.AddColumn(ColumnDefinition("timestamp_format", LogicalType::VARCHAR));
		// 12. CSV read function with all the options used
		info->columns.AddColumn(ColumnDefinition("user_arguments", LogicalType::VARCHAR));
		catalog.CreateTable(context, std::move(info));
	}
	{
		// Create Rejects Error Table
		auto info = std::make_unique<CreateTableInfo>(
		    QualifiedName(Identifier::TempCatalog(), *catalog.GetDefaultSchema(), Identifier(errors_table)));
		info->temporary = true;
		info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
		// 0. Scan ID
		info->columns.AddColumn(ColumnDefinition("scan_id", LogicalType::UBIGINT));
		// 1. File ID (within the scan)
		info->columns.AddColumn(ColumnDefinition("file_id", LogicalType::UBIGINT));
		// 2. Row Line
		info->columns.AddColumn(ColumnDefinition("line", LogicalType::UBIGINT));
		// 3. Byte Position of the start of the line
		info->columns.AddColumn(ColumnDefinition("line_byte_position", LogicalType::UBIGINT));
		// 4. Byte Position where error occurred
		info->columns.AddColumn(ColumnDefinition("byte_position", LogicalType::UBIGINT));
		// 5. Column Index (If Applicable)
		info->columns.AddColumn(ColumnDefinition("column_idx", LogicalType::UBIGINT));
		// 6. Column Name (If Applicable)
		info->columns.AddColumn(ColumnDefinition("column_name", LogicalType::VARCHAR));
		// 7. Error Type
		info->columns.AddColumn(ColumnDefinition("error_type", enum_type));
		// 8. Original CSV Line
		info->columns.AddColumn(ColumnDefinition("csv_line", LogicalType::VARCHAR));
		// 9. Full Error Message
		info->columns.AddColumn(ColumnDefinition("error_message", LogicalType::VARCHAR));
		catalog.CreateTable(context, std::move(info));
	}

	count = 0;
}

} // namespace duckdb
