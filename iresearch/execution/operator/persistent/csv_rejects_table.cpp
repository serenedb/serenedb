#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/execution/operator/persistent/csv_rejects_table.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {
namespace {

constexpr std::string_view kRejectsScanTag = "rejects_scan";
constexpr std::string_view kRejectsTableTag = "rejects_table";

} // namespace

CSVRejectsTables GetOrCreateCSVRejectsTables(ClientContext &context, const std::string &rejects_scan,
                                             const std::string &rejects_error) {
	auto &catalog = Catalog::GetCatalog(context, Identifier::TempCatalog());
	const IdentifierEquality same_name {catalog.IsCaseSensitive()};
	// Check that these names can't be the same
	if (same_name(rejects_scan, rejects_error)) {
		throw BinderException("The names of the rejects scan and rejects error tables can't be the same. Use different "
		                      "names for these tables.");
	}
	const auto schema = *catalog.GetDefaultSchema();
	const auto find_table = [&](const std::string &name) {
		return catalog.GetEntry<TableCatalogEntry>(NoCheck, context, schema, Identifier(name),
		                                           OnEntryNotFound::RETURN_NULL);
	};
	const auto in_use = [&](optional_ptr<TableCatalogEntry> table, std::string_view tag, const std::string &partner) {
		if (!table) {
			return false;
		}
		const auto entry = table->tags.find(tag);
		return entry == table->tags.end() || !same_name(entry->second, partner);
	};

	// every file of a scan initializes the table it reports its rejects to, and files are opened in parallel
	const absl::MutexLock lock(ClientData::Get(context).csv_rejects.lock);
	CSVRejectsTables tables {find_table(rejects_scan), find_table(rejects_error)};
	const bool scan_in_use = in_use(tables.scans, kRejectsTableTag, rejects_error);
	const bool error_in_use = in_use(tables.errors, kRejectsScanTag, rejects_scan);
	if (scan_in_use || error_in_use) {
		throw BinderException(absl::StrCat(
		    scan_in_use ? absl::StrCat("Reject Scan Table name \"", rejects_scan, "\" is already in use. ") : "",
		    error_in_use ? absl::StrCat("Reject Error Table name \"", rejects_error, "\" is already in use. ") : "",
		    "Either drop the used name(s), or give other name options in the CSV Reader function.\n"));
	}
	if (tables.scans && tables.errors) {
		return tables;
	}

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

	LogicalType enum_type = LogicalType::ENUM(order_errors, number_of_accepted_errors);
	auto type_info = std::make_unique<CreateTypeInfo>(enum_name, enum_type);
	type_info->SetQualifiedName(QualifiedName(Identifier::TempCatalog(), schema, Identifier(enum_name)));
	type_info->temporary = true;
	type_info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateType(context, *type_info);

	// Create Rejects Scans Table
	if (!tables.scans) {
		auto info = std::make_unique<CreateTableInfo>(
		    QualifiedName(Identifier::TempCatalog(), schema, Identifier(rejects_scan)));
		info->temporary = true;
		info->tags[kRejectsTableTag] = rejects_error;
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
		tables.scans = &catalog.CreateTable(context, std::move(info))->Cast<TableCatalogEntry>();
	}
	if (!tables.errors) {
		// Create Rejects Error Table
		auto info = std::make_unique<CreateTableInfo>(
		    QualifiedName(Identifier::TempCatalog(), schema, Identifier(rejects_error)));
		info->temporary = true;
		info->tags[kRejectsScanTag] = rejects_scan;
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
		tables.errors = &catalog.CreateTable(context, std::move(info))->Cast<TableCatalogEntry>();
	}
	return tables;
}

} // namespace duckdb
