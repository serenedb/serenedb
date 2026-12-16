#include "iresearch/execution/operator/csv_scanner/csv_error.hpp"

#include "utf8proc_wrapper.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/function/table/read_csv.hpp"
#include "iresearch/execution/operator/persistent/csv_rejects_table.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_file_scanner.hpp"
#include "iresearch/main/appender.hpp"
#include "iresearch/common/multi_file/multi_file_function.hpp"
#include "iresearch/formats/copy_fields.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {
namespace {

constexpr std::string_view kDisableStrictModeFix = "* Disable the parser's strict mode (strict_mode=false) to allow "
                                                   "reading rows that do not comply with the CSV standard.\n";

} // namespace

LinesPerBoundary::LinesPerBoundary() {
}
LinesPerBoundary::LinesPerBoundary(idx_t boundary_idx_p, idx_t lines_in_batch_p)
    : boundary_idx(boundary_idx_p), lines_in_batch(lines_in_batch_p) {
}

CSVErrorHandler::CSVErrorHandler(bool ignore_errors_p, idx_t reject_tolerance_p)
    : ignore_errors(ignore_errors_p), reject_tolerance(reject_tolerance_p) {
}

void CSVErrorHandler::ThrowCopyError(const CSVError &csv_error) {
	const auto context = CopyContext(absl::StrCat("COPY ", csv_error.copy_table), GetLineInternal(csv_error.error_info),
	                                 csv_error.copy_column, csv_error.copy_has_value, csv_error.copy_value);
	duckdb::ThrowCopyError(csv_error.sqlstate, csv_error.error_message, context, csv_error.detail, csv_error.hint);
}

void CSVErrorHandler::ThrowOverRejectLimit() {
	if (reject_tolerance == 0 || errors.size() <= reject_tolerance) {
		return;
	}
	if (!errors.back().sqlstate.empty()) {
		duckdb::ThrowCopyError("22P02", absl::StrCat("skipped more than REJECT_LIMIT (", reject_tolerance,
		                                             ") rows due to data type incompatibility"));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
	                ERR_MSG("skipped more than REJECT_LIMIT (", reject_tolerance,
	                        ") rows due to data type incompatibility\n", errors.back().error_message));
}

static idx_t EarliestOf(const std::vector<CSVError> &list) {
	RangeFailure first;
	idx_t earliest = 0;
	for (idx_t i = 0; i < list.size(); i++) {
		if (first.Fail(list[i].error_info.boundary_idx, list[i].error_info.lines_in_batch)) {
			earliest = i;
		}
	}
	return earliest;
}

void CSVErrorHandler::ThrowEarliestFailure(bool any) {
	if (failures.empty()) {
		return;
	}
	const idx_t earliest = EarliestOf(failures);
	if (any || CanGetLine(failures[earliest].GetBoundaryIndex())) {
		ThrowCopyError(failures[earliest]);
	}
}

std::vector<std::string> CSVErrorHandler::CopySkippedRows() {
	absl::MutexLock parallel_lock(main_mutex);
	std::vector<std::pair<idx_t, std::string>> rows;
	for (auto &error : errors) {
		if (error.sqlstate.empty()) {
			continue;
		}
		const auto line = GetLineInternal(error.error_info);
		rows.emplace_back(line, absl::StrCat("skipping row due to data type incompatibility at line ", line,
		                                     " for column \"", error.copy_column, "\": \"", error.copy_value, "\""));
	}
	absl::c_stable_sort(rows,
	                    [](const std::pair<idx_t, std::string> &a, const std::pair<idx_t, std::string> &b) { return a.first < b.first; });
	std::vector<std::string> result;
	result.reserve(rows.size());
	for (auto &row : rows) {
		result.push_back(std::move(row.second));
	}
	return result;
}

void CSVErrorHandler::ThrowError(const CSVError &csv_error) {
	auto error_to_throw = csv_error;
	idx_t error_to_throw_row = GetLineInternal(error_to_throw.error_info);
	if (PrintLineNumber(error_to_throw) && !errors.empty()) {
		// We stored a previous error here, we pick the one that happens the earliest to throw
		for (const auto &error : errors) {
			if (CanGetLine(error.GetBoundaryIndex())) {
				idx_t cur_error_to_throw = GetLineInternal(error.error_info);
				if (cur_error_to_throw < error_to_throw_row) {
					error_to_throw = error;
					error_to_throw_row = cur_error_to_throw;
				}
			}
		}
	}
	if (!error_to_throw.sqlstate.empty()) {
		ThrowCopyError(error_to_throw);
	}
	const bool print_line = PrintLineNumber(error_to_throw);
	const bool has_row = print_line && !error_to_throw.csv_row.empty();
	const auto error = absl::StrCat(
	    print_line ? "CSV Error on Line: " : "",
	    print_line ? absl::StrCat(error_to_throw_row) : std::string_view(), print_line ? "\n" : "",
	    has_row ? "Original Line: " : "", has_row ? error_to_throw.csv_row : std::string_view {},
	    has_row ? "\n" : "",
	    error_to_throw.full_error_message.empty() ? error_to_throw.error_message : error_to_throw.full_error_message);
	if (error_to_throw.errcode) {
		THROW_SQL_ERROR(ERR_CODE(error_to_throw.errcode), ERR_MSG(error));
	}
	switch (error_to_throw.type) {
	case CAST_ERROR:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG(error));
	case COLUMN_NAME_TYPE_MISMATCH:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN), ERR_MSG(error));
	case NULLPADDED_QUOTED_NEW_VALUE:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG(error));
	case INVALID_ENCODING:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE), ERR_MSG(error));
	case MAXIMUM_LINE_SIZE:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED), ERR_MSG(error));
	case TOO_FEW_COLUMNS:
	case TOO_MANY_COLUMNS:
	case UNTERMINATED_QUOTES:
	case SNIFFING:
	case INVALID_STATE:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG(error));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Unknown CSV error type ", static_cast<int>(error_to_throw.type)));
}

idx_t CSVErrorHandler::EarliestError() const {
	return EarliestOf(errors);
}

void CSVErrorHandler::Absorb(CSVErrorHandler &other) {
	std::vector<CSVError> taken;
	{
		absl::MutexLock other_lock(other.main_mutex);
		std::swap(taken, other.errors);
	}
	for (auto &error : taken) {
		Error(error);
	}
}

void CSVErrorHandler::Error(const CSVError &csv_error, bool force_error) {
	absl::MutexLock parallel_lock(main_mutex);
	if (ignore_errors && !csv_error.sqlstate.empty() && csv_error.type != CSVErrorType::CAST_ERROR) {
		failures.push_back(csv_error);
		ThrowEarliestFailure(false);
		return;
	}
	if (!force_error && (ignore_errors || (PrintLineNumber(csv_error) && !CanGetLine(csv_error.GetBoundaryIndex())))) {
		// We store this error, we can't throw it now, or we are ignoring it
		errors.push_back(csv_error);
		if (ignore_errors) {
			ThrowOverRejectLimit();
		}
		return;
	}
	if (!force_error && !errors.empty()) {
		errors.push_back(csv_error);
		ThrowError(errors[EarliestError()]);
	}
	ThrowError(csv_error);
}

void CSVErrorHandler::ErrorIfNeeded() {
	absl::MutexLock parallel_lock(main_mutex);
	ThrowEarliestFailure(false);
	ThrowOverRejectLimit();
	if (ignore_errors || errors.empty()) {
		// Nothing to error
		return;
	}
	auto &earliest = errors[EarliestError()];
	if (CanGetLine(earliest.error_info.boundary_idx)) {
		ThrowError(earliest);
	}
}

void CSVErrorHandler::ErrorIfAny() {
	absl::MutexLock parallel_lock(main_mutex);
	ThrowEarliestFailure(true);
	if (ignore_errors || errors.empty()) {
		// Nothing to error
		return;
	}
	auto &earliest = errors[EarliestError()];
	if (!CanGetLine(earliest.error_info.boundary_idx)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Failed to get error information for boundary index"));
	}
	ThrowError(earliest);
}

void CSVErrorHandler::ErrorIfTypeExists(CSVErrorType error_type) {
	absl::MutexLock parallel_lock(main_mutex);
	for (auto &error : errors) {
		if (error.type == error_type) {
			// If it's a maximum line size error, we can do it now.
			ThrowError(error);
		}
	}
}

void CSVErrorHandler::Insert(idx_t boundary_idx, idx_t rows) {
	absl::MutexLock parallel_lock(main_mutex);
	lines.Add(boundary_idx, rows);
}

bool CSVErrorHandler::AnyErrors() {
	absl::MutexLock parallel_lock(main_mutex);
	return !errors.empty();
}

bool CSVErrorHandler::HasError(const CSVErrorType error_type) {
	absl::MutexLock parallel_lock(main_mutex);
	for (const auto &er : errors) {
		if (er.type == error_type) {
			return true;
		}
	}
	return false;
}

CSVError CSVErrorHandler::GetFirstError(CSVErrorType error_type) {
	absl::MutexLock parallel_lock(main_mutex);
	for (const auto &er : errors) {
		if (er.type == error_type) {
			return er;
		}
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("CSVErrorHandler::GetFirstError was called without having an appropriate error type"));
}

idx_t CSVErrorHandler::GetSize() {
	absl::MutexLock parallel_lock(main_mutex);
	return errors.size();
}

bool IsCSVErrorAcceptedReject(CSVErrorType type) {
	switch (type) {
	case CSVErrorType::INVALID_STATE:
	case CSVErrorType::CAST_ERROR:
	case CSVErrorType::TOO_MANY_COLUMNS:
	case CSVErrorType::TOO_FEW_COLUMNS:
	case CSVErrorType::MAXIMUM_LINE_SIZE:
	case CSVErrorType::UNTERMINATED_QUOTES:
	case CSVErrorType::INVALID_ENCODING:
		return true;
	default:
		return false;
	}
}
std::string CSVErrorTypeToEnum(CSVErrorType type) {
	switch (type) {
	case CSVErrorType::CAST_ERROR:
		return "CAST";
	case CSVErrorType::TOO_FEW_COLUMNS:
		return "MISSING COLUMNS";
	case CSVErrorType::TOO_MANY_COLUMNS:
		return "TOO MANY COLUMNS";
	case CSVErrorType::MAXIMUM_LINE_SIZE:
		return "LINE SIZE OVER MAXIMUM";
	case CSVErrorType::UNTERMINATED_QUOTES:
		return "UNQUOTED VALUE";
	case CSVErrorType::INVALID_ENCODING:
		return "INVALID ENCODING";
	case CSVErrorType::INVALID_STATE:
		return "INVALID STATE";
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("CSV Error is not valid to be stored in a Rejects Table"));
	}
}

void CSVErrorHandler::FillRejectsTable(InternalAppender &errors_appender, const idx_t file_idx, const idx_t scan_idx,
                                       const CSVFileScan &file, CSVRejectsTable &rejects,
                                       const std::vector<Identifier> &column_names, const idx_t limit) {
	absl::MutexLock parallel_lock(main_mutex);
	// We first insert the file into the file scans table
	for (auto &error : file.error_handler->errors) {
		if (!IsCSVErrorAcceptedReject(error.type)) {
			continue;
		}
		// short circuit if we already have too many rejects
		if (limit == 0 || rejects.count < limit) {
			if (limit != 0 && rejects.count >= limit) {
				break;
			}
			rejects.count++;
			const auto row_line = file.error_handler->GetLineInternal(error.error_info);
			const auto col_idx = error.column_idx;
			// Add the row to the rejects table
			errors_appender.BeginRow();
			// 1. Scan ID
			errors_appender.Append(scan_idx);
			// 2. File ID
			errors_appender.Append(file_idx);
			// 3. Row Line
			errors_appender.Append(row_line);
			// 4. Byte Position of the row error
			errors_appender.Append(error.row_byte_position + 1);
			// 5. Byte Position where error occurred
			if (!error.byte_position.IsValid()) {
				// This means this error comes from a flush, and we don't support this yet, so we give it
				// a null
				errors_appender.Append(Value());
			} else {
				errors_appender.Append(error.byte_position.GetIndex() + 1);
			}
			// 6. Column Index
			if (error.type == CSVErrorType::MAXIMUM_LINE_SIZE) {
				errors_appender.Append(Value());
			} else {
				errors_appender.Append(col_idx + 1);
			}
			// 7. Column Name (If Applicable)
			switch (error.type) {
			case CSVErrorType::TOO_MANY_COLUMNS:
			case CSVErrorType::MAXIMUM_LINE_SIZE:
				errors_appender.Append(Value());
				break;
			case CSVErrorType::TOO_FEW_COLUMNS:
				if (col_idx + 1 < column_names.size()) {
					errors_appender.Append(string_t(column_names[col_idx + 1].GetIdentifierName()));
				} else {
					errors_appender.Append(Value());
				}
				break;
			default:
				if (col_idx < column_names.size()) {
					errors_appender.Append(string_t(column_names[col_idx].GetIdentifierName()));
				} else {
					errors_appender.Append(Value());
				}
			}
			// 8. Error Type
			errors_appender.Append(string_t(CSVErrorTypeToEnum(error.type)));
			// 9. Original CSV Line
			errors_appender.Append(string_t(error.csv_row));
			// 10. Full Error Message
			errors_appender.Append(string_t(error.error_message));
			errors_appender.EndRow();
		}
	}
}

void CSVErrorHandler::SetIgnoreErrors(bool ignore_errors_p) {
	absl::MutexLock parallel_lock(main_mutex);
	ignore_errors = ignore_errors_p;
}

CSVError::CSVError(std::string error_message_p, CSVErrorType type_p, LinesPerBoundary error_info_p)
    : error_message(std::move(error_message_p)), type(type_p), error_info(error_info_p) {
}

CSVError::CSVError(std::string error_message_p, CSVErrorType type_p, idx_t column_idx_p, std::string csv_row_p,
                   LinesPerBoundary error_info_p, idx_t row_byte_position, optional_idx byte_position_p,
                   const CSVReaderOptions &reader_options, const std::string &fixes, const String &current_path)
    : error_message(std::move(error_message_p)), type(type_p), column_idx(column_idx_p), csv_row(std::move(csv_row_p)),
      error_info(error_info_p), row_byte_position(row_byte_position), byte_position(byte_position_p) {
	// What were the options
	if (reader_options.ignore_errors.GetValue()) {
		RemoveNewLine(error_message);
	}
	// Cap the csv row for performance reasons.
	if (reader_options.rejects_line_size_limit > 0 && csv_row.size() > reader_options.rejects_line_size_limit) {
		csv_row.erase(csv_row.begin() + NumericCast<int64_t>(reader_options.rejects_line_size_limit), csv_row.end());
		// truncating might add invalid UTF8 at the tail end - make it valid again
		csv_row.resize(Utf8Proc::MakeValid(csv_row.data(), csv_row.size(), '.'));
	}
	full_error_message = absl::StrCat(error_message, "\n", fixes, "\n", reader_options.ToString(current_path), "\n");
}

CSVError CSVError::ColumnTypesError(identifier_map_t<idx_t> sql_types_per_column, const std::vector<Identifier> &names) {
	for (auto &name : names) {
		sql_types_per_column.erase(name);
	}
	if (sql_types_per_column.empty()) {
		return CSVError("", COLUMN_NAME_TYPE_MISMATCH, {});
	}
	return CSVError(absl::StrCat("COLUMN_TYPES error: Columns with names: ",
	                             absl::StrJoin(sql_types_per_column, ",",
	                                           [](std::string *out, const auto &col) {
		                                           absl::StrAppend(out, "\"", col.first.GetIdentifierName(), "\"");
	                                           }),
	                             " do not exist in the CSV File"),
	                COLUMN_NAME_TYPE_MISMATCH, {});
}

void CSVError::RemoveNewLine(std::string &error) {
	const auto begin = error.find_first_not_of('\n');
	if (begin == std::string::npos) {
		return;
	}
	error.resize(std::min(error.find('\n', begin), error.size()));
	error.erase(0, begin);
}

CSVError CSVError::CastError(const CSVReaderOptions &options, const std::string &column_name, std::string &cast_error,
                             idx_t column_idx, std::string &csv_row, LinesPerBoundary error_info, idx_t row_byte_position,
                             optional_idx byte_position, LogicalTypeId type, const String &current_path) {
	auto error = absl::StrCat("Error when converting column \"", column_name, "\". ", cast_error, "\n");
	const auto type_name = magic_enum::enum_name(type);
	const auto how_to_fix_it =
	    options.WasTypeManuallySet(column_idx)
	        ? absl::StrCat("Column ", column_name, " is being converted as type ", type_name,
	                       "\nThis type was either manually set or derived from an existing table. Select a different "
	                       "type to correctly parse this column.\n"
	                       "* Check whether the null string value is set correctly (e.g., nullstr = 'N/A')\n")
	        : absl::StrCat("Column ", column_name, " is being converted as type ", type_name,
	                       "\nThis type was auto-detected from the CSV file.\nPossible solutions:\n"
	                       "* Override the type for this column manually by setting the type explicitly, e.g., "
	                       "types={'",
	                       column_name,
	                       "': 'VARCHAR'}\n"
	                       "* Set the sample size to a larger value to enable the auto-detection to scan more "
	                       "values, e.g., sample_size=-1\n"
	                       "* Use a COPY statement to automatically derive types from an existing table.\n"
	                       "* Check whether the null string value is set correctly (e.g., nullstr = 'N/A')\n");
	return CSVError(std::move(error), CAST_ERROR, column_idx, csv_row, error_info, row_byte_position, byte_position,
	                options, how_to_fix_it, current_path);
}

CSVError CSVError::LineSizeError(const CSVReaderOptions &options, LinesPerBoundary error_info, std::string &csv_row,
                                 idx_t byte_position, const String &current_path) {
	auto error = absl::StrCat("Maximum line size of ", options.maximum_line_size.GetValue(),
	                          " bytes exceeded. Actual Size:", csv_row.size(), " bytes.\n");
	const auto how_to_fix_it = absl::StrCat(
	    "Possible Solution: Change the maximum length size, e.g., max_line_size=", csv_row.size() + 2, "\n");

	return CSVError(std::move(error), MAXIMUM_LINE_SIZE, 0, csv_row, error_info, byte_position, byte_position, options,
	                how_to_fix_it, current_path);
}

CSVError CSVError::InvalidState(const CSVReaderOptions &options, idx_t current_column, LinesPerBoundary error_info,
                                std::string &csv_row, idx_t row_byte_position, optional_idx byte_position,
                                const String &current_path) {
	std::string how_to_fix_it;
	if (options.dialect_options.state_machine_options.strict_mode.GetValue()) {
		how_to_fix_it = absl::StrCat("Possible fixes:\n", kDisableStrictModeFix);
	}
	return CSVError("The CSV Parser state machine reached an invalid state.\nThis can happen when is not possible to "
	                "parse your CSV File with the given options, or the CSV File is not RFC 4180 compliant ",
	                INVALID_STATE, current_column, csv_row, error_info, row_byte_position, byte_position, options,
	                how_to_fix_it, current_path);
}
CSVError CSVError::HeaderSniffingError(const CSVReaderOptions &options, const std::vector<HeaderValue> &best_header_row,
                                       const idx_t column_count, const std::string &delimiter) {
	const bool header_set = options.dialect_options.header.IsSetByUser();
	const bool skip_set = options.dialect_options.skip_rows.IsSetByUser();
	return CSVError(
	    absl::StrCat(
	        "Error when sniffing file \"", options.file_path,
	        "\".\nIt was not possible to detect the CSV Header, due to the header having less columns than expected\n"
	        "Number of expected columns: ",
	        column_count, ". Actual number of columns ", best_header_row.size(), "\nDetected row as Header:\n",
	        absl::StrJoin(best_header_row, absl::StrCat(delimiter, " "),
	                      [](std::string *out, const HeaderValue &value) {
		                      out->append(value.is_null ? std::string_view {"NULL"} : value.value);
	                      }),
	        "\nPossible fixes:\n",
	        options.dialect_options.state_machine_options.strict_mode.GetValue() ? kDisableStrictModeFix : "",
	        header_set ? "* Header is set to '"
	                   : "* Set header (header = true) if your CSV has a header, or (header = false) if it doesn't\n",
	        header_set ? absl::StrCat(options.dialect_options.header.GetValue()) : std::string_view(),
	        header_set ? "'. Consider unsetting it.\n" : "",
	        skip_set ? "* Skip is set to '" : "* Set skip (skip=${n}) to skip ${n} lines at the top of the file\n",
	        skip_set ? absl::StrCat(options.dialect_options.skip_rows.GetValue()) : std::string_view(),
	        skip_set ? "'. Consider unsetting it.\n" : "",
	        options.ignore_errors.GetValue() ? ""
	                                         : "* Enable ignore errors (ignore_errors=true) to ignore potential errors\n",
	        options.null_padding ? ""
	                             : "* Enable null padding (null_padding=true) to pad missing columns with NULL values\n"),
	    SNIFFING, {});
}

CSVError CSVError::SniffingError(const CSVReaderOptions &options, const std::string &search_space, idx_t max_columns_found,
                                 SetColumns &set_columns, bool type_detection) {
	auto &state_machine_options = options.dialect_options.state_machine_options;
	const bool columns_set = options.columns_set;
	const bool delimiter_set = state_machine_options.delimiter.IsSetByUser();
	const bool quote_set = state_machine_options.quote.IsSetByUser();
	const bool escape_set = state_machine_options.escape.IsSetByUser();
	const bool comment_set = state_machine_options.comment.IsSetByUser();
	auto error = absl::StrCat(
	    "Error when sniffing file \"", options.file_path,
	    "\".\nIt was not possible to automatically detect the CSV parsing ", type_detection ? "types" : "dialect",
	    "\nThe search space used was:\n", search_space, "Encoding: ", options.encoding, "\nPossible fixes:\n",
	    state_machine_options.strict_mode.GetValue() ? kDisableStrictModeFix : "",
	    columns_set ? "* Columns are set as: \"" : "", columns_set ? set_columns.ToString() : std::string(),
	    columns_set ? "\", and they contain: " : "",
	    columns_set ? absl::StrCat(set_columns.Size()) : std::string_view(),
	    columns_set ? " columns. It does not match the number of columns found by the sniffer: " : "",
	    columns_set ? absl::StrCat(max_columns_found) : std::string_view(),
	    columns_set ? ". Verify the columns parameter is correctly set.\n" : "",
	    "* Make sure you are using the correct file encoding. If not, set it (e.g., encoding = 'utf-16').\n",
	    delimiter_set ? "* Delimiter is set to '" : "* Set delimiter (e.g., delim=',')\n",
	    delimiter_set ? state_machine_options.delimiter.GetValue() : std::string_view {},
	    delimiter_set ? "'. Consider unsetting it.\n" : "",
	    quote_set ? "* Quote is set to '" : "* Set quote (e.g., quote='\"')\n",
	    quote_set ? std::string_view(&state_machine_options.quote.GetValue(), 1) : "",
	    quote_set ? "'. Consider unsetting it.\n" : "",
	    escape_set ? "* Escape is set to '" : "* Set escape (e.g., escape='\"')\n",
	    escape_set ? std::string_view(&state_machine_options.escape.GetValue(), 1) : "",
	    escape_set ? "'. Consider unsetting it.\n" : "",
	    comment_set ? "* Comment is set to '" : "* Set comment (e.g., comment='#')\n",
	    comment_set ? std::string_view(&state_machine_options.comment.GetValue(), 1) : "",
	    comment_set ? "'. Consider unsetting it.\n" : "",
	    options.dialect_options.skip_rows.IsSetByUser()
	        ? ""
	        : "* Set skip (skip=${n}) to skip ${n} lines at the top of the file\n",
	    options.ignore_errors.GetValue() ? ""
	                                     : "* Enable ignore errors (ignore_errors=true) to ignore potential errors\n",
	    options.null_padding ? ""
	                         : "* Enable null padding (null_padding=true) to pad missing columns with NULL values\n",
	    "* Check you are using the correct file compression, otherwise set it (e.g., compression = 'zstd')\n"
	    "* Be sure that the maximum line size is set to an appropriate value, otherwise set it (e.g., "
	    "max_line_size=10000000)\n");
	return CSVError(std::move(error), SNIFFING, {});
}

CSVError CSVError::UnterminatedQuotesError(const CSVReaderOptions &options, idx_t current_column,
                                           LinesPerBoundary error_info, std::string &csv_row, idx_t row_byte_position,
                                           optional_idx byte_position, const String &current_path) {
	const auto how_to_fix_it =
	    absl::StrCat("Possible fixes:\n",
	                 options.dialect_options.state_machine_options.strict_mode.GetValue() ? kDisableStrictModeFix : "",
	                 "* Enable ignore errors (ignore_errors=true) to skip this row\n"
	                 "* Set quote to empty or to a different value (e.g., quote='')\n");
	return CSVError("Value with unterminated quote found.\n", UNTERMINATED_QUOTES, current_column, csv_row, error_info,
	                row_byte_position, byte_position, options, how_to_fix_it, current_path);
}

CSVError CSVError::IncorrectColumnAmountError(const CSVReaderOptions &options, idx_t actual_columns,
                                              LinesPerBoundary error_info, std::string &csv_row, idx_t row_byte_position,
                                              optional_idx byte_position, const String &current_path) {
	// We don't have a fix for this
	const auto how_to_fix_it = absl::StrCat(
	    "Possible fixes:\n",
	    options.dialect_options.state_machine_options.strict_mode.GetValue() ? kDisableStrictModeFix : "",
	    options.null_padding ? "" : "* Enable null padding (null_padding=true) to replace missing values with NULL\n",
	    options.ignore_errors.GetValue() ? "" : "* Enable ignore errors (ignore_errors=true) to skip this row\n");
	// How many columns were expected and how many were found
	auto error =
	    absl::StrCat("Expected Number of Columns: ", options.dialect_options.num_cols, " Found: ", actual_columns + 1);
	idx_t byte_pos = byte_position.GetIndex() == 0 ? 0 : byte_position.GetIndex() - 1;
	if (actual_columns >= options.dialect_options.num_cols) {
		return CSVError(std::move(error), TOO_MANY_COLUMNS, actual_columns, csv_row, error_info, row_byte_position,
		                byte_pos, options, how_to_fix_it, current_path);
	} else {
		return CSVError(std::move(error), TOO_FEW_COLUMNS, actual_columns, csv_row, error_info, row_byte_position,
		                byte_pos, options, how_to_fix_it, current_path);
	}
}

CSVError CSVError::InvalidUTF8(const CSVReaderOptions &options, idx_t current_column, LinesPerBoundary error_info,
                               std::string &csv_row, idx_t row_byte_position, optional_idx byte_position,
                               const String &current_path) {
	return CSVError(
	    absl::StrCat("Invalid unicode (byte sequence mismatch) detected. This file is not ", options.encoding,
	                 " encoded.\n"),
	    INVALID_ENCODING, current_column, csv_row, error_info, row_byte_position, byte_position, options,
	    "Possible Solution: Set the correct encoding, if available, to read this CSV File (e.g., encoding='UTF-16')\n"
	    "Possible Solution: Enable ignore errors (ignore_errors=true) to skip this row\n",
	    current_path);
}

bool CSVErrorHandler::PrintLineNumber(const CSVError &error) const {
	if (!print_line) {
		return false;
	}
	if (!error.sqlstate.empty()) {
		return true;
	}
	switch (error.type) {
	case CAST_ERROR:
	case UNTERMINATED_QUOTES:
	case TOO_FEW_COLUMNS:
	case TOO_MANY_COLUMNS:
	case MAXIMUM_LINE_SIZE:
	case NULLPADDED_QUOTED_NEW_VALUE:
	case INVALID_ENCODING:
		return true;
	default:
		return false;
	}
}

bool CSVErrorHandler::CanGetLine(idx_t boundary_index) {
	return lines.Known(boundary_index);
}

idx_t CSVErrorHandler::GetLineInternal(const LinesPerBoundary &error_info) {
	return lines.Line(error_info.boundary_idx, error_info.lines_in_batch);
}

} // namespace duckdb
