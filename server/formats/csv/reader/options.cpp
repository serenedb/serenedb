////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/csv/reader/options.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <set>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/size.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/planner/bind_helpers.hpp"

namespace duckdb {
namespace {

void VerifyTypeListsMatch(std::span<const LogicalType> columns_types,
                          std::span<const LogicalType> override_types) {
  if (columns_types.size() != override_types.size()) {
    throw BinderException(
      "read_csv: the 'columns' option specifies %d column(s), but "
      "'types'/'dtypes'/'column_types' "
      "specifies %d type(s). When both are provided they must agree. "
      "Consider removing the 'type' option.",
      columns_types.size(), override_types.size());
  }
  for (idx_t i = 0; i < override_types.size(); i++) {
    if (columns_types[i] != override_types[i]) {
      throw BinderException(
        "read_csv: column type mismatch at position %d: 'columns' specifies "
        "'%s' but "
        "'types'/'dtypes'/'column_types' specifies '%s'. When both are "
        "provided they must agree. "
        "Consider removing the 'type' option.",
        i + 1, columns_types[i].ToString(), override_types[i].ToString());
    }
  }
}

void NotInside(std::string_view mark, std::string_view text,
               std::string_view mark_name, std::string_view text_name) {
  if (!mark.empty() && text.contains(mark)) {
    throw BinderException(
      "%s must not appear in the %s specification and vice versa", mark_name,
      text_name);
  }
}

std::string_view MarkText(const char& mark) {
  return {&mark, mark == '\0' ? 0UZ : 1UZ};
}

}  // namespace

void CSVReaderOptions::CheckMarks() const {
  NotInside(MarkText(thousands_separator), decimal_separator, "THOUSANDS",
            "DECIMAL_SEPARATOR");
  if (copy && !auto_detect) {
    return;
  }
  const auto& marks = dialect_options.state_machine_options;
  const std::string_view delimiter = marks.delimiter.GetValue();
  const auto quote = MarkText(marks.quote.GetValue());
  const auto escape = MarkText(marks.escape.GetValue());
  const auto comment = MarkText(marks.comment.GetValue());
  NotInside(quote, delimiter, "QUOTE", "DELIMITER");
  NotInside(escape, delimiter, "ESCAPE", "DELIMITER");
  NotInside(comment, quote, "COMMENT", "QUOTE");
  NotInside(comment, delimiter, "COMMENT", "DELIMITER");
  for (const std::string_view null : null_str) {
    NotInside(delimiter, null, "DELIMITER", "NULL");
    NotInside(quote, null, "QUOTE", "NULL");
    const bool sequence = !marks.strict_mode.GetValue() && null.size() == 2 &&
                          null.starts_with(escape) && null[1] != '\0';
    if (!escape_sequences && !sequence) {
      NotInside(escape, null, "ESCAPE", "NULL");
    }
  }
}

bool CSVReaderOptions::SkipsSilently() const {
  return ignore_errors.GetValue() && !store_rejects.GetValue() &&
         RejectTolerance() == 0 && log_verbosity == CopyLogVerbosity::SILENT;
}

idx_t CSVReaderOptions::RejectTolerance() const {
  if (reject_limit != 0) {
    return reject_limit;
  }
  return store_rejects.GetValue() ? 0 : rejects_limit;
}

void CSVReaderOptions::SetDateFormat(LogicalTypeId type,
                                     std::string_view format) {
  if (format.empty()) {
    return;
  }
  StrpTimeFormat strpformat;
  const auto error = StrTimeFormat::ParseFormatSpecifier(format, strpformat);
  if (!error.empty()) {
    throw InvalidInputException("Could not parse DATEFORMAT: %s", error);
  }
  dialect_options.date_format[type].Set(strpformat);
}

void CSVReaderOptions::ApplyOption(const CsvOptionValue& option,
                                   std::span<const Identifier> expected_names) {
  auto& state = dialect_options.state_machine_options;
  if (Given(option.id)) {
    if (option.id == CopyOptionId::DELIMITER) {
      throw BinderException(
        "CSV Reader function option delim and sep are aliases, only one can be "
        "supplied");
    }
    throw BinderException(
      "CSV Reader function option %s was already supplied under another name",
      option.key);
  }
  given |= uint64_t{1} << std::to_underlying(option.id);
  switch (option.id) {
    case CopyOptionId::DELIMITER:
      state.delimiter.Set(option.text);
      break;
    case CopyOptionId::QUOTE:
      state.quote.Set(option.byte);
      break;
    case CopyOptionId::ESCAPE:
      state.escape.Set(option.byte);
      break;
    case CopyOptionId::COMMENT:
      state.comment.Set(option.byte);
      break;
    case CopyOptionId::NEW_LINE:
      state.new_line.Set(option.new_line);
      break;
    case CopyOptionId::HEADER:
      SetHeader(option.flag);
      header_match = option.match;
      break;
    case CopyOptionId::DEFAULT_STR:
      has_default = true;
      default_str = option.text;
      break;
    case CopyOptionId::QUOTING:
      postgres_quoting = option.rendering == ValueRendering::POSTGRES;
      break;
    case CopyOptionId::ON_ERROR:
      skip_bad_values = option.flag;
      break;
    case CopyOptionId::REJECT_LIMIT:
      reject_limit = NumericCast<idx_t>(option.number);
      break;
    case CopyOptionId::LOG_VERBOSITY:
      log_verbosity = option.verbosity;
      break;
    case CopyOptionId::NULL_STR:
      null_str = option.texts;
      break;
    case CopyOptionId::COMPRESSION:
      compression = option.compression;
      break;
    case CopyOptionId::STRICT_MODE:
      state.strict_mode.Set(option.flag);
      break;
    case CopyOptionId::AUTO_DETECT:
      auto_detect = option.flag;
      break;
    case CopyOptionId::SAMPLE_SIZE:
      if (option.number == -1) {
        sample_size_chunks = std::numeric_limits<idx_t>::max();
      } else {
        sample_size_chunks =
          NumericCast<idx_t>(option.number / STANDARD_VECTOR_SIZE);
        if (option.number % STANDARD_VECTOR_SIZE != 0) {
          sample_size_chunks++;
        }
      }
      break;
    case CopyOptionId::SKIP:
      dialect_options.skip_rows.Set(NumericCast<idx_t>(option.number));
      break;
    case CopyOptionId::MAX_LINE_SIZE:
      maximum_line_size.Set(NumericCast<idx_t>(option.number));
      if (buffer_size_option.IsSetByUser() &&
          maximum_line_size.GetValue() > buffer_size_option.GetValue()) {
        throw InvalidInputException(
          "Buffer Size of %d must be a higher value than the maximum line size "
          "%d",
          buffer_size_option.GetValue(), maximum_line_size.GetValue());
      }
      break;
    case CopyOptionId::DATE_FORMAT:
      SetDateFormat(LogicalTypeId::DATE, option.text);
      break;
    case CopyOptionId::TIMESTAMP_FORMAT:
      SetDateFormat(LogicalTypeId::TIMESTAMP, option.text);
      break;
    case CopyOptionId::IGNORE_ERRORS:
      ignore_errors.Set(option.flag);
      break;
    case CopyOptionId::BUFFER_SIZE:
      buffer_size_option.Set(NumericCast<idx_t>(option.number));
      if (maximum_line_size.IsSetByUser() &&
          maximum_line_size.GetValue() > buffer_size_option.GetValue()) {
        throw InvalidInputException(
          "Buffer Size of %d must be a higher value than the maximum line size "
          "%d",
          buffer_size_option.GetValue(), maximum_line_size.GetValue());
      }
      maximum_line_size.Set(buffer_size_option.GetValue(), false);
      break;
    case CopyOptionId::DECIMAL_SEPARATOR:
      decimal_separator = option.text;
      break;
    case CopyOptionId::NULL_PADDING:
      null_padding = option.flag;
      break;
    case CopyOptionId::PARALLEL:
      parallel = option.flag;
      break;
    case CopyOptionId::RENDERING:
      rendering = option.rendering;
      break;
    case CopyOptionId::ALLOW_QUOTED_NULLS:
      allow_quoted_nulls = option.flag;
      break;
    case CopyOptionId::STORE_REJECTS:
      store_rejects.Set(option.flag);
      break;
    case CopyOptionId::FORCE_NOT_NULL:
    case CopyOptionId::FORCE_NULL: {
      const bool not_null = option.id == CopyOptionId::FORCE_NOT_NULL;
      if (!expected_names.empty()) {
        (not_null ? force_not_null : force_null) =
          CopyColumnMask(option.columns, expected_names, option.key,
                         CopyDialectKind::DUCKDB_CSV);
      } else {
        (not_null ? force_not_null_columns : force_null_columns) =
          option.columns;
      }
      break;
    }
    case CopyOptionId::ESCAPE_SEQUENCES:
      escape_sequences = option.flag;
      break;
    case CopyOptionId::REJECTS_TABLE:
      rejects_table_name.Set(option.text);
      break;
    case CopyOptionId::REJECTS_SCAN:
      rejects_scan_name.Set(option.text);
      break;
    case CopyOptionId::REJECTS_LIMIT:
      rejects_limit = NumericCast<idx_t>(option.number);
      break;
    case CopyOptionId::REJECTS_LINE_SIZE_LIMIT:
      rejects_line_size_limit = NumericCast<idx_t>(option.number);
      break;
    case CopyOptionId::ENCODING:
      encoding = option.text;
      break;
    case CopyOptionId::UTF8_VALIDATION:
      utf8_validation = option.utf8;
      break;
    case CopyOptionId::THOUSANDS:
      thousands_separator = option.byte;
      break;
    default:
      break;
  }
}

bool CSVReaderOptions::WasTypeManuallySet(idx_t i) const {
  if (i >= was_type_manually_set.size()) {
    return false;
  }
  return was_type_manually_set[i];
}

std::vector<optional_idx> CSVReaderOptions::TypesByName(
  const std::vector<Identifier>& names) const {
  std::vector<optional_idx> types(names.size());
  if (sql_types_per_column.empty()) {
    return types;
  }
  const NameIndex known{names};
  for (const auto& [written, type] : sql_types_per_column) {
    const auto column = known.FindListed(written);
    if (!column) {
      continue;
    }
    if (types[column.position].IsValid()) {
      ThrowListedTwice(column.name, "COLUMN_TYPES");
    }
    types[column.position] = type;
  }
  return types;
}

bool CSVReaderOptions::DeclaresType(const std::vector<Identifier>& names,
                                    idx_t column) const {
  const std::string_view name = names[column].GetIdentifierName();
  return absl::c_any_of(sql_types_per_column,
                        [&](const auto& declared) {
                          return absl::EqualsIgnoreCase(
                            declared.first.GetIdentifierName(), name);
                        }) &&
         TypesByName(names)[column].IsValid();
}

std::string CSVReaderOptions::ToString(
  std::string_view current_file_path) const {
  static constexpr size_t kUsualSize = 512;
  const auto& marks = dialect_options.state_machine_options;
  std::string result;
  result.reserve(current_file_path.size() + kUsualSize);
  absl::StrAppend(&result, "  file = ", current_file_path);
  const auto add = [&](std::string_view name, const auto& option) {
    absl::StrAppend(&result, "\n  ", name, " = ", option.FormatValue(), " ",
                    option.FormatSet());
  };
  add("delimiter", marks.delimiter);
  add("quote", marks.quote);
  add("escape", marks.escape);
  add("new_line", marks.new_line);
  add("header", dialect_options.header);
  add("skip_rows", dialect_options.skip_rows);
  add("comment", marks.comment);
  add("strict_mode", marks.strict_mode);
  add("date_format", dialect_options.date_format.at(LogicalType::DATE));
  add("timestamp_format",
      dialect_options.date_format.at(LogicalType::TIMESTAMP));
  absl::StrAppend(
    &result, "\n  null_padding = ", null_padding,
    "\n  sample_size = ", sample_size_chunks * STANDARD_VECTOR_SIZE,
    "\n  ignore_errors = ", ignore_errors.FormatValue(),
    "\n  all_varchar = ", all_varchar, "\n", sniffer_user_mismatch_error);
  return result;
}

static uint8_t GetCandidateSpecificity(const LogicalType& candidate_type) {
  //! The types that can be sniffed, from the least to the most specific
  using enum LogicalTypeId;
  static constexpr LogicalTypeId kBySpecificity[] = {
    VARCHAR, DOUBLE,  FLOAT,    DECIMAL, BIGNUM,       HUGEINT,
    BIGINT,  INTEGER, SMALLINT, TINYINT, TIMESTAMP_TZ, TIMESTAMP,
    DATE,    TIME,    BOOLEAN,  SQLNULL,
  };
  const auto* const found = absl::c_find(kBySpecificity, candidate_type.id());
  if (found == std::end(kBySpecificity)) {
    throw BinderException(
      "Auto Type Candidate of type %s is not accepted as a valid input",
      magic_enum::enum_name(candidate_type.id()));
  }
  return static_cast<uint8_t>(found - std::begin(kBySpecificity));
}

bool StoreUserDefinedParameter(const Identifier& option) {
  if (option == "column_types" || option == "types" || option == "dtypes" ||
      option == "auto_detect" || option == "auto_type_candidates" ||
      option == "columns" || option == "names") {
    // We don't store options related to types, names and auto-detection since
    // these are either irrelevant to our prompt or are covered by the columns
    // option.
    return false;
  }
  return true;
}

void CSVReaderOptions::Verify(MultiFileOptions& file_options) {
  const auto& dialect = dialect_options.state_machine_options;
  if (dialect.delimiter.GetValue().find_first_of("\r\n") != std::string::npos) {
    throw InvalidInputException(
      "The delimiter option cannot contain a newline character.");
  }
  const auto newline = [](char value) {
    return value == '\n' || value == '\r';
  };
  if (newline(dialect.quote.GetValue())) {
    throw InvalidInputException(
      "The quote option cannot be a newline character.");
  }
  if (newline(dialect.escape.GetValue())) {
    throw InvalidInputException(
      "The escape option cannot be a newline character.");
  }
  if (newline(dialect.comment.GetValue())) {
    throw InvalidInputException(
      "The comment option cannot be a newline character.");
  }
  if (rejects_table_name.IsSetByUser() && !store_rejects.GetValue() &&
      store_rejects.IsSetByUser()) {
    throw BinderException(
      "REJECTS_TABLE option is only supported when store_rejects is not "
      "manually set to false");
  }
  if (rejects_scan_name.IsSetByUser() && !store_rejects.GetValue() &&
      store_rejects.IsSetByUser()) {
    throw BinderException(
      "REJECTS_SCAN option is only supported when store_rejects is not "
      "manually set to false");
  }
  if (rejects_scan_name.IsSetByUser() || rejects_table_name.IsSetByUser()) {
    // Ensure we set store_rejects to true automagically
    store_rejects.Set(true, false);
  }
  // Validate rejects_table options
  if (store_rejects.GetValue()) {
    if (!ignore_errors.GetValue() && ignore_errors.IsSetByUser()) {
      throw BinderException(
        "STORE_REJECTS option is only supported when IGNORE_ERRORS is not "
        "manually set to false");
    }
    // Ensure we set ignore errors to true automagically
    ignore_errors.Set(true, false);
    if (file_options.union_by_name) {
      throw BinderException(
        "REJECTS_TABLE option is not supported when UNION_BY_NAME is set to "
        "true");
    }
  }
  // Validate CSV Buffer and max_line_size do not conflict.
  if (buffer_size_option.IsSetByUser() && maximum_line_size.IsSetByUser()) {
    if (buffer_size_option.GetValue() < maximum_line_size.GetValue()) {
      throw BinderException(
        "BUFFER_SIZE option was set to %d, while MAX_LINE_SIZE was set to %d. "
        "BUFFER_SIZE "
        "must have always be set to value bigger than MAX_LINE_SIZE",
        buffer_size_option.GetValue(), maximum_line_size.GetValue());
    }
  } else if (maximum_line_size.IsSetByUser() &&
             maximum_line_size.GetValue() > max_line_size_default) {
    // If the max line size is set by the user and bigger than we have by
    // default, we make it part of our buffer size decision.
    idx_t buffer_size;
    if (!TryMultiplyOperator::Operation<idx_t, idx_t, idx_t>(
          CSVBuffer::ROWS_PER_BUFFER, maximum_line_size.GetValue(),
          buffer_size)) {
      throw BinderException(
        "MAX_LINE_SIZE option was set to %d, which is too large",
        maximum_line_size.GetValue());
    }
    buffer_size_option.Set(buffer_size, false);
  }
}

std::string CSVReaderOptions::GetUserDefinedParameters() const {
  return absl::StrJoin(user_defined_parameters, ", ",
                       [](std::string* out, const auto& udf_parameter) {
                         absl::StrAppend(
                           out, udf_parameter.first.GetIdentifierName(), "=",
                           udf_parameter.second);
                       });
}

void CSVReaderOptions::FromNamedParameters(const named_argument_map_t& in,
                                           ClientContext& context,
                                           MultiFileOptions& file_options) {
  for (auto& kv : in) {
    if (MultiFileReader().ParseOption(kv.first, kv.second, file_options,
                                      context)) {
      continue;
    }
    ParseOption(context, kv.first, kv.second);
  }
}

void CSVReaderOptions::ParseOption(ClientContext& context,
                                   const Identifier& key, const Value& val) {
  // skip variables that are specific to auto-detection
  if (StoreUserDefinedParameter(key)) {
    user_defined_parameters[key] = val.ToSQLString();
  }
  if (key == "columns") {
    if (!name_list.empty()) {
      throw BinderException(
        "read_csv column_names/names can only be supplied once");
    }
    columns_set = true;
    std::vector<Identifier> parsed_names;
    std::vector<LogicalType> parsed_types;
    ParseColumnsParameter(context, val, "read_csv", parsed_names, parsed_types);
    identifier_map_t<idx_t> parsed_types_per_column;
    for (idx_t i = 0; i < parsed_names.size(); i++) {
      parsed_types_per_column[parsed_names[i]] = i;
    }
    // If types were already set by 'types'/'dtypes'/'column_types', verify they
    // match
    if (!sql_type_list.empty()) {
      VerifyTypeListsMatch(parsed_types, sql_type_list);
    }
    name_list = std::move(parsed_names);
    sql_type_list = std::move(parsed_types);
    sql_types_per_column = std::move(parsed_types_per_column);
  } else if (key == "auto_type_candidates") {
    auto_type_candidates.clear();
    std::map<uint8_t, LogicalType> candidate_types;
    // We always have the extremes of Null and Varchar, so we can default to
    // varchar if the sniffer is not able to confidently detect that column type
    candidate_types[GetCandidateSpecificity(LogicalType::VARCHAR)] =
      LogicalType::VARCHAR;
    candidate_types[GetCandidateSpecificity(LogicalType::SQLNULL)] =
      LogicalType::SQLNULL;

    auto& child_type = val.type();
    if (child_type.id() != LogicalTypeId::LIST) {
      throw BinderException("read_csv auto_types requires a list as input");
    }
    auto& list_children = ListValue::GetChildren(val);
    if (list_children.empty()) {
      throw BinderException("auto_type_candidates requires at least one type");
    }
    for (auto& child : list_children) {
      const auto candidate_type = TypeOfOption(context, child);
      if (!candidate_type) {
        throw BinderException(
          "auto_type_candidates requires a type specification as string");
      }
      candidate_types[GetCandidateSpecificity(*candidate_type)] =
        *candidate_type;
    }
    for (auto& candidate_type : candidate_types) {
      auto_type_candidates.emplace_back(candidate_type.second);
    }
  } else if (key == "column_names" || key == "names") {
    identifier_set_t column_names;
    if (!name_list.empty()) {
      throw BinderException(
        "read_csv column_names/names can only be supplied once");
    }
    if (val.IsNull()) {
      throw BinderException("read_csv %s cannot be NULL", key);
    }
    auto& children = ListValue::GetChildren(val);
    for (auto& child : children) {
      if (child.IsNull()) {
        throw BinderException("read_csv %s parameter cannot have a NULL value",
                              key);
      }
      name_list.emplace_back(StringValue::Get(child));
    }
    for (auto& name : name_list) {
      bool empty = true;
      for (auto& c : name.GetIdentifierName()) {
        if (!absl::ascii_isspace(c)) {
          empty = false;
          break;
        }
      }
      if (empty) {
        throw BinderException(
          "read_csv %s cannot have empty (or all whitespace) value", key);
      }
      if (column_names.find(name) != column_names.end()) {
        throw BinderException(
          "read_csv %s must have unique values. %s is repeated.", key, name);
      }
      column_names.insert(name);
    }
  } else if (key == "column_types" || key == "types" || key == "dtypes") {
    auto& child_type = val.type();
    if (child_type.id() != LogicalTypeId::STRUCT &&
        child_type.id() != LogicalTypeId::LIST) {
      throw BinderException("read_csv %s requires a struct or list as input",
                            key);
    }
    if (!columns_set && !sql_type_list.empty()) {
      throw BinderException(
        "read_csv column_types/types/dtypes can only be supplied once");
    }

    // Parse into temporary lists first
    std::vector<LogicalType> parsed_types;
    identifier_map_t<idx_t> parsed_types_per_column;
    const bool by_name = child_type.id() == LogicalTypeId::STRUCT;
    const auto& children =
      by_name ? StructValue::GetChildren(val) : ListValue::GetChildren(val);
    parsed_types.reserve(children.size());
    for (idx_t i = 0; i < children.size(); i++) {
      auto type = TypeOfOption(context, children[i]);
      if (!type) {
        throw BinderException(
          by_name ? "read_csv %s requires a type specification as string"
                  : "read_csv %s requires a list of types (varchar) as input",
          key);
      }
      if (type->id() == LogicalTypeId::UNBOUND) {
        throw BinderException(
          "Unrecognized type \"%s\" for read_csv %s definition",
          children[i].ToString(), key);
      }
      parsed_types.push_back(*std::move(type));
      if (by_name) {
        parsed_types_per_column[StructType::GetChildName(child_type, i)] = i;
      }
    }

    // If columns already set sql_type_list, verify they match but keep columns'
    // mappings
    if (columns_set && !sql_type_list.empty()) {
      VerifyTypeListsMatch(sql_type_list, parsed_types);
    } else {
      sql_type_list = std::move(parsed_types);
      if (!parsed_types_per_column.empty()) {
        sql_types_per_column = std::move(parsed_types_per_column);
      }
    }
  } else if (key == "all_varchar") {
    all_varchar = CopyOptionBool(val, key);
  } else if (key == "files_to_sniff") {
    files_to_sniff = CopyOptionInteger(val, key);
    if (files_to_sniff < 1 && files_to_sniff != -1) {
      throw BinderException(
        "Unsupported parameter for files_to_sniff: value must be -1 for all "
        "files or higher than one.");
    }
  } else if (key == "normalize_names") {
    normalize_names = CopyOptionBool(val, key);
  } else {
    ApplyOption(ParseReadCsvOption(key, val), name_list);
  }
}

}  // namespace duckdb
