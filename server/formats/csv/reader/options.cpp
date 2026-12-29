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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <set>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("read_csv: the 'columns' option specifies ", columns_types.size(),
              " column(s), but 'types'/'dtypes'/'column_types' specifies ",
              override_types.size(),
              " type(s). When both are provided they must agree. Consider "
              "removing the 'type' option."));
  }
  for (idx_t i = 0; i < override_types.size(); i++) {
    if (columns_types[i] != override_types[i]) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("read_csv: column type mismatch at position ", i + 1,
                ": 'columns' specifies '", columns_types[i].ToString(),
                "' but 'types'/'dtypes'/'column_types' specifies '",
                override_types[i].ToString(),
                "'. When both are provided they must agree. Consider removing "
                "the 'type' option."));
    }
  }
}

}  // namespace

void CSVReaderOptions::SetHeader(bool input) {
  this->dialect_options.header.Set(input);
}

idx_t CSVReaderOptions::GetSkipRows() const {
  return NumericCast<idx_t>(this->dialect_options.skip_rows.GetValue());
}

void CSVReaderOptions::SetDelimiter(const std::string& input) {
  if (this->dialect_options.state_machine_options.delimiter.IsSetByUser()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("CSV Reader function option delim and sep are "
                            "aliases, only one can be supplied"));
  }
  this->dialect_options.state_machine_options.delimiter.Set(input);
}

void CSVReaderOptions::SetRFC4180(bool input) {
  this->dialect_options.state_machine_options.strict_mode.Set(input);
}

bool CSVReaderOptions::IgnoreErrors() const {
  // a rejects table and a REJECT_LIMIT both need the skipped rows materialized:
  // one to store them, the other to count them against the limit
  return ignore_errors.GetValue() && !store_rejects.GetValue() &&
         RejectTolerance() == 0;
}

idx_t CSVReaderOptions::RejectTolerance() const {
  // with a rejects table the limit caps what we record there (DuckDB); without
  // one there is nothing to cap, so it is PG's REJECT_LIMIT: how many skipped
  // rows we tolerate before failing
  if (store_rejects.GetValue()) {
    return 0;
  }
  return rejects_limit;
}

void CSVReaderOptions::SetDateFormat(LogicalTypeId type,
                                     const std::string& format,
                                     bool read_format) {
  std::string error;
  if (!format.empty()) {
    if (read_format) {
      StrpTimeFormat strpformat;
      error = StrTimeFormat::ParseFormatSpecifier(format, strpformat);
      dialect_options.date_format[type].Set(strpformat);
    } else {
      write_date_format[type] = Value(format);
    }
    if (!error.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                      ERR_MSG("Could not parse DATEFORMAT: ", error));
    }
  }
}

void CSVReaderOptions::SetReadOption(
  const Identifier& loption, const Value& value,
  std::span<const Identifier> expected_names) {
  ApplyOption(ParseCopyOption(CopyDialect::ForDuckDB(true), loption,
                              std::span(&value, 1)),
              loption, expected_names, false);
}

void CSVReaderOptions::ApplyOption(const CsvOptionValue& option,
                                   const Identifier& key,
                                   std::span<const Identifier> expected_names,
                                   bool write) {
  auto& state = dialect_options.state_machine_options;
  switch (option.id) {
    case CopyOptionId::DELIMITER:
      SetDelimiter(option.text);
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
      if (write) {
        write_newline = option.text;
      } else {
        state.new_line.Set(option.new_line);
      }
      break;
    case CopyOptionId::HEADER:
      SetHeader(option.flag);
      break;
    case CopyOptionId::NULL_STR:
      null_str = option.texts;
      break;
    case CopyOptionId::COMPRESSION:
      compression = option.compression;
      break;
    case CopyOptionId::STRICT_MODE:
      SetRFC4180(option.flag);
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Buffer Size of ", buffer_size_option.GetValue(),
                  " must be a higher value than the maximum line size ",
                  maximum_line_size.GetValue()));
      }
      break;
    case CopyOptionId::DATE_FORMAT:
      SetDateFormat(LogicalTypeId::DATE, option.text, !write);
      break;
    case CopyOptionId::TIMESTAMP_FORMAT:
      SetDateFormat(LogicalTypeId::TIMESTAMP, option.text, !write);
      if (write) {
        SetDateFormat(LogicalTypeId::TIMESTAMP_TZ, option.text, false);
      }
      break;
    case CopyOptionId::IGNORE_ERRORS:
      ignore_errors.Set(option.flag);
      break;
    case CopyOptionId::BUFFER_SIZE:
      buffer_size_option.Set(NumericCast<idx_t>(option.number));
      if (maximum_line_size.IsSetByUser() &&
          maximum_line_size.GetValue() > buffer_size_option.GetValue()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Buffer Size of ", buffer_size_option.GetValue(),
                  " must be a higher value than the maximum line size ",
                  maximum_line_size.GetValue()));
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
        (not_null ? force_not_null : force_null) = CopyColumnMask(
          option.columns, expected_names, key, CopyDialectKind::DUCKDB_CSV);
      } else {
        (not_null ? force_not_null_columns : force_null_columns) =
          option.columns;
      }
      break;
    }
    case CopyOptionId::FORCE_QUOTE:
      force_quote = CopyColumnMask(option.columns, name_list, key,
                                   CopyDialectKind::DUCKDB_CSV);
      break;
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
      if (option.flag) {
        thousands_separator = option.byte;
      }
      break;
    case CopyOptionId::PREFIX:
      prefix = option.text;
      break;
    case CopyOptionId::SUFFIX:
      suffix = option.text;
      break;
    case CopyOptionId::COMPRESSION_LEVEL:
      compression_level = option.number;
      break;
    default:
      break;
  }
}

void CSVReaderOptions::SetWriteOption(const Identifier& loption,
                                      const Value& value) {
  ApplyOption(ParseCopyOption(CopyDialect::ForDuckDB(false), loption, {value}),
              loption, name_list, true);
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

std::string CSVReaderOptions::ToString(
  std::string_view current_file_path) const {
  auto& delimiter = dialect_options.state_machine_options.delimiter;
  auto& quote = dialect_options.state_machine_options.quote;
  auto& escape = dialect_options.state_machine_options.escape;
  auto& comment = dialect_options.state_machine_options.comment;
  auto& new_line = dialect_options.state_machine_options.new_line;
  auto& strict_mode = dialect_options.state_machine_options.strict_mode;
  auto& skip_rows = dialect_options.skip_rows;

  auto& header = dialect_options.header;
  auto& date_format = dialect_options.date_format.at(LogicalType::DATE);
  auto& timestamp_format =
    dialect_options.date_format.at(LogicalType::TIMESTAMP);
  return absl::StrCat(
    "  file = ", current_file_path, "\n  delimiter = ", delimiter.FormatValue(),
    " ", delimiter.FormatSet(), "\n  quote = ", quote.FormatValue(), " ",
    quote.FormatSet(), "\n  escape = ", escape.FormatValue(), " ",
    escape.FormatSet(), "\n  new_line = ", new_line.FormatValue(), " ",
    new_line.FormatSet(), "\n  header = ", header.FormatValue(), " ",
    header.FormatSet(), "\n  skip_rows = ", skip_rows.FormatValue(), " ",
    skip_rows.FormatSet(), "\n  comment = ", comment.FormatValue(), " ",
    comment.FormatSet(), "\n  strict_mode = ", strict_mode.FormatValue(), " ",
    strict_mode.FormatSet(), "\n  date_format = ", date_format.FormatValue(),
    " ", date_format.FormatSet(),
    "\n  timestamp_format = ", timestamp_format.FormatValue(), " ",
    timestamp_format.FormatSet(), "\n  null_padding = ", null_padding,
    "\n  sample_size = ", sample_size_chunks * STANDARD_VECTOR_SIZE,
    "\n  ignore_errors = ", ignore_errors.FormatValue(),
    "\n  all_varchar = ", all_varchar, "\n", sniffer_user_mismatch_error);
}

static uint8_t GetCandidateSpecificity(const LogicalType& candidate_type) {
  //! Const ht with accepted auto_types and their weights in specificity
  const irs::containers::FlatHashMap<uint8_t, uint8_t>
    auto_type_candidates_specificity{
      {static_cast<uint8_t>(LogicalTypeId::VARCHAR), 0},
      {static_cast<uint8_t>(LogicalTypeId::DOUBLE), 1},
      {static_cast<uint8_t>(LogicalTypeId::FLOAT), 2},
      {static_cast<uint8_t>(LogicalTypeId::DECIMAL), 3},
      {static_cast<uint8_t>(LogicalTypeId::BIGNUM), 4},
      {static_cast<uint8_t>(LogicalTypeId::HUGEINT), 5},
      {static_cast<uint8_t>(LogicalTypeId::BIGINT), 6},
      {static_cast<uint8_t>(LogicalTypeId::INTEGER), 7},
      {static_cast<uint8_t>(LogicalTypeId::SMALLINT), 8},
      {static_cast<uint8_t>(LogicalTypeId::TINYINT), 9},
      {static_cast<uint8_t>(LogicalTypeId::TIMESTAMP_TZ), 10},
      {static_cast<uint8_t>(LogicalTypeId::TIMESTAMP), 11},
      {static_cast<uint8_t>(LogicalTypeId::DATE), 12},
      {static_cast<uint8_t>(LogicalTypeId::TIME), 13},
      {static_cast<uint8_t>(LogicalTypeId::BOOLEAN), 14},
      {static_cast<uint8_t>(LogicalTypeId::SQLNULL), 15}};

  auto id = static_cast<uint8_t>(candidate_type.id());
  auto it = auto_type_candidates_specificity.find(id);
  if (it == auto_type_candidates_specificity.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Auto Type Candidate of type ",
                            magic_enum::enum_name(candidate_type.id()),
                            " is not accepted as a valid input"));
  }
  return it->second;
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The delimiter option cannot contain a newline character."));
  }
  const auto newline = [](char value) {
    return value == '\n' || value == '\r';
  };
  if (newline(dialect.quote.GetValue())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("The quote option cannot be a newline character."));
  }
  if (newline(dialect.escape.GetValue())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The escape option cannot be a newline character."));
  }
  if (newline(dialect.comment.GetValue())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The comment option cannot be a newline character."));
  }
  if (rejects_table_name.IsSetByUser() && !store_rejects.GetValue() &&
      store_rejects.IsSetByUser()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("REJECTS_TABLE option is only supported when "
                            "store_rejects is not manually set to false"));
  }
  if (rejects_scan_name.IsSetByUser() && !store_rejects.GetValue() &&
      store_rejects.IsSetByUser()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("REJECTS_SCAN option is only supported when "
                            "store_rejects is not manually set to false"));
  }
  if (rejects_scan_name.IsSetByUser() || rejects_table_name.IsSetByUser()) {
    // Ensure we set store_rejects to true automagically
    store_rejects.Set(true, false);
  }
  // Validate rejects_table options
  if (store_rejects.GetValue()) {
    if (!ignore_errors.GetValue() && ignore_errors.IsSetByUser()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("STORE_REJECTS option is only supported when "
                              "IGNORE_ERRORS is not manually set to false"));
    }
    // Ensure we set ignore errors to true automagically
    ignore_errors.Set(true, false);
    if (file_options.union_by_name) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("REJECTS_TABLE option is not supported when "
                              "UNION_BY_NAME is set to true"));
    }
  }
  // Validate CSV Buffer and max_line_size do not conflict.
  if (buffer_size_option.IsSetByUser() && maximum_line_size.IsSetByUser()) {
    if (buffer_size_option.GetValue() < maximum_line_size.GetValue()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("BUFFER_SIZE option was set to ", buffer_size_option.GetValue(),
                ", while MAX_LINE_SIZE was set to ",
                maximum_line_size.GetValue(),
                ". BUFFER_SIZE must have always be set to value bigger than "
                "MAX_LINE_SIZE"));
    }
  } else if (maximum_line_size.IsSetByUser() &&
             maximum_line_size.GetValue() > max_line_size_default) {
    // If the max line size is set by the user and bigger than we have by
    // default, we make it part of our buffer size decision.
    idx_t buffer_size;
    if (!TryMultiplyOperator::Operation<idx_t, idx_t, idx_t>(
          CSVBuffer::ROWS_PER_BUFFER, maximum_line_size.GetValue(),
          buffer_size)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("MAX_LINE_SIZE option was set to ",
                maximum_line_size.GetValue(), ", which is too large"));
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("read_csv column_names/names can only be supplied once"));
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("read_csv auto_types requires a list as input"));
    }
    auto& list_children = ListValue::GetChildren(val);
    if (list_children.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("auto_type_candidates requires at least one type"));
    }
    for (auto& child : list_children) {
      const auto candidate_type = TypeOfOption(context, child);
      if (!candidate_type) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG(
            "auto_type_candidates requires a type specification as string"));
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("read_csv column_names/names can only be supplied once"));
    }
    if (val.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("read_csv ", SQLQuotedIdentifier::ToString(key),
                              " cannot be NULL"));
    }
    auto& children = ListValue::GetChildren(val);
    for (auto& child : children) {
      if (child.IsNull()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("read_csv ", SQLQuotedIdentifier::ToString(key),
                                " parameter cannot have a NULL value"));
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("read_csv ", SQLQuotedIdentifier::ToString(key),
                  " cannot have empty (or all whitespace) value"));
      }
      if (column_names.find(name) != column_names.end()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
          ERR_MSG("read_csv ", SQLQuotedIdentifier::ToString(key),
                  " must have unique values. ",
                  SQLQuotedIdentifier::ToString(name), " is repeated."));
      }
      column_names.insert(name);
    }
  } else if (key == "column_types" || key == "types" || key == "dtypes") {
    auto& child_type = val.type();
    if (child_type.id() != LogicalTypeId::STRUCT &&
        child_type.id() != LogicalTypeId::LIST) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("read_csv ", SQLQuotedIdentifier::ToString(key),
                              " requires a struct or list as input"));
    }
    if (!columns_set && !sql_type_list.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(
          "read_csv column_types/types/dtypes can only be supplied once"));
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("read_csv ", SQLQuotedIdentifier::ToString(key),
                  by_name ? " requires a type specification as string"
                          : " requires a list of types (varchar) as input"));
      }
      if (type->id() == LogicalTypeId::UNBOUND) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
          ERR_MSG("Unrecognized type \"", children[i].ToString(),
                  "\" for read_csv ", SQLQuotedIdentifier::ToString(key),
                  " definition"));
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Unsupported parameter for files_to_sniff: value "
                              "must be -1 for all files or higher than one."));
    }
  } else if (key == "normalize_names") {
    normalize_names = CopyOptionBool(val, key);
  } else {
    SetReadOption(key, val, name_list);
  }
}

}  // namespace duckdb
