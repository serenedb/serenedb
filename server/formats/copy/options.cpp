////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/copy/options.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/formats/values/parse_integer.hpp"
#include "server/function/binder.hpp"
#include "server/parser/sql_utils.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {
namespace {

constexpr std::string_view TEXT_RESERVED =
  "\\.abcdefghijklmnopqrstuvwxyz0123456789";

constexpr std::string_view UNSUPPORTED_POSTGRES_ENCODINGS[] = {
  "big5",         "euccn",    "eucjis2004", "eucjp",    "euckr",
  "euctw",        "gb18030",  "gbk",        "iso88595", "iso88596",
  "iso88597",     "iso88598", "johab",      "koi8r",    "koi8u",
  "latin2",       "latin3",   "latin4",     "latin5",   "latin6",
  "latin7",       "latin8",   "latin9",     "latin10",  "muleinternal",
  "shiftjis2004", "sjis",     "uhc",        "win1250",  "win1251",
  "win1252",      "win1253",  "win1254",    "win1255",  "win1256",
  "win1257",      "win1258",  "win866",     "win874",
};

using enum CsvOption::Use;
using enum CopyOptionId;

constexpr CsvOption OPTIONS[] = {
  {"format", IGNORED, LogicalTypeId::VARCHAR, FROM | TO | WIRE},
  {"delimiter", DELIMITER, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO | WIRE},
  {"delim", DELIMITER, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO | WIRE},
  {"sep", DELIMITER, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO | WIRE},
  {"separator", DELIMITER, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO | WIRE},
  {"null", NULL_STR, LogicalTypeId::ANY, READ_CSV | FROM | TO | WIRE},
  {"nullstr", NULL_STR, LogicalTypeId::ANY, READ_CSV | FROM | TO | WIRE},
  {"header", HEADER, LogicalTypeId::ANY, READ_CSV | FROM | TO | WIRE},
  {"default", DEFAULT_STR, LogicalTypeId::VARCHAR, FROM | TO},
  {"ignore_errors", IGNORE_ERRORS, LogicalTypeId::BOOLEAN, READ_CSV | FROM},
  {"rejects_limit", REJECTS_LIMIT, LogicalTypeId::BIGINT, READ_CSV | FROM},
  {"reject_limit", REJECT_LIMIT, LogicalTypeId::BIGINT, READ_CSV | FROM | TO},
  {"compression", COMPRESSION, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO},
  {"file_compression", COMPRESSION, LogicalTypeId::VARCHAR, READ_CSV | FROM},
  {"quote", QUOTE, LogicalTypeId::VARCHAR, READ_CSV | CSV_FROM | CSV_TO | WIRE},
  {"escape", ESCAPE, LogicalTypeId::VARCHAR,
   READ_CSV | CSV_FROM | CSV_TO | WIRE},
  {"force_quote", FORCE_QUOTE, LogicalTypeId::LIST, CSV_TO | WIRE},
  {"force_not_null", FORCE_NOT_NULL, LogicalTypeId::LIST, READ_CSV | CSV_FROM},
  {"force_null", FORCE_NULL, LogicalTypeId::LIST, READ_CSV | CSV_FROM},
  {"on_error", ON_ERROR, LogicalTypeId::VARCHAR, READ_CSV | FROM},
  {"log_verbosity", LOG_VERBOSITY, LogicalTypeId::VARCHAR,
   READ_CSV | FROM | TO | WIRE},
  {"freeze", FREEZE, LogicalTypeId::BOOLEAN, FROM | TO | WIRE},
  {"encoding", ENCODING, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO},
  {"rendering", RENDERING, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO | WIRE},
  {"compression_level", COMPRESSION_LEVEL, LogicalTypeId::BIGINT, TO},
  {"comment", COMMENT, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO | WIRE},
  {"strict_mode", STRICT_MODE, LogicalTypeId::BOOLEAN,
   READ_CSV | FROM | TO | WIRE},
  {"quoting", QUOTING, LogicalTypeId::VARCHAR, READ_CSV | CSV_FROM},
  {"allow_quoted_nulls", ALLOW_QUOTED_NULLS, LogicalTypeId::BOOLEAN,
   READ_CSV | CSV_FROM},
  {"auto_detect", AUTO_DETECT, LogicalTypeId::BOOLEAN, READ_CSV | FROM},
  {"buffer_size", BUFFER_SIZE, LogicalTypeId::BIGINT, READ_CSV | FROM},
  {"date_format", DATE_FORMAT, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO},
  {"dateformat", DATE_FORMAT, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO},
  {"decimal_separator", DECIMAL_SEPARATOR, LogicalTypeId::VARCHAR,
   READ_CSV | FROM},
  {"escape_sequences", ESCAPE_SEQUENCES, LogicalTypeId::BOOLEAN, READ_CSV},
  {"max_line_size", MAX_LINE_SIZE, LogicalTypeId::BIGINT, READ_CSV | FROM},
  {"maximum_line_size", MAX_LINE_SIZE, LogicalTypeId::BIGINT, READ_CSV | FROM},
  {"new_line", NEW_LINE, LogicalTypeId::VARCHAR, READ_CSV | FROM | TO | WIRE},
  {"null_padding", NULL_PADDING, LogicalTypeId::BOOLEAN, READ_CSV | FROM},
  {"parallel", PARALLEL, LogicalTypeId::BOOLEAN, READ_CSV | FROM},
  {"prefix", PREFIX, LogicalTypeId::VARCHAR, TO},
  {"rejects_line_size_limit", REJECTS_LINE_SIZE_LIMIT, LogicalTypeId::BIGINT,
   READ_CSV | FROM},
  {"rejects_scan", REJECTS_SCAN, LogicalTypeId::VARCHAR, READ_CSV | FROM},
  {"rejects_table", REJECTS_TABLE, LogicalTypeId::VARCHAR, READ_CSV | FROM},
  {"sample_size", SAMPLE_SIZE, LogicalTypeId::BIGINT, READ_CSV | FROM},
  {"skip", SKIP, LogicalTypeId::BIGINT, READ_CSV | FROM},
  {"store_rejects", STORE_REJECTS, LogicalTypeId::BOOLEAN, READ_CSV | FROM},
  {"suffix", SUFFIX, LogicalTypeId::VARCHAR, TO},
  {"thousands", THOUSANDS, LogicalTypeId::VARCHAR, READ_CSV | FROM},
  {"timestamp_format", TIMESTAMP_FORMAT, LogicalTypeId::VARCHAR,
   READ_CSV | FROM | TO},
  {"timestampformat", TIMESTAMP_FORMAT, LogicalTypeId::VARCHAR,
   READ_CSV | FROM | TO},
  {"utf8_validation", UTF8_VALIDATION, LogicalTypeId::VARCHAR, READ_CSV | FROM},
};

constexpr idx_t MAX_DELIMITER_BYTES = 4;

constexpr const char* ISO_DATE_FORMAT = "%Y-%m-%d";
constexpr const char* ISO_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ";

[[noreturn]] void ThrowRequiresCsv(std::string_view option) {
  ThrowCopyError(
    ERRCODE_FEATURE_NOT_SUPPORTED,
    absl::StrCat("COPY ", absl::AsciiStrToUpper(option), " requires CSV mode"));
}

[[noreturn]] void ThrowNotRecognized(std::string_view option) {
  ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                 absl::StrCat("COPY option \"", option, "\" not recognized"));
}

[[noreturn]] void ThrowInvalid(std::string_view message) {
  ThrowCopyError(ERRCODE_INVALID_PARAMETER_VALUE, message);
}

std::string OptionText(std::span<const Value> values) {
  return values.empty() ? std::string() : values[0].ToString();
}

int64_t ParseBigint(std::span<const Value> values, std::string_view option) {
  if (values.empty()) {
    ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                   absl::StrCat(option, " requires a numeric value"));
  }
  return irs::pg::ParseInteger<int64_t>("bigint", OptionText(values));
}

void CheckRejectLimit(int64_t limit) {
  if (limit <= 0) {
    ThrowInvalid(
      absl::StrCat("REJECT_LIMIT (", limit, ") must be greater than zero"));
  }
}

int64_t ParseRejectLimit(std::span<const Value> values) {
  const auto limit = ParseBigint(values, "reject_limit");
  CheckRejectLimit(limit);
  return limit;
}

CopyColumns ParseColumns(std::span<const Value> values,
                         std::string_view option) {
  if (values.empty()) {
    ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                   absl::StrCat(absl::AsciiStrToUpper(option),
                                " expects a column list or * as parameter"));
  }
  CopyColumns columns;
  for (auto& value : values) {
    if (value.type().id() == LogicalTypeId::LIST) {
      for (auto& child : ListValue::GetChildren(value)) {
        columns.names.push_back(child.ToString());
      }
      continue;
    }
    auto name = value.ToString();
    if (name == "*") {
      columns.all = true;
      continue;
    }
    columns.names.push_back(std::move(name));
  }
  return columns;
}

bool ParseOnError(std::span<const Value> values) {
  const auto text = OptionText(values);
  if (absl::EqualsIgnoreCase(text, "ignore")) {
    return true;
  }
  if (!absl::EqualsIgnoreCase(text, "stop")) {
    ThrowInvalid(
      absl::StrCat("invalid value for parameter \"on_error\": \"", text, "\""));
  }
  return false;
}

CopyLogVerbosity ParseLogVerbosity(std::span<const Value> values) {
  const auto text = OptionText(values);
  if (const auto verbosity = TryEnumFromString<CopyLogVerbosity>(text)) {
    return *verbosity;
  }
  ThrowInvalid(
    absl::StrCat("COPY LOG_VERBOSITY \"", text, "\" not recognized"));
}

void CheckUse(const CsvOption& option, CopyFormat format, bool from) {
  if (format == CopyFormat::BINARY) {
    switch (option.id) {
      case IGNORED:
      case ON_ERROR:
      case IGNORE_ERRORS:
      case REJECT_LIMIT:
      case LOG_VERBOSITY:
      case FREEZE:
      case COMPRESSION_LEVEL:
        break;
      case DELIMITER:
      case NULL_STR:
      case DEFAULT_STR:
      case HEADER: {
        const auto* const known = absl::c_find_if(
          OPTIONS, [&](const CsvOption& each) { return each.id == option.id; });
        ThrowCopyError(
          option.id == HEADER ? ERRCODE_FEATURE_NOT_SUPPORTED
                              : ERRCODE_SYNTAX_ERROR,
          absl::StrCat("cannot specify ", absl::AsciiStrToUpper(known->name),
                       " in BINARY mode"));
      }
      case QUOTE:
      case ESCAPE:
      case FORCE_QUOTE:
      case FORCE_NOT_NULL:
      case FORCE_NULL:
        ThrowRequiresCsv(option.name);
      default:
        ThrowNotRecognized(option.name);
    }
  }
  const auto takes = [&](uint8_t uses) { return (option.uses & uses) != 0; };
  if (format == CopyFormat::TEXT && takes(CSV_FROM | CSV_TO) &&
      !takes(TEXT_FROM | TEXT_TO)) {
    ThrowRequiresCsv(option.name);
  }
  if (takes(from ? FROM : TO)) {
    return;
  }
  if (!takes(FROM | TO)) {
    ThrowNotRecognized(option.name);
  }
  ThrowInvalid(absl::StrCat("COPY ", absl::AsciiStrToUpper(option.name),
                            " cannot be used with COPY ",
                            from ? "FROM" : "TO"));
}

std::string UnescapeNewLine(std::string_view text) {
  return absl::StrReplaceAll(absl::StrReplaceAll(text, {{"\\r", "\r"}}),
                             {{"\\n", "\n"}});
}

NewLineIdentifier ParseNewLine(std::string_view text,
                               std::string_view written) {
  if (text == "\n") {
    return NewLineIdentifier::SINGLE_N;
  }
  if (text == "\r") {
    return NewLineIdentifier::SINGLE_R;
  }
  if (text == "\r\n") {
    return NewLineIdentifier::CARRY_ON;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("This is not accepted as a newline: ", written));
}

bool IsStar(const Value& value) {
  return value.type().id() == LogicalTypeId::VARCHAR &&
         value.GetValue<std::string>() == "*";
}

CopyColumns DuckDBColumns(const Value& value, const Identifier& key) {
  CopyColumns columns;
  if (value.type().id() != LogicalTypeId::LIST) {
    if (!IsStar(value)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(SQLQuotedIdentifier::ToString(key),
                              " expects a column list or * as parameter"));
    }
    columns.all = true;
    return columns;
  }
  if (value.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG(
        SQLQuotedIdentifier::ToString(key),
        " expects a column list or * as parameter, it can't be a NULL value"));
  }
  auto& children = ListValue::GetChildren(value);
  if (children.size() == 1 && IsStar(children[0])) {
    columns.all = true;
    return columns;
  }
  if (children.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(SQLQuotedIdentifier::ToString(key),
                            " expects a column list or * as parameter"));
  }
  for (auto& child : children) {
    columns.names.push_back(child.ToString());
  }
  return columns;
}

std::vector<std::string> ReaderNulls(const Value& value,
                                     const Identifier& key) {
  std::vector<std::string> result;
  auto& child_type = value.type();
  if (child_type.id() != LogicalTypeId::LIST &&
      child_type.id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("CSV Reader function option ", SQLQuotedIdentifier::ToString(key),
              " requires a string or a list as input"));
  }
  if (child_type.id() == LogicalTypeId::LIST) {
    auto& list_child = ListType::GetChildType(child_type);
    const std::vector<Value>* children = nullptr;
    if (list_child.id() == LogicalTypeId::LIST) {
      auto& list_grandchild = ListType::GetChildType(list_child);
      auto& children_ref = ListValue::GetChildren(value);
      if (list_grandchild.id() != LogicalTypeId::VARCHAR ||
          children_ref.size() != 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("CSV Reader function option ",
                                SQLQuotedIdentifier::ToString(key),
                                " requires a non-empty list of possible null "
                                "strings (varchar) as input"));
      }
      children = &ListValue::GetChildren(children_ref.back());
    } else if (list_child.id() != LogicalTypeId::VARCHAR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("CSV Reader function option ",
                              SQLQuotedIdentifier::ToString(key),
                              " requires a non-empty list of possible null "
                              "strings (varchar) as input"));
    }
    if (!children) {
      children = &ListValue::GetChildren(value);
    }
    if (children->empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("CSV Reader function option ",
                              SQLQuotedIdentifier::ToString(key),
                              " requires a non-empty list of possible null "
                              "strings (varchar) as input"));
    }
    for (auto& child : *children) {
      if (child.IsNull()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
          ERR_MSG("CSV Reader function option ",
                  SQLQuotedIdentifier::ToString(key),
                  " does not accept NULL values as a valid nullstr option"));
      }
      result.push_back(StringValue::Get(child));
    }
  } else {
    result.push_back(CopyOptionString(value, key));
  }
  return result;
}

std::vector<std::string> CopyNulls(const Identifier& key,
                                   std::span<const Value> values,
                                   bool several) {
  if (values.size() == 1) {
    const auto& value = values[0];
    if (value.IsNull() || value.type().id() != LogicalTypeId::LIST) {
      return {value.ToString()};
    }
    if (several) {
      return ReaderNulls(value, key);
    }
    const auto& nulls = ListValue::GetChildren(value);
    if (nulls.size() == 1 && !nulls[0].IsNull()) {
      return {nulls[0].ToString()};
    }
  }
  ThrowInvalid("NULL requires a single string value");
}

std::string DuckDBRejectsName(const Value& value, const Identifier& key,
                              std::string_view empty_message) {
  auto table_name = CopyOptionString(value, key);
  if (table_name.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(empty_message));
  }
  if (sdb::pg::RequiresQuotes(table_name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("rejects_scan option: ", table_name,
                            " requires quotes to be used as an identifier"));
  }
  return table_name;
}

enum class OptionSyntax : uint8_t {
  READ_CSV,
  COPY_FROM,
  COPY_TO,
};

int64_t CheckedNumber(CopyOptionId id, int64_t number) {
  switch (id) {
    case SAMPLE_SIZE:
      if (number < 1 && number != -1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "Unsupported parameter for SAMPLE_SIZE: cannot be smaller than 1"));
      }
      break;
    case SKIP:
      if (number < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("skip_rows option from read_csv scanner, must "
                                "be equal or higher than 0"));
      }
      break;
    case MAX_LINE_SIZE:
      if (number < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Invalid value for MAX_LINE_SIZE parameter: it "
                                "cannot be smaller than 0"));
      }
      break;
    case BUFFER_SIZE:
      if (NumericCast<idx_t>(number) == 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Buffer Size option must be higher than 0"));
      }
      break;
    default:
      if (number < 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Unsupported parameter for ", magic_enum::enum_name(id),
                  ": cannot be negative"));
      }
      break;
  }
  return number;
}

CsvOptionValue ParseCsvOption(const CsvOption& known, const Identifier& key,
                              std::span<const Value> values,
                              OptionSyntax syntax) {
  const bool copy = syntax != OptionSyntax::READ_CSV;
  const auto single = [&] -> const Value& {
    if (values.size() != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("COPY parameter ", SQLQuotedIdentifier::ToString(key),
                " expects a single argument"));
    }
    return values[0];
  };
  const auto text = [&] {
    return copy ? OptionText(values) : CopyOptionString(values[0], key);
  };
  CsvOptionValue option{.key = key, .id = known.id};
  switch (known.id) {
    case IGNORED:
      break;
    case DELIMITER:
      option.text = absl::StrReplaceAll(text(), {{"\\t", "\t"}});
      if (copy && option.text.empty()) {
        ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                       "COPY delimiter must be a single one-byte character");
      }
      if (option.text.size() > MAX_DELIMITER_BYTES) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("The delimiter option cannot exceed a size of ",
                                MAX_DELIMITER_BYTES, " bytes."));
      }
      break;
    case QUOTE:
    case ESCAPE:
    case COMMENT: {
      const auto mark = text();
      if (copy && (values.empty() || mark.size() > 1)) {
        ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                       absl::StrCat("COPY ", known.name,
                                    " must be a single one-byte character"));
      }
      if (mark.size() > 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("The ", known.name,
                                " option cannot exceed a size of 1 byte."));
      }
      option.byte = mark.empty() ? '\0' : mark[0];
      break;
    }
    case NEW_LINE: {
      const auto written = text();
      option.text = UnescapeNewLine(written);
      if (syntax != OptionSyntax::COPY_TO) {
        option.new_line = ParseNewLine(option.text, written);
      }
      break;
    }
    case DATE_FORMAT:
      option.text = ParseDateFormatOption(LogicalTypeId::DATE, text());
      break;
    case TIMESTAMP_FORMAT:
      option.text = ParseDateFormatOption(LogicalTypeId::TIMESTAMP, text());
      break;
    case HEADER: {
      const auto written = OptionText(values);
      option.match = absl::EqualsIgnoreCase(written, "match");
      option.flag = option.match || values.empty();
      if (option.flag) {
        break;
      }
      if (copy) {
        if (ParsePostgresBool(written, option.flag)) {
          break;
        }
      } else if (const auto flag =
                   values[0].DefaultTryCastAs(LogicalType::BOOLEAN);
                 flag && !flag->IsNull()) {
        option.flag = BooleanValue::Get(*flag);
        break;
      }
      ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                     "header requires a Boolean value or \"match\"");
    }
    case NULL_STR:
      option.texts =
        copy ? CopyNulls(key, values, syntax == OptionSyntax::COPY_FROM)
             : ReaderNulls(values[0], key);
      break;
    case DEFAULT_STR:
      if (values.empty()) {
        ThrowCopyError(ERRCODE_SYNTAX_ERROR, "default requires a parameter");
      }
      option.text = values[0].ToString();
      break;
    case ON_ERROR:
      option.flag = ParseOnError(values);
      break;
    case LOG_VERBOSITY:
      option.verbosity = ParseLogVerbosity(values);
      break;
    case FREEZE:
      option.flag = ParsePostgresBoolOption(values, "freeze");
      break;
    case REJECT_LIMIT:
      option.number = ParseRejectLimit(values);
      break;
    case COMPRESSION_LEVEL:
      option.number = ParseBigint(values, "compression_level");
      break;
    case COMPRESSION:
      option.compression = FileCompressionType(text());
      break;
    case ENCODING:
      option.text = CopyEncodingName(text(), copy);
      break;
    case RENDERING:
      option.rendering =
        ValueRenderingFromString(text(), copy ? "RENDERING" : "rendering");
      break;
    case QUOTING:
      option.rendering =
        ValueRenderingFromString(text(), copy ? "QUOTING" : "quoting");
      break;
    case PREFIX:
    case SUFFIX:
      option.text = text();
      break;
    case FORCE_QUOTE:
    case FORCE_NOT_NULL:
    case FORCE_NULL:
      option.columns =
        copy ? ParseColumns(values, known.name) : DuckDBColumns(values[0], key);
      break;
    case IGNORE_ERRORS:
    case STRICT_MODE:
    case AUTO_DETECT:
    case NULL_PADDING:
    case PARALLEL:
    case ALLOW_QUOTED_NULLS:
    case STORE_REJECTS:
    case ESCAPE_SEQUENCES:
      option.flag = CopyOptionBool(values, key);
      break;
    case SAMPLE_SIZE:
    case SKIP:
    case MAX_LINE_SIZE:
    case BUFFER_SIZE:
    case REJECTS_LINE_SIZE_LIMIT:
      option.number = CheckedNumber(known.id, CopyOptionInteger(single(), key));
      break;
    case REJECTS_LIMIT:
      option.number =
        CheckedNumber(known.id, copy ? ParseBigint(values, "reject_limit")
                                     : CopyOptionInteger(values[0], key));
      break;
    case DECIMAL_SEPARATOR:
      option.text = CopyOptionString(single(), key);
      if (option.text != "." && option.text != ",") {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unsupported parameter for DECIMAL_SEPARATOR: "
                                "should be '.' or ','"));
      }
      break;
    case THOUSANDS: {
      const auto separator = CopyOptionString(single(), key);
      if (separator.size() > 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unsupported parameter for THOUSANDS: should "
                                "be max one character"));
      }
      option.byte = separator.empty() ? '\0' : separator[0];
      break;
    }
    case REJECTS_TABLE:
      option.text = DuckDBRejectsName(single(), key,
                                      "REJECTS_TABLE option cannot be empty");
      break;
    case REJECTS_SCAN:
      option.text =
        DuckDBRejectsName(single(), key, "rejects_scan option cannot be empty");
      break;
    case UTF8_VALIDATION:
      option.utf8 = ParseUtf8Validation(CopyOptionString(single(), key));
      break;
  }
  return option;
}

void ApplyCopyOption(CopyFormatOptions& options, const CsvOptionValue& option) {
  switch (option.id) {
    case DELIMITER:
      options.delimiter = option.text;
      break;
    case NULL_STR:
      options.nulls = option.texts;
      break;
    case HEADER:
      options.header = option.flag;
      options.header_match = option.match;
      break;
    case DEFAULT_STR:
      options.has_default = true;
      options.default_str = option.text;
      break;
    case ON_ERROR:
    case IGNORE_ERRORS:
      options.ignores_errors |= option.flag;
      break;
    case REJECT_LIMIT:
    case REJECTS_LIMIT:
      options.reject_limit = option.number;
      break;
    case STORE_REJECTS:
      options.stores_rejects |= option.flag;
      break;
    case REJECTS_TABLE:
    case REJECTS_SCAN:
      options.stores_rejects = true;
      break;
    case LOG_VERBOSITY:
      options.log_verbosity = option.verbosity;
      break;
    case FREEZE:
      options.freeze = option.flag;
      break;
    case COMPRESSION:
      options.compression = option.compression;
      break;
    case COMPRESSION_LEVEL:
      options.compression_level = option.number;
      break;
    case ENCODING:
      options.encoding = option.text;
      break;
    case RENDERING:
      options.rendering = option.rendering;
      break;
    case QUOTE:
      options.quote = option.byte;
      break;
    case ESCAPE:
      options.escape = option.byte;
      break;
    case COMMENT:
      options.comment = option.byte;
      break;
    case FORCE_QUOTE:
      options.force_quote = option.columns;
      break;
    case FORCE_NOT_NULL:
      options.force_not_null = option.columns;
      break;
    case FORCE_NULL:
      options.force_null = option.columns;
      break;
    case NEW_LINE:
      options.new_line = option.text;
      break;
    case PREFIX:
      options.prefix = option.text;
      break;
    case SUFFIX:
      options.suffix = option.text;
      break;
    case DATE_FORMAT:
      options.date_format = option.text;
      break;
    case TIMESTAMP_FORMAT:
      options.timestamp_format = option.text;
      break;
    case AUTO_DETECT:
      options.detect = option.flag;
      break;
    default:
      break;
  }
}

void CheckMarks(bool from, const CopyFormatOptions& options) {
  const bool csv = options.format == CopyFormat::CSV;
  const auto format = magic_enum::enum_name(options.format);
  const std::string_view delimiter = options.delimiter;
  const auto has_newline = [](std::string_view text) {
    return text.find_first_of("\r\n") != std::string_view::npos;
  };
  if (from && has_newline(delimiter)) {
    ThrowInvalid("COPY delimiter cannot be newline or carriage return");
  }
  if (options.prefix.empty() != options.suffix.empty()) {
    ThrowInvalid(absl::StrCat("COPY ... (FORMAT ", format,
                              ") must have both PREFIX and SUFFIX, or none at "
                              "all"));
  }
  if (!options.prefix.empty() && options.header) {
    ThrowInvalid(absl::StrCat("COPY ... (FORMAT ", format,
                              ")'s HEADER cannot be combined with "
                              "PREFIX/SUFFIX"));
  }
  if (absl::c_any_of(options.nulls, has_newline)) {
    ThrowInvalid(
      "COPY null representation cannot use newline or carriage return");
  }
  if (options.has_default && has_newline(options.default_str)) {
    ThrowInvalid(
      "COPY default representation cannot use newline or carriage return");
  }
  const char comment = options.comment;
  if (!csv && !delimiter.empty() &&
      (TEXT_RESERVED.contains(delimiter[0]) || delimiter.contains('\\'))) {
    ThrowInvalid(absl::StrCat("COPY delimiter cannot be \"", delimiter, "\""));
  }
  if (options.header_match && !from) {
    ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                   "cannot use \"match\" with HEADER in COPY TO");
  }
  const char quote = csv ? options.quote : '\0';
  if (quote != '\0' && delimiter.contains(quote)) {
    ThrowInvalid("COPY delimiter and quote must be different");
  }
  if (comment != '\0') {
    if (comment == '\n' || comment == '\r') {
      ThrowInvalid("COPY comment cannot be newline or carriage return");
    }
    if (!csv && TEXT_RESERVED.contains(comment)) {
      ThrowInvalid(absl::StrCat("COPY comment cannot be \"",
                                std::string_view{&comment, 1}, "\""));
    }
    if (comment == quote || delimiter.contains(comment)) {
      ThrowInvalid("COPY comment must differ from the delimiter and the quote");
    }
  }
  const auto check_marker = [&](std::string_view marker, std::string_view what,
                                int errcode) {
    const auto check = [&](bool found, std::string_view mark) {
      if (found) {
        ThrowCopyError(errcode,
                       absl::StrCat(mark, " character must not appear in the ",
                                    what, " specification"));
      }
    };
    // the marker and the delimiter behind it must not hold another delimiter
    check(!delimiter.empty() &&
            absl::StrCat(marker, delimiter).find(delimiter) < marker.size(),
          "COPY delimiter");
    check(quote != '\0' && marker.contains(quote), "CSV quote");
    check(comment != '\0' && marker.contains(comment), "COPY comment");
  };
  for (const auto& null : options.nulls) {
    check_marker(null, "NULL", ERRCODE_INVALID_PARAMETER_VALUE);
  }
  if (options.has_default) {
    if (!from) {
      ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                     "COPY DEFAULT cannot be used with COPY TO");
    }
    check_marker(options.default_str, "DEFAULT", ERRCODE_FEATURE_NOT_SUPPORTED);
    if (absl::c_linear_search(options.nulls, options.default_str)) {
      ThrowCopyError(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "NULL specification and DEFAULT specification cannot be the same");
    }
  }
}

}  // namespace

std::span<const CsvOption> CsvOptions() { return OPTIONS; }

optional_ptr<const CsvOption> FindCsvOption(const Identifier& name) {
  static const auto kByName = [] {
    irs::containers::FlatHashMap<std::string_view, const CsvOption*> options;
    options.reserve(std::size(OPTIONS));
    for (const auto& option : OPTIONS) {
      options.emplace(option.name, &option);
    }
    return options;
  }();
  const auto it = kByName.find(name.GetIdentifierName());
  return it == kByName.end() ? nullptr : it->second;
}

CsvOptionValue ParseReadCsvOption(const Identifier& key, const Value& value) {
  const auto option = FindCsvOption(key);
  if (!option || !(option->uses & READ_CSV)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Unrecognized option for CSV reader ",
                            SQLQuotedIdentifier::ToString(key)));
  }
  return ParseCsvOption(*option, key, {&value, 1}, OptionSyntax::READ_CSV);
}

std::string ParseDateFormatOption(LogicalTypeId type, std::string text) {
  if (absl::EqualsIgnoreCase(text, "auto")) {
    return {};
  }
  if (absl::EqualsIgnoreCase(text, "iso")) {
    return type == LogicalTypeId::DATE ? ISO_DATE_FORMAT : ISO_TIMESTAMP_FORMAT;
  }
  return text;
}

bool CopyOptionBool(const Value& value, const Identifier& key) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG(SQLQuotedIdentifier::ToString(key),
              " expects a non-null boolean value (e.g. TRUE or 1)"));
  }
  if (value.type().id() == LogicalTypeId::LIST) {
    auto& children = ListValue::GetChildren(value);
    if (children.empty()) {
      return true;
    }
    if (children.size() > 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(
          SQLQuotedIdentifier::ToString(key),
          " expects a single argument as a boolean value (e.g. TRUE or 1)"));
    }
    return CopyOptionBool(children[0], key);
  }
  if (value.type() == LogicalType::FLOAT ||
      value.type() == LogicalType::DOUBLE ||
      value.type().id() == LogicalTypeId::DECIMAL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(SQLQuotedIdentifier::ToString(key),
                            " expects a boolean value (e.g. TRUE or 1)"));
  }
  return BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
}

bool CopyOptionBool(std::span<const Value> values, const Identifier& key) {
  if (values.empty()) {
    return true;
  }
  if (values.size() > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(
        SQLQuotedIdentifier::ToString(key),
        " expects a single argument as a boolean value (e.g. TRUE or 1)"));
  }
  return CopyOptionBool(values[0], key);
}

FileCompressionType ParseFileCompressionOption(const Value& value,
                                               const Identifier& key,
                                               FileSystem& codecs) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(key.GetIdentifierName(), " requires a non-NULL codec"));
  }
  FileCompressionType type(CopyOptionString(value, key));
  if (!type.IsCompressed() || type == FileCompressionType::GZIP ||
      type == FileCompressionType::ZSTD) {
    return type;
  }
  try {
    if (codecs.GetCompressedFileSystem(type, {})) {
      return type;
    }
  } catch (const irs::InvalidParameterValue&) {
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Unknown ", key.GetIdentifierName(), " '", type.ToString(),
            "'. Expected auto, none, gzip or zstd"));
}

FileCompressionType ParseFileCompressionOption(const std::vector<Value>& values,
                                               const Identifier& key,
                                               FileSystem& codecs) {
  if (values.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(key.GetIdentifierName(), " requires one codec"));
  }
  return ParseFileCompressionOption(values[0], key, codecs);
}

std::string CopyOptionString(const Value& value, const Identifier& key) {
  if (value.IsNull()) {
    return {};
  }
  if (value.type().id() == LogicalTypeId::LIST) {
    auto& children = ListValue::GetChildren(value);
    if (children.size() != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(SQLQuotedIdentifier::ToString(key),
                              " expects a single argument as a string value"));
    }
    return CopyOptionString(children[0], key);
  }
  if (value.type().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(SQLQuotedIdentifier::ToString(key),
                            " expects a string argument!"));
  }
  return value.GetValue<std::string>();
}

std::vector<std::pair<std::string, std::string>> CopyOptionKeyValues(
  const Value& kv_struct, std::string_view what, bool text) {
  auto& kv_struct_type = kv_struct.type();
  if (kv_struct.IsNull() || kv_struct_type.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Expected ", what, " to be a STRUCT"));
  }
  std::vector<std::pair<std::string, std::string>> result;
  auto& values = StructValue::GetChildren(kv_struct);
  result.reserve(values.size());
  for (idx_t i = 0; i < values.size(); i++) {
    const auto& value = values[i];
    const auto& key =
      StructType::GetChildName(kv_struct_type, i).GetIdentifierName();
    if (value.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("Metadata value for key \"", key, "\" must not be NULL"));
    }
    auto bytes = value.type().id() == LogicalTypeId::BLOB
                   ? StringValue::Get(value)
                   : value.ToString();
    if (text && !irs::utf8_utils::IsValid(bytes.data(), bytes.size())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
        ERR_MSG("Metadata value for key \"", key, "\" is not valid UTF-8"));
    }
    if (text && bytes.contains('\0')) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                      ERR_MSG("Metadata value for key \"", key,
                              "\" must not contain NUL bytes"));
    }
    result.emplace_back(key, std::move(bytes));
  }
  return result;
}

void CheckCopyCompression(const FileCompressionType& compression,
                          std::optional<int64_t> level) {
  if (!level || compression.IsAutoDetect()) {
    return;
  }
  if (compression == FileCompressionType::GZIP) {
    BlockCompressor::CheckLevel(BlockCodec::GZIP, level);
  } else if (compression == FileCompressionType::ZSTD) {
    BlockCompressor::CheckLevel(BlockCodec::ZSTD, level);
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("COMPRESSION_LEVEL needs a gzip or zstd compressed file"));
  }
}

CopyCompression ParseCompressionOptions(
  optional_ptr<const Value> compression, optional_ptr<const Value> level,
  std::span<const BlockCodec> block_codecs,
  std::optional<BlockCodec> default_block, std::string_view format) {
  CopyCompression result;
  if (level) {
    result.level = CopyOptionInteger(*level, "compression_level");
  }
  const auto name =
    compression ? CopyOptionString(*compression, "compression") : std::string();
  if (block_codecs.empty()) {
    if (compression) {
      result.file = FileCompressionType(name);
    }
    CheckCopyCompression(result.file, result.level);
    return result;
  }
  result.file = FileCompressionType::UNCOMPRESSED;
  result.block = compression ? ParseBlockCodecOption(name, block_codecs, format)
                             : default_block;
  ParseBlockLevelOption(result.block, result.level);
  return result;
}

const Value& SingleCopyOption(std::span<const Value> values,
                              const Identifier& key) {
  if (values.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(absl::AsciiStrToUpper(key.GetIdentifierName()),
                            " requires exactly one argument"));
  }
  return values.front();
}

static optional_ptr<const Value> SingleCompressionOption(
  const identifier_map_t<std::vector<Value>>& options, const char* key) {
  const auto it = options.find(key);
  return it == options.end() ? nullptr
                             : &SingleCopyOption(it->second, it->first);
}

CopyCompression ParseCompressionOptions(
  const identifier_map_t<std::vector<Value>>& options,
  std::span<const BlockCodec> block_codecs,
  std::optional<BlockCodec> default_block, std::string_view format) {
  const auto compression = SingleCompressionOption(options, "compression");
  const auto codec =
    block_codecs.empty() ? nullptr : SingleCompressionOption(options, "codec");
  const auto level = SingleCompressionOption(options, "compression_level");
  auto result =
    ParseCompressionOptions(compression ? compression : codec, level,
                            block_codecs, default_block, format);
  if (compression && codec &&
      ParseCompressionOptions(codec, nullptr, block_codecs, default_block,
                              format)
          .block != result.block) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("COMPRESSION '", compression->ToString(), "' and CODEC '",
              codec->ToString(), "' name different codecs"));
  }
  return result;
}

void TakeBlockCompressionOptions(identifier_map_t<std::vector<Value>>& options,
                                 std::span<const BlockCodec> block_codecs,
                                 std::string_view format) {
  ParseCompressionOptions(options, block_codecs, std::nullopt, format);
  options.erase("compression");
  options.erase("codec");
}

int64_t CopyOptionInteger(const Value& value, const Identifier& key) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG(SQLQuotedIdentifier::ToString(key),
                            " expects a non-null integer value"));
  }
  if (value.type().id() == LogicalTypeId::LIST) {
    auto& children = ListValue::GetChildren(value);
    if (children.size() != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(SQLQuotedIdentifier::ToString(key),
                " expects a single argument as an integer value"));
    }
    return CopyOptionInteger(children[0], key);
  }
  return value.GetValue<int64_t>();
}

void ThrowCopyError(int errcode, std::string_view message,
                    std::string_view context, std::string_view detail,
                    std::string_view hint) {
  THROW_SQL_ERROR(ERR_CODE(errcode), ERR_MSG(message), ERR_CONTEXT(context),
                  ERR_DETAIL(detail), ERR_HINT(hint));
}

CopyFormatOptions ParseCopyFormatOptions(
  CopyFormat format, bool from,
  const identifier_map_t<std::vector<Value>>& options,
  optional_ptr<FileSystem> codecs, bool detect) {
  CopyFormatOptions result;
  result.format = format;
  result.detect = detect;
  if (detect) {
    result.rendering = ValueRendering::NATIVE;
  }
  if (format == CopyFormat::CSV) {
    result.delimiter = ",";
    result.nulls = {""};
  }
  struct Known {
    const CsvOption* option;
    const Identifier* key;
    const std::vector<Value>* values;
  };
  std::vector<Known> known;
  known.reserve(options.size());
  optional_ptr<const Identifier> unknown;
  const bool alias = HasFileCompressionAlias(format);
  for (const auto& [name, values] : options) {
    if (from && IsReadCompressionOption(name, alias)) {
      continue;
    }
    if (const auto option = FindCsvOption(name)) {
      known.emplace_back(option.get(), &name, &values);
    } else if (!unknown || name < *unknown) {
      unknown = name;
    }
  }
  absl::c_sort(known, [](const Known& lhs, const Known& rhs) {
    return lhs.option < rhs.option;
  });
  result.given.reserve(known.size());
  for (const auto& [option, key, values] : known) {
    CheckUse(*option, format, from);
    auto parsed =
      ParseCsvOption(*option, *key, *values,
                     from ? OptionSyntax::COPY_FROM : OptionSyntax::COPY_TO);
    if (format == CopyFormat::BINARY && parsed.flag &&
        (parsed.id == ON_ERROR || parsed.id == IGNORE_ERRORS)) {
      ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                     "only ON_ERROR STOP is allowed in BINARY mode");
    }
    if (parsed.id != IGNORED && result.Given(parsed.id)) {
      ThrowCopyError(ERRCODE_SYNTAX_ERROR, "conflicting or redundant options");
    }
    ApplyCopyOption(result, parsed);
    result.given.push_back(std::move(parsed));
  }
  if (unknown) {
    ThrowNotRecognized(unknown->GetIdentifierName());
  }
  if (from) {
    result.compression = ParseReadCompression(options, alias, *codecs)
                           .value_or(FileCompressionType::AUTO_DETECT);
  }
  if (!result.Given(ESCAPE)) {
    result.escape = result.quote;
  }
  if (result.detect) {
    if (!result.Given(DELIMITER)) {
      result.delimiter.clear();
    }
    if (!result.Given(QUOTE)) {
      result.quote = '\0';
    }
  }
  return result;
}

void CheckCopyFormatOptions(const CopyFormatOptions& options, bool from) {
  if (options.format != CopyFormat::BINARY) {
    CheckMarks(from, options);
  }
  if (!from && options.freeze) {
    ThrowInvalid("COPY FREEZE cannot be used with COPY TO");
  }
  if (options.reject_limit && !options.stores_rejects) {
    CheckRejectLimit(*options.reject_limit);
    if (!options.ignores_errors) {
      ThrowInvalid("COPY REJECT_LIMIT requires ON_ERROR to be set to IGNORE");
    }
  }
  CheckCopyCompression(options.compression, options.compression_level);
}

void NormalizeCopyErrorOptions(const Identifier& format,
                               identifier_map_t<std::vector<Value>>& options) {
  if (format == "csv" || format == "text" || format == "binary") {
    return;
  }
  auto on_error = options.find("on_error");
  if (on_error != options.end()) {
    const bool ignore = ParseOnError(on_error->second);
    options.erase(on_error);
    if (ignore) {
      options["ignore_errors"] = {Value::BOOLEAN(true)};
    }
  }
  auto reject_limit = options.find("reject_limit");
  if (reject_limit != options.end()) {
    auto values = std::move(reject_limit->second);
    ParseRejectLimit(values);
    options.erase(reject_limit);
    options["rejects_limit"] = std::move(values);
  }
}

std::vector<bool> CopyColumnMask(const CopyColumns& columns,
                                 std::span<const Identifier> names,
                                 const Identifier& option,
                                 CopyDialectKind dialect, bool require_all) {
  if (!columns.all && columns.names.empty()) {
    return {};
  }
  std::vector<bool> mask(names.size(), columns.all);
  for (auto& name : columns.names) {
    const auto found = FindListed(names, name);
    if (!found) {
      if (!require_all) {
        continue;
      }
      if (dialect == CopyDialectKind::PG_COPY) {
        ThrowCopyError(ERRCODE_INVALID_COLUMN_REFERENCE,
                       absl::StrCat(option.GetIdentifierName(), " column \"",
                                    name, "\" not referenced by COPY"));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG(SQLQuotedIdentifier::ToString(option), " expected to find ",
                name, ", but it was not found in the table"));
    }
    mask[found.position] = true;
  }
  return mask;
}

std::string CopyEncodingName(std::string_view name, bool postgres) {
  std::string key;
  key.reserve(name.size());
  for (auto c : name) {
    if (c != '-' && c != '_') {
      key.push_back(absl::ascii_tolower(c));
    }
  }
  if (key == "utf8" || key == "unicode" || key == "sqlascii") {
    return "utf-8";
  }
  if (key == "latin1" || key == "iso88591") {
    return "latin-1";
  }
  if (key == "utf16" || key == "utf16le") {
    return "utf-16le";
  }
  if (key == "utf16be") {
    return "utf-16be";
  }
  if (key == "utf32" || key == "utf32le") {
    return "utf-32le";
  }
  if (key == "utf32be") {
    return "utf-32be";
  }
  if (!postgres) {
    return absl::AsciiStrToLower(name);
  }
  for (auto unsupported : UNSUPPORTED_POSTGRES_ENCODINGS) {
    if (key == unsupported) {
      ThrowCopyError(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        absl::StrCat("COPY ENCODING \"", name, "\" is not supported"));
    }
  }
  ThrowInvalid("argument to option \"encoding\" must be a valid encoding name");
}

std::string CopyEncodingTitle(std::string_view name) {
  std::string title;
  title.reserve(name.size());
  for (auto c : name) {
    if (c != '-' && c != '_') {
      title.push_back(absl::ascii_toupper(c));
    }
  }
  return title;
}

std::unique_ptr<Expression> BindCopyTimeFormat(
  ClientContext& context, std::unique_ptr<Expression>& expr,
  std::string_view date_format, std::string_view timestamp_format) {
  const auto id = expr->GetReturnType().id();
  const auto format = id == LogicalTypeId::DATE      ? date_format
                      : LogicalType::IsTimestamp(id) ? timestamp_format
                                                     : std::string_view();
  if (format.empty()) {
    return nullptr;
  }
  if (id == LogicalTypeId::TIMESTAMP_SEC || id == LogicalTypeId::TIMESTAMP_MS) {
    expr = BoundCastExpression::AddCastToType(context, std::move(expr),
                                              LogicalType::TIMESTAMP);
  }
  FunctionBinder binder(context);
  std::vector<std::unique_ptr<Expression>> children;
  children.reserve(2);
  if ((id == LogicalTypeId::TIMESTAMP_TZ ||
       id == LogicalTypeId::TIMESTAMP_TZ_NS) &&
      format == ISO_TIMESTAMP_FORMAT) {
    children.push_back(std::make_unique<BoundConstantExpression>(Value("UTC")));
    children.push_back(std::move(expr));
    expr = binder.BindScalarFunction("timezone", std::move(children));
    children.clear();
  }
  children.push_back(std::move(expr));
  children.push_back(std::make_unique<BoundConstantExpression>(Value(format)));
  return binder.BindScalarFunction("strftime", std::move(children));
}

}  // namespace duckdb
