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

#include "fast_float/fast_float.h"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/binder.hpp"
#include "server/parser/sql_utils.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {
namespace {

constexpr const char* SQLSTATE_FEATURE_NOT_SUPPORTED = "0A000";
constexpr const char* SQLSTATE_SYNTAX_ERROR = "42601";
constexpr const char* SQLSTATE_INVALID_PARAMETER_VALUE = "22023";
constexpr const char* SQLSTATE_INVALID_TEXT_REPRESENTATION = "22P02";
constexpr const char* SQLSTATE_INVALID_COLUMN_REFERENCE = "42P10";

constexpr std::string_view TEXT_RESERVED_DELIMITERS =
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

constexpr std::string_view COPY_FORMAT_OPTIONS[] = {
  "format",         "delimiter",     "delim",         "sep",
  "separator",      "null",          "nullstr",       "header",
  "default",        "ignore_errors", "rejects_limit", "reject_limit",
  "compression",    "quote",         "escape",        "force_quote",
  "force_not_null", "force_null",    "on_error",      "log_verbosity",
  "freeze",         "encoding",      "rendering",     "compression_level",
};

constexpr size_t kMaxCsvDelimiterBytes = 4;

constexpr const char* ISO_DATE_FORMAT = "%Y-%m-%d";
constexpr const char* ISO_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ";

[[noreturn]] void ThrowRequiresCsv(std::string_view option) {
  ThrowCopyError(SQLSTATE_FEATURE_NOT_SUPPORTED,
                 absl::StrCat("COPY ", option, " requires CSV mode"));
}

[[noreturn]] void ThrowNotRecognized(std::string_view option) {
  ThrowCopyError(SQLSTATE_SYNTAX_ERROR,
                 absl::StrCat("COPY option \"", option, "\" not recognized"));
}

[[noreturn]] void ThrowInvalid(const std::string& message) {
  ThrowCopyError(SQLSTATE_INVALID_PARAMETER_VALUE, message);
}

std::string OptionText(std::span<const Value> values) {
  return values.empty() ? std::string() : values[0].ToString();
}

std::string RequiredText(std::span<const Value> values,
                         std::string_view option) {
  if (values.empty()) {
    ThrowCopyError(SQLSTATE_SYNTAX_ERROR,
                   absl::StrCat(option, " requires a parameter"));
  }
  return values[0].ToString();
}

char SingleByte(std::string_view text, std::string_view what) {
  if (text.size() != 1) {
    ThrowCopyError(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      absl::StrCat("COPY ", what, " must be a single one-byte character"));
  }
  return text[0];
}

char OptionalByte(std::string_view text, std::string_view name) {
  if (text.size() > 1) {
    ThrowInvalid(
      absl::StrCat("The ", name, " option cannot exceed a size of 1 byte."));
  }
  return text.empty() ? '\0' : text[0];
}

std::string ParseDelimiter(CopyFormat format, std::string text) {
  absl::StrReplaceAll({{"\\t", "\t"}}, &text);
  if (format == CopyFormat::TEXT) {
    return std::string{SingleByte(text, "delimiter")};
  }
  if (text.size() > kMaxCsvDelimiterBytes) {
    ThrowInvalid(absl::StrCat("The delimiter option cannot exceed a size of ",
                              kMaxCsvDelimiterBytes, " bytes."));
  }
  return text;
}

int64_t ParseBigint(std::span<const Value> values, std::string_view option) {
  if (values.empty()) {
    ThrowCopyError(SQLSTATE_SYNTAX_ERROR,
                   absl::StrCat(option, " requires a numeric value"));
  }
  const auto text = OptionText(values);
  int64_t result = 0;
  const auto end = text.data() + text.size();
  const auto parsed = fast_float::from_chars(text.data(), end, result);
  if (parsed.ec != std::errc() || parsed.ptr != end) {
    ThrowCopyError(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      absl::StrCat("invalid input syntax for type bigint: \"", text, "\""));
  }
  return result;
}

idx_t ParseRejectLimit(std::span<const Value> values) {
  const auto limit = ParseBigint(values, "reject_limit");
  if (limit <= 0) {
    ThrowInvalid(
      absl::StrCat("REJECT_LIMIT (", limit, ") must be greater than zero"));
  }
  return static_cast<idx_t>(limit);
}

void ParseHeader(CsvOptionValue& option, std::span<const Value> values) {
  option.id = CopyOptionId::HEADER;
  if (values.empty()) {
    option.flag = true;
    return;
  }
  const auto text = OptionText(values);
  if (absl::EqualsIgnoreCase(text, "match")) {
    option.flag = true;
    option.match = true;
    return;
  }
  if (!ParsePostgresBool(text, option.flag)) {
    ThrowInvalid("header requires a Boolean value or \"match\"");
  }
}

CopyColumns ParseColumns(std::span<const Value> values,
                         std::string_view option) {
  if (values.empty()) {
    ThrowCopyError(
      SQLSTATE_SYNTAX_ERROR,
      absl::StrCat(option, " expects a column list or * as parameter"));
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

bool IsDuckDBDefault(const Identifier& key, std::span<const Value> values) {
  if (values.size() != 1) {
    return false;
  }
  const auto text = values[0].ToString();
  bool parsed;
  if (key == "allow_quoted_nulls") {
    return ParsePostgresBool(text, parsed) && !parsed;
  }
  if (key == "comment") {
    return text.empty();
  }
  if (key == "skip") {
    return text == "0";
  }
  return false;
}

bool IsDelimiterKey(const Identifier& key) {
  return key == "delimiter" || key == "delim" || key == "sep" ||
         key == "separator";
}

CsvOptionValue Option(CopyOptionId id) {
  CsvOptionValue option;
  option.id = id;
  return option;
}

CsvOptionValue TextOption(CopyOptionId id, std::string text) {
  auto option = Option(id);
  option.text = std::move(text);
  return option;
}

CsvOptionValue ParsePostgresCommonOption(const Identifier& key,
                                         std::span<const Value> values) {
  if (key == "ignore_errors") {
    auto option = Option(CopyOptionId::IGNORE_ERRORS);
    option.flag = ParsePostgresBoolOption(values, "ON_ERROR");
    return option;
  }
  if (key == "rejects_limit") {
    auto option = Option(CopyOptionId::REJECTS_LIMIT);
    option.number = static_cast<int64_t>(ParseRejectLimit(values));
    return option;
  }
  if (key == "log_verbosity") {
    auto option = Option(CopyOptionId::LOG_VERBOSITY);
    option.verbosity = ParseCopyLogVerbosity(values);
    return option;
  }
  if (key == "freeze") {
    auto option = Option(CopyOptionId::FREEZE);
    option.flag = ParsePostgresBoolOption(values, "freeze");
    return option;
  }
  if (key == "compression_level") {
    auto option = Option(CopyOptionId::COMPRESSION_LEVEL);
    option.number = ParseBigint(values, "compression_level");
    return option;
  }
  return Option(CopyOptionId::IGNORED);
}

CsvOptionValue ParsePostgresBinaryOption(bool from, const Identifier& key,
                                         std::span<const Value> values) {
  auto common = ParsePostgresCommonOption(key, values);
  if (common.id != CopyOptionId::IGNORED) {
    if (common.id == CopyOptionId::IGNORE_ERRORS && from && common.flag) {
      ThrowCopyError(SQLSTATE_SYNTAX_ERROR,
                     "only ON_ERROR STOP is allowed in BINARY mode");
    }
    return common;
  }
  if (IsDelimiterKey(key)) {
    ThrowCopyError(SQLSTATE_SYNTAX_ERROR,
                   "cannot specify DELIMITER in BINARY mode");
  }
  if (key == "null" || key == "nullstr") {
    ThrowCopyError(SQLSTATE_SYNTAX_ERROR, "cannot specify NULL in BINARY mode");
  }
  if (key == "default") {
    ThrowCopyError(SQLSTATE_SYNTAX_ERROR,
                   "cannot specify DEFAULT in BINARY mode");
  }
  if (key == "header") {
    ThrowCopyError(SQLSTATE_FEATURE_NOT_SUPPORTED,
                   "cannot specify HEADER in BINARY mode");
  }
  if (key == "quote" || key == "escape" || key == "force_quote" ||
      key == "force_not_null" || key == "force_null") {
    ThrowRequiresCsv(absl::AsciiStrToUpper(key.GetIdentifierName()));
  }
  ThrowNotRecognized(key.GetIdentifierName());
}

std::string UnescapeNewLine(const std::string& text) {
  return absl::StrReplaceAll(absl::StrReplaceAll(text, {{"\\r", "\r"}}),
                             {{"\\n", "\n"}});
}

LogicalTypeId FormatOptionType(CopyOptionId id) {
  return id == CopyOptionId::DATE_FORMAT ? LogicalTypeId::DATE
                                         : LogicalTypeId::TIMESTAMP;
}

CopyOptionId FormatOptionId(const Identifier& key) {
  if (key == "dateformat" || key == "date_format") {
    return CopyOptionId::DATE_FORMAT;
  }
  if (key == "timestampformat" || key == "timestamp_format") {
    return CopyOptionId::TIMESTAMP_FORMAT;
  }
  return CopyOptionId::IGNORED;
}

CsvOptionValue ParsePostgresWriteOption(const Identifier& key,
                                        std::span<const Value> values) {
  if (key == "new_line") {
    return TextOption(CopyOptionId::NEW_LINE,
                      UnescapeNewLine(OptionText(values)));
  }
  if (key == "prefix") {
    return TextOption(CopyOptionId::PREFIX, OptionText(values));
  }
  if (key == "suffix") {
    return TextOption(CopyOptionId::SUFFIX, OptionText(values));
  }
  if (key == "comment") {
    auto option = Option(CopyOptionId::COMMENT);
    option.byte = OptionalByte(RequiredText(values, "comment"), "comment");
    return option;
  }
  if (key == "strict_mode") {
    auto option = Option(CopyOptionId::STRICT_MODE);
    option.flag = ParsePostgresBoolOption(values, "strict_mode");
    return option;
  }
  const auto format = FormatOptionId(key);
  if (format != CopyOptionId::IGNORED) {
    return TextOption(format, ParseDateFormatOption(FormatOptionType(format),
                                                    OptionText(values)));
  }
  return Option(CopyOptionId::IGNORED);
}

CsvOptionValue ParsePostgresOption(CopyFormat format, bool from,
                                   const Identifier& key,
                                   std::span<const Value> values) {
  const bool csv = format == CopyFormat::CSV;
  if (key == "format") {
    return Option(CopyOptionId::IGNORED);
  }
  if (format == CopyFormat::BINARY) {
    return ParsePostgresBinaryOption(from, key, values);
  }
  if (csv && !from) {
    auto option = ParsePostgresWriteOption(key, values);
    if (option.id != CopyOptionId::IGNORED) {
      return option;
    }
  }
  if (IsDelimiterKey(key)) {
    return TextOption(
      CopyOptionId::DELIMITER,
      ParseDelimiter(format, RequiredText(values, "delimiter")));
  }
  if (key == "null" || key == "nullstr") {
    if (values.size() != 1) {
      ThrowInvalid("NULL requires a single string value");
    }
    const auto& value = values[0];
    if (value.IsNull() || value.type().id() != LogicalTypeId::LIST) {
      return TextOption(CopyOptionId::NULL_STR, value.ToString());
    }
    if (csv && from) {
      return TextOption(CopyOptionId::FOREIGN, key.GetIdentifierName());
    }
    const auto& texts = ListValue::GetChildren(value);
    if (texts.size() != 1 || texts[0].IsNull()) {
      ThrowInvalid("NULL requires a single string value");
    }
    return TextOption(CopyOptionId::NULL_STR, texts[0].ToString());
  }
  if (key == "header") {
    CsvOptionValue option;
    ParseHeader(option, values);
    return option;
  }
  if (key == "default") {
    return TextOption(CopyOptionId::DEFAULT_STR,
                      RequiredText(values, "default"));
  }
  auto common = ParsePostgresCommonOption(key, values);
  if (common.id != CopyOptionId::IGNORED) {
    return common;
  }
  if (key == "compression") {
    auto option = Option(CopyOptionId::COMPRESSION);
    option.compression = FileCompressionType(OptionText(values));
    return option;
  }
  if (key == "encoding") {
    return TextOption(CopyOptionId::ENCODING,
                      CopyEncodingName(OptionText(values), true));
  }
  if (key == "rendering") {
    auto option = Option(CopyOptionId::RENDERING);
    option.rendering =
      ValueRenderingFromString(OptionText(values), "RENDERING");
    return option;
  }
  if (key == "quote" || key == "escape") {
    const bool quote = key == "quote";
    if (!csv) {
      ThrowRequiresCsv(quote ? "QUOTE" : "ESCAPE");
    }
    auto option = Option(quote ? CopyOptionId::QUOTE : CopyOptionId::ESCAPE);
    const auto text = OptionText(values);
    if (from || !text.empty()) {
      option.byte = SingleByte(text, quote ? "quote" : "escape");
    }
    return option;
  }
  if (key == "force_quote" || key == "force_not_null" || key == "force_null") {
    const auto name = absl::AsciiStrToUpper(key.GetIdentifierName());
    if (!csv) {
      ThrowRequiresCsv(name);
    }
    auto option =
      Option(key == "force_quote"      ? CopyOptionId::FORCE_QUOTE
             : key == "force_not_null" ? CopyOptionId::FORCE_NOT_NULL
                                       : CopyOptionId::FORCE_NULL);
    option.columns = ParseColumns(values, name);
    return option;
  }
  if (csv && IsDuckDBDefault(key, values)) {
    return Option(CopyOptionId::IGNORED);
  }
  if (csv) {
    return TextOption(CopyOptionId::FOREIGN, key.GetIdentifierName());
  }
  ThrowNotRecognized(key.GetIdentifierName());
}

bool IsStar(const Value& value) {
  return value.type().id() == LogicalTypeId::VARCHAR &&
         value.GetValue<std::string>() == "*";
}

CopyColumns DuckDBColumns(const Value& value, const Identifier& key) {
  CopyColumns columns;
  if (value.type().id() != LogicalTypeId::LIST) {
    if (!IsStar(value)) {
      throw BinderException("%s expects a column list or * as parameter", key);
    }
    columns.all = true;
    return columns;
  }
  if (value.IsNull()) {
    throw BinderException(
      "%s expects a column list or * as parameter, it can't be a NULL value",
      key);
  }
  auto& children = ListValue::GetChildren(value);
  if (children.size() == 1 && IsStar(children[0])) {
    columns.all = true;
    return columns;
  }
  if (children.empty()) {
    throw BinderException("%s expects a column list or * as parameter", key);
  }
  for (auto& child : children) {
    columns.names.push_back(child.ToString());
  }
  return columns;
}

std::vector<std::string> DuckDBNulls(const Value& value,
                                     const Identifier& key) {
  std::vector<std::string> result;
  auto& child_type = value.type();
  if (child_type.id() != LogicalTypeId::LIST &&
      child_type.id() != LogicalTypeId::VARCHAR) {
    throw BinderException(
      "CSV Reader function option %s requires a string or a list as input",
      key);
  }
  if (child_type.id() == LogicalTypeId::LIST) {
    auto& list_child = ListType::GetChildType(child_type);
    const std::vector<Value>* children = nullptr;
    if (list_child.id() == LogicalTypeId::LIST) {
      auto& list_grandchild = ListType::GetChildType(list_child);
      auto& children_ref = ListValue::GetChildren(value);
      if (list_grandchild.id() != LogicalTypeId::VARCHAR ||
          children_ref.size() != 1) {
        throw BinderException(
          "CSV Reader function option %s requires a non-empty list of possible "
          "null "
          "strings (varchar) as input",
          key);
      }
      children = &ListValue::GetChildren(children_ref.back());
    } else if (list_child.id() != LogicalTypeId::VARCHAR) {
      throw BinderException(
        "CSV Reader function option %s requires a non-empty list of possible "
        "null "
        "strings (varchar) as input",
        key);
    }
    if (!children) {
      children = &ListValue::GetChildren(value);
    }
    if (children->empty()) {
      throw BinderException(
        "CSV Reader function option %s requires a non-empty list of possible "
        "null "
        "strings (varchar) as input",
        key);
    }
    for (auto& child : *children) {
      if (child.IsNull()) {
        throw BinderException(
          "CSV Reader function option %s does not accept NULL values as a "
          "valid nullstr option",
          key);
      }
      result.push_back(StringValue::Get(child));
    }
  } else {
    result.push_back(CopyOptionString(value, key));
  }
  return result;
}

std::string DuckDBRejectsName(const Value& value, const Identifier& key,
                              const std::string& empty_message) {
  auto table_name = CopyOptionString(value, key);
  if (table_name.empty()) {
    throw BinderException(empty_message);
  }
  if (sdb::pg::RequiresQuotes(table_name)) {
    throw BinderException(
      "rejects_scan option: %s requires quotes to be used as an identifier",
      table_name);
  }
  return table_name;
}

std::string_view ByteView(const char& byte) {
  return {&byte, byte == '\0' ? size_t{0} : size_t{1}};
}

void CheckNotInside(std::string_view part, std::string_view whole,
                    std::string_view part_name, std::string_view whole_name) {
  if (!part.empty() && whole.contains(part)) {
    ThrowInvalid(absl::StrCat(part_name, " must not appear in the ", whole_name,
                              " specification and vice versa"));
  }
}

void CheckComment(const char& comment, const char& quote,
                  std::string_view delimiter) {
  CheckNotInside(ByteView(comment), ByteView(quote), "COMMENT", "QUOTE");
  CheckNotInside(ByteView(comment), delimiter, "COMMENT", "DELIMITER");
}

void CheckDirection(const CopyFormatOptions& options, bool from) {
  if (!from && options.ignore_errors) {
    ThrowInvalid("COPY ON_ERROR cannot be used with COPY TO");
  }
  if (!from && options.freeze) {
    ThrowInvalid("COPY FREEZE cannot be used with COPY TO");
  }
  if (from && options.compression_level) {
    ThrowInvalid("COPY COMPRESSION_LEVEL cannot be used with COPY FROM");
  }
  if (options.reject_limit != 0 && !options.ignore_errors) {
    ThrowInvalid("COPY REJECT_LIMIT requires ON_ERROR to be set to IGNORE");
  }
}

bool SplitsAt(std::string_view text, std::string_view delimiter) {
  return !delimiter.empty() &&
         absl::StrCat(text, delimiter).find(delimiter) < text.size();
}

void CheckTextFormat(const CopyFormatOptions& options, bool from) {
  const bool csv = options.format == CopyFormat::CSV;
  if ((from || !csv) &&
      options.delimiter.find_first_of("\r\n") != std::string::npos) {
    ThrowInvalid("COPY delimiter cannot be newline or carriage return");
  }
  if (options.prefix.empty() != options.suffix.empty()) {
    ThrowInvalid(
      "COPY ... (FORMAT CSV) must have both PREFIX and SUFFIX, or none at all");
  }
  if (!options.prefix.empty() && options.header) {
    ThrowInvalid(
      "COPY ... (FORMAT CSV)'s HEADER cannot be combined with PREFIX/SUFFIX");
  }
  if (options.null_str.find_first_of("\r\n") != std::string::npos) {
    ThrowInvalid(
      "COPY null representation cannot use newline or carriage return");
  }
  if (options.has_default &&
      options.default_str.find_first_of("\r\n") != std::string::npos) {
    ThrowInvalid(
      "COPY default representation cannot use newline or carriage return");
  }
  if (!csv && TEXT_RESERVED_DELIMITERS.contains(options.delimiter)) {
    ThrowInvalid(
      absl::StrCat("COPY delimiter cannot be \"", options.delimiter, "\""));
  }
  if (options.header_match && !from) {
    ThrowCopyError(SQLSTATE_FEATURE_NOT_SUPPORTED,
                   "cannot use \"match\" with HEADER in COPY TO");
  }
  const auto quote = csv ? ByteView(options.quote) : std::string_view{};
  if (!quote.empty() && options.delimiter == quote) {
    ThrowInvalid("COPY delimiter and quote must be different");
  }
  CheckNotInside(quote, options.delimiter, "QUOTE", "DELIMITER");
  CheckComment(options.comment, options.quote, options.delimiter);
  if (options.strict_mode) {
    CheckNotInside(ByteView(options.escape), options.null_str, "ESCAPE",
                   "NULL");
  }
  const auto check_columns = [&](const CopyColumns& columns,
                                 std::string_view option, bool allowed_from) {
    if ((columns.all || !columns.names.empty()) && from != allowed_from) {
      ThrowInvalid(absl::StrCat("COPY ", option, " cannot be used with ",
                                from ? "COPY FROM" : "COPY TO"));
    }
  };
  check_columns(options.force_quote, "FORCE_QUOTE", false);
  check_columns(options.force_not_null, "FORCE_NOT_NULL", true);
  check_columns(options.force_null, "FORCE_NULL", true);
  if (SplitsAt(options.null_str, options.delimiter)) {
    ThrowInvalid(
      "COPY delimiter character must not appear in the NULL specification");
  }
  if (!quote.empty() && options.null_str.contains(quote)) {
    ThrowInvalid(
      "CSV quote character must not appear in the NULL specification");
  }
  if (options.has_default) {
    if (!from) {
      ThrowInvalid("COPY DEFAULT cannot be used with COPY TO");
    }
    if (SplitsAt(options.default_str, options.delimiter)) {
      ThrowInvalid(
        "COPY delimiter character must not appear in the DEFAULT "
        "specification");
    }
    if (!quote.empty() && options.default_str.contains(quote)) {
      ThrowInvalid(
        "CSV quote character must not appear in the DEFAULT specification");
    }
    if (options.default_str == options.null_str) {
      ThrowInvalid(
        "NULL specification and DEFAULT specification cannot be the same");
    }
  }
}

void ApplyCopyOption(CopyFormatOptions& options, const CsvOptionValue& option) {
  switch (option.id) {
    case CopyOptionId::DELIMITER:
      options.delimiter = option.text;
      break;
    case CopyOptionId::NULL_STR:
      options.null_str = option.text;
      break;
    case CopyOptionId::HEADER:
      options.header = option.flag;
      options.header_match |= option.match;
      break;
    case CopyOptionId::DEFAULT_STR:
      options.has_default = true;
      options.default_str = option.text;
      break;
    case CopyOptionId::IGNORE_ERRORS:
      options.ignore_errors = option.flag;
      break;
    case CopyOptionId::REJECTS_LIMIT:
      options.reject_limit = static_cast<idx_t>(option.number);
      break;
    case CopyOptionId::LOG_VERBOSITY:
      options.log_verbosity = option.verbosity;
      break;
    case CopyOptionId::FREEZE:
      options.freeze = option.flag;
      break;
    case CopyOptionId::COMPRESSION:
      options.compression = option.compression;
      break;
    case CopyOptionId::COMPRESSION_LEVEL:
      options.compression_level = option.number;
      break;
    case CopyOptionId::ENCODING:
      options.encoding = option.text;
      break;
    case CopyOptionId::RENDERING:
      options.rendering = option.rendering;
      break;
    case CopyOptionId::QUOTE:
      options.quote = option.byte;
      break;
    case CopyOptionId::ESCAPE:
      options.escape = option.byte;
      break;
    case CopyOptionId::COMMENT:
      options.comment = option.byte;
      break;
    case CopyOptionId::STRICT_MODE:
      options.strict_mode = option.flag;
      break;
    case CopyOptionId::FORCE_QUOTE:
      options.force_quote = option.columns;
      break;
    case CopyOptionId::FORCE_NOT_NULL:
      options.force_not_null = option.columns;
      break;
    case CopyOptionId::FORCE_NULL:
      options.force_null = option.columns;
      break;
    case CopyOptionId::NEW_LINE:
      options.new_line = option.text;
      break;
    case CopyOptionId::PREFIX:
      options.prefix = option.text;
      break;
    case CopyOptionId::SUFFIX:
      options.suffix = option.text;
      break;
    case CopyOptionId::DATE_FORMAT:
      options.date_format = option.text;
      break;
    case CopyOptionId::TIMESTAMP_FORMAT:
      options.timestamp_format = option.text;
      break;
    case CopyOptionId::FOREIGN:
      options.foreign.push_back(option.text);
      break;
    default:
      break;
  }
}

}  // namespace

void AddDefaultDelimiter(identifier_map_t<std::vector<Value>>& options) {
  if (absl::c_none_of(options, [](const auto& option) {
        return IsDelimiterKey(option.first);
      })) {
    options.emplace("delimiter", std::vector{Value{","}});
  }
}

CsvOptionValue ParseReadCsvOption(const Identifier& key, const Value& value) {
  CsvOptionValue option;
  if (IsDelimiterKey(key)) {
    option =
      TextOption(CopyOptionId::DELIMITER,
                 ParseDelimiter(CopyFormat::CSV, CopyOptionString(value, key)));
  } else if (key == "quote" || key == "comment" || key == "escape") {
    option.id = key == "quote"     ? CopyOptionId::QUOTE
                : key == "comment" ? CopyOptionId::COMMENT
                                   : CopyOptionId::ESCAPE;
    option.byte =
      OptionalByte(CopyOptionString(value, key), key.GetIdentifierName());
  } else if (key == "new_line") {
    option.id = CopyOptionId::NEW_LINE;
    const auto text = CopyOptionString(value, key);
    if (text == "\\n") {
      option.new_line = NewLineIdentifier::SINGLE_N;
    } else if (text == "\\r") {
      option.new_line = NewLineIdentifier::SINGLE_R;
    } else if (text == "\\r\\n") {
      option.new_line = NewLineIdentifier::CARRY_ON;
    } else {
      throw InvalidInputException(
        absl::StrCat("This is not accepted as a newline: ", text));
    }
  } else if (const auto id = FormatOptionId(key); id != CopyOptionId::IGNORED) {
    option =
      TextOption(id, ParseDateFormatOption(FormatOptionType(id),
                                           CopyOptionString(value, key)));
  } else if (key == "nullstr" || key == "null") {
    option.id = CopyOptionId::NULL_STR;
    option.texts = DuckDBNulls(value, key);
  } else if (key == "compression") {
    option.id = CopyOptionId::COMPRESSION;
    option.compression = FileCompressionType(CopyOptionString(value, key));
  } else if (key == "header" || key == "strict_mode" || key == "auto_detect" ||
             key == "ignore_errors" || key == "null_padding" ||
             key == "parallel" || key == "allow_quoted_nulls" ||
             key == "store_rejects" || key == "escape_sequences") {
    option.id = key == "header"               ? CopyOptionId::HEADER
                : key == "strict_mode"        ? CopyOptionId::STRICT_MODE
                : key == "auto_detect"        ? CopyOptionId::AUTO_DETECT
                : key == "ignore_errors"      ? CopyOptionId::IGNORE_ERRORS
                : key == "null_padding"       ? CopyOptionId::NULL_PADDING
                : key == "parallel"           ? CopyOptionId::PARALLEL
                : key == "allow_quoted_nulls" ? CopyOptionId::ALLOW_QUOTED_NULLS
                : key == "store_rejects"      ? CopyOptionId::STORE_REJECTS
                                              : CopyOptionId::ESCAPE_SEQUENCES;
    option.flag = CopyOptionBool(value, key);
  } else if (key == "sample_size") {
    option.id = CopyOptionId::SAMPLE_SIZE;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 1 && option.number != -1) {
      throw BinderException(
        "Unsupported parameter for SAMPLE_SIZE: cannot be smaller than 1");
    }
  } else if (key == "skip") {
    option.id = CopyOptionId::SKIP;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 0) {
      throw InvalidInputException(
        "skip_rows option from read_csv scanner, must be equal or higher than "
        "0");
    }
  } else if (key == "max_line_size" || key == "maximum_line_size") {
    option.id = CopyOptionId::MAX_LINE_SIZE;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 0) {
      throw BinderException(
        "Invalid value for MAX_LINE_SIZE parameter: it cannot be smaller than "
        "0");
    }
  } else if (key == "buffer_size") {
    option.id = CopyOptionId::BUFFER_SIZE;
    const auto size = NumericCast<idx_t>(CopyOptionInteger(value, key));
    if (size == 0) {
      throw InvalidInputException("Buffer Size option must be higher than 0");
    }
    option.number = static_cast<int64_t>(size);
  } else if (key == "decimal_separator") {
    option =
      TextOption(CopyOptionId::DECIMAL_SEPARATOR, CopyOptionString(value, key));
    if (option.text != "." && option.text != ",") {
      throw BinderException(
        "Unsupported parameter for DECIMAL_SEPARATOR: should be '.' or ','");
    }
  } else if (key == "rendering") {
    option.id = CopyOptionId::RENDERING;
    option.rendering =
      ValueRenderingFromString(CopyOptionString(value, key), "rendering");
  } else if (key == "force_not_null" || key == "force_null") {
    option.id = key == "force_not_null" ? CopyOptionId::FORCE_NOT_NULL
                                        : CopyOptionId::FORCE_NULL;
    option.columns = DuckDBColumns(value, key);
  } else if (key == "rejects_table") {
    option = TextOption(
      CopyOptionId::REJECTS_TABLE,
      DuckDBRejectsName(value, key, "REJECTS_TABLE option cannot be empty"));
  } else if (key == "rejects_scan") {
    option = TextOption(
      CopyOptionId::REJECTS_SCAN,
      DuckDBRejectsName(value, key, "rejects_scan option cannot be empty"));
  } else if (key == "rejects_limit") {
    option.id = CopyOptionId::REJECTS_LIMIT;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 0) {
      throw BinderException(
        "Unsupported parameter for REJECTS_LIMIT: cannot be negative");
    }
  } else if (key == "rejects_line_size_limit") {
    option.id = CopyOptionId::REJECTS_LINE_SIZE_LIMIT;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 0) {
      throw BinderException(
        "Unsupported parameter for REJECTS_LINE_SIZE_LIMIT: cannot be "
        "negative");
    }
  } else if (key == "encoding") {
    option = TextOption(CopyOptionId::ENCODING,
                        CopyEncodingName(CopyOptionString(value, key), false));
  } else if (key == "utf8_validation") {
    option.id = CopyOptionId::UTF8_VALIDATION;
    option.utf8 = ParseUtf8Validation(CopyOptionString(value, key));
  } else if (key == "thousands") {
    option.id = CopyOptionId::THOUSANDS;
    if (!value.IsNull()) {
      const auto text = CopyOptionString(value, key);
      if (text.size() > 1) {
        throw BinderException(
          "Unsupported parameter for THOUSANDS: should be max one character");
      }
      if (!text.empty()) {
        option.flag = true;
        option.byte = text[0];
      }
    }
  } else {
    throw BinderException("Unrecognized option for CSV reader %s", key);
  }
  return option;
}

void CheckReadCsvOptions(const ReadCsvOptionView& view) {
  const auto quote = ByteView(view.quote);
  const auto escape = ByteView(view.escape);
  CheckNotInside(quote, view.delimiter, "QUOTE", "DELIMITER");
  CheckNotInside(escape, view.delimiter, "ESCAPE", "DELIMITER");
  CheckComment(view.comment, view.quote, view.delimiter);
  CheckNotInside(ByteView(view.thousands), view.decimal_separator, "THOUSANDS",
                 "DECIMAL_SEPARATOR");
  for (const auto& null_str : view.nulls) {
    CheckNotInside(view.delimiter, null_str, "DELIMITER", "NULL");
    CheckNotInside(quote, null_str, "QUOTE", "NULL");
    if ((view.escape_sequences || !view.strict_mode) && null_str.size() == 2 &&
        null_str[0] == view.escape && null_str[1] != '\0') {
      continue;
    }
    CheckNotInside(escape, null_str, "ESCAPE", "NULL");
  }
}

std::string ParseDateFormatOption(LogicalTypeId type, const std::string& text) {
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
    throw BinderException(
      "%s expects a non-null boolean value (e.g. TRUE or 1)", key);
  }
  if (value.type().id() == LogicalTypeId::LIST) {
    auto& children = ListValue::GetChildren(value);
    if (children.empty()) {
      return true;
    }
    if (children.size() > 1) {
      throw BinderException(
        "%s expects a single argument as a boolean value (e.g. TRUE or 1)",
        key);
    }
    return CopyOptionBool(children[0], key);
  }
  if (value.type() == LogicalType::FLOAT ||
      value.type() == LogicalType::DOUBLE ||
      value.type().id() == LogicalTypeId::DECIMAL) {
    throw BinderException("%s expects a boolean value (e.g. TRUE or 1)", key);
  }
  return BooleanValue::Get(value.DefaultCastAs(LogicalType::BOOLEAN));
}

bool CopyOptionBool(std::span<const Value> values, const Identifier& key) {
  if (values.empty()) {
    return true;
  }
  if (values.size() > 1) {
    throw BinderException(
      "%s expects a single argument as a boolean value (e.g. TRUE or 1)", key);
  }
  return CopyOptionBool(values[0], key);
}

std::string CopyOptionString(const Value& value, const Identifier& key) {
  if (value.IsNull()) {
    return {};
  }
  if (value.type().id() == LogicalTypeId::LIST) {
    auto& children = ListValue::GetChildren(value);
    if (children.size() != 1) {
      throw BinderException("%s expects a single argument as a string value",
                            key);
    }
    return CopyOptionString(children[0], key);
  }
  if (value.type().id() != LogicalTypeId::VARCHAR) {
    throw BinderException("%s expects a string argument!", key);
  }
  return value.GetValue<std::string>();
}

std::vector<std::pair<std::string, std::string>> CopyOptionKeyValues(
  const Value& kv_struct, const std::string& what, bool text) {
  auto& kv_struct_type = kv_struct.type();
  if (kv_struct.IsNull() || kv_struct_type.id() != LogicalTypeId::STRUCT) {
    throw BinderException("Expected %s to be a STRUCT", what);
  }
  std::vector<std::pair<std::string, std::string>> result;
  auto& values = StructValue::GetChildren(kv_struct);
  result.reserve(values.size());
  for (idx_t i = 0; i < values.size(); i++) {
    const auto& value = values[i];
    const auto& key =
      StructType::GetChildName(kv_struct_type, i).GetIdentifierName();
    if (value.IsNull()) {
      throw BinderException("Metadata value for key \"%s\" must not be NULL",
                            key);
    }
    auto bytes = value.type().id() == LogicalTypeId::BLOB
                   ? StringValue::Get(value)
                   : value.ToString();
    if (text && !irs::utf8_utils::IsValid(bytes.data(), bytes.size())) {
      throw BinderException("Metadata value for key \"%s\" is not valid UTF-8",
                            key);
    }
    if (text && bytes.find('\0') != std::string::npos) {
      throw BinderException(
        "Metadata value for key \"%s\" must not contain NUL bytes", key);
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
    throw BinderException(
      "COMPRESSION_LEVEL needs a gzip or zstd compressed file");
  }
}

CopyCompression ParseCompressionOptions(
  optional_ptr<const Value> compression, optional_ptr<const Value> level,
  std::initializer_list<BlockCodec> block_codecs,
  std::optional<BlockCodec> default_block, std::string_view format) {
  CopyCompression result;
  if (level) {
    result.level = CopyOptionInteger(*level, "compression_level");
  }
  const auto name =
    compression ? CopyOptionString(*compression, "compression") : std::string();
  if (block_codecs.size() == 0) {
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

static optional_ptr<const Value> SingleCompressionOption(
  const identifier_map_t<std::vector<Value>>& options, const char* key) {
  auto it = options.find(key);
  if (it == options.end()) {
    return nullptr;
  }
  if (it->second.size() != 1) {
    throw BinderException("%s requires exactly one argument",
                          absl::AsciiStrToUpper(key));
  }
  return &it->second[0];
}

CopyCompression ParseCompressionOptions(
  const identifier_map_t<std::vector<Value>>& options,
  std::initializer_list<BlockCodec> block_codecs,
  std::optional<BlockCodec> default_block, std::string_view format) {
  const auto compression = SingleCompressionOption(options, "compression");
  const auto codec = block_codecs.size() == 0
                       ? nullptr
                       : SingleCompressionOption(options, "codec");
  const auto level = SingleCompressionOption(options, "compression_level");
  auto result =
    ParseCompressionOptions(compression ? compression : codec, level,
                            block_codecs, default_block, format);
  if (compression && codec &&
      ParseCompressionOptions(codec, nullptr, block_codecs, default_block,
                              format)
          .block != result.block) {
    throw BinderException(
      "COMPRESSION '%s' and CODEC '%s' name different codecs",
      compression->ToString(), codec->ToString());
  }
  return result;
}

void TakeBlockCompressionOptions(identifier_map_t<std::vector<Value>>& options,
                                 std::initializer_list<BlockCodec> block_codecs,
                                 std::string_view format) {
  ParseCompressionOptions(options, block_codecs, std::nullopt, format);
  options.erase("compression");
  options.erase("codec");
}

int64_t CopyOptionInteger(const Value& value, const Identifier& key) {
  if (value.IsNull()) {
    throw BinderException("%s expects a non-null integer value", key);
  }
  if (value.type().id() == LogicalTypeId::LIST) {
    auto& children = ListValue::GetChildren(value);
    if (children.size() != 1) {
      throw BinderException("%s expects a single argument as an integer value",
                            key);
    }
    return CopyOptionInteger(children[0], key);
  }
  return value.GetValue<int64_t>();
}

void ThrowCopyError(std::string_view sqlstate, std::string_view message) {
  ThrowCopyError(sqlstate, message, {});
}

InvalidInputException CopyError(std::string_view sqlstate,
                                std::string_view message,
                                std::string_view context,
                                std::string_view detail,
                                std::string_view hint) {
  irs::containers::FlatHashMap<std::string, std::string> extra_info{
    {"sqlstate", std::string{sqlstate}}};
  if (!context.empty()) {
    extra_info.emplace("context", context);
  }
  if (!detail.empty()) {
    extra_info.emplace("detail", detail);
  }
  if (!hint.empty()) {
    extra_info.emplace("hint", hint);
  }
  return InvalidInputException(extra_info, message);
}

void ThrowCopyError(std::string_view sqlstate, std::string_view message,
                    std::string_view context, std::string_view detail,
                    std::string_view hint) {
  throw CopyError(sqlstate, message, context, detail, hint);
}

CopyFormatOptions ParseCopyFormatOptions(
  CopyFormat format, bool from,
  const identifier_map_t<std::vector<Value>>& options) {
  CopyFormatOptions result;
  result.format = format;
  if (format == CopyFormat::CSV) {
    result.delimiter = ",";
    result.null_str.clear();
  }
  bool escape_set = false;
  const auto apply = [&](const auto& entry) {
    ApplyCopyOption(
      result, ParsePostgresOption(format, from, entry.first, entry.second));
    escape_set |= entry.first == "escape";
  };
  for (const auto option : COPY_FORMAT_OPTIONS) {
    if (const auto entry = options.find(Identifier{option});
        entry != options.end()) {
      apply(*entry);
    }
  }
  for (const auto* entry : CopyOptionsByName(options)) {
    if (!IsCopyFormatOption(entry->first)) {
      apply(*entry);
    }
  }
  if (format == CopyFormat::CSV && !escape_set) {
    result.escape = result.quote;
  }
  return result;
}

void CheckCopyFormatOptions(const CopyFormatOptions& options, bool from) {
  if (options.format != CopyFormat::BINARY) {
    CheckTextFormat(options, from);
  }
  CheckDirection(options, from);
  if (!from && !options.foreign.empty()) {
    ThrowNotRecognized(options.foreign.front());
  }
  CheckCopyCompression(options.compression, options.compression_level);
}

void NormalizeCopyErrorOptions(identifier_map_t<std::vector<Value>>& options) {
  auto on_error = options.find("on_error");
  if (on_error != options.end()) {
    const auto value = OptionText(on_error->second);
    const bool ignore = absl::EqualsIgnoreCase(value, "ignore");
    if (!ignore && !absl::EqualsIgnoreCase(value, "stop")) {
      ThrowInvalid(absl::StrCat("invalid value for parameter \"on_error\": \"",
                                value, "\""));
    }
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

bool IsCopyFormatOption(const Identifier& key) {
  for (auto option : COPY_FORMAT_OPTIONS) {
    if (key == option) {
      return true;
    }
  }
  return false;
}

CopyLogVerbosity ParseCopyLogVerbosity(std::span<const Value> values) {
  const auto text = OptionText(values);
  if (absl::EqualsIgnoreCase(text, "default")) {
    return CopyLogVerbosity::DEFAULT;
  }
  if (absl::EqualsIgnoreCase(text, "verbose")) {
    return CopyLogVerbosity::VERBOSE;
  }
  if (absl::EqualsIgnoreCase(text, "silent")) {
    return CopyLogVerbosity::SILENT;
  }
  ThrowInvalid(
    absl::StrCat("COPY LOG_VERBOSITY \"", text, "\" not recognized"));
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
        ThrowCopyError(SQLSTATE_INVALID_COLUMN_REFERENCE,
                       absl::StrCat(option.GetIdentifierName(), " column \"",
                                    name, "\" not referenced by COPY"));
      }
      throw BinderException(
        "%s expected to find %s, but it was not found in the table", option,
        name);
    }
    mask[found.position] = true;
  }
  return mask;
}

std::string CopyEncodingName(const std::string& name, bool postgres) {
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
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        absl::StrCat("COPY ENCODING \"", name, "\" is not supported"));
    }
  }
  ThrowInvalid("argument to option \"encoding\" must be a valid encoding name");
}

std::string CopyEncodingTitle(const std::string& name) {
  std::string title;
  title.reserve(name.size());
  for (auto c : name) {
    if (c != '-' && c != '_') {
      title.push_back(absl::ascii_toupper(c));
    }
  }
  return title;
}

bool IsCopyTimestampType(LogicalTypeId id) {
  switch (id) {
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return true;
    default:
      return false;
  }
}

std::unique_ptr<Expression> BindCopyTimeFormat(
  ClientContext& context, std::unique_ptr<Expression>& expr,
  std::string_view date_format, std::string_view timestamp_format) {
  const auto id = expr->GetReturnType().id();
  const auto format = id == LogicalTypeId::DATE ? date_format
                      : IsCopyTimestampType(id) ? timestamp_format
                                                : std::string_view();
  if (format.empty()) {
    return nullptr;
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
