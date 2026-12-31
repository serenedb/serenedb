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
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/binder.hpp"
#include "server/parser/sql_utils.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {
namespace {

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
  "format",           "delimiter",     "delim",         "sep",
  "separator",        "null",          "nullstr",       "header",
  "default",          "ignore_errors", "rejects_limit", "reject_limit",
  "compression",      "quote",         "escape",        "force_quote",
  "force_not_null",   "force_null",    "on_error",      "log_verbosity",
  "freeze",           "encoding",      "rendering",     "compression_level",
  "file_compression",
};

constexpr const char* ISO_DATE_FORMAT = "%Y-%m-%d";
constexpr const char* ISO_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ";

[[noreturn]] void ThrowRequiresCsv(std::string_view option) {
  ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                 absl::StrCat("COPY ", option, " requires CSV mode"));
}

[[noreturn]] void ThrowNotRecognized(std::string_view option) {
  ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                 absl::StrCat("COPY option \"", option, "\" not recognized"));
}

[[noreturn]] void ThrowInvalid(const std::string& message) {
  ThrowCopyError(ERRCODE_INVALID_PARAMETER_VALUE, message);
}

std::string OptionText(std::span<const Value> values) {
  return values.empty() ? std::string() : values[0].ToString();
}

char OptionChar(std::span<const Value> values, std::string_view what) {
  const auto text = OptionText(values);
  if (text.size() != 1) {
    ThrowCopyError(
      ERRCODE_FEATURE_NOT_SUPPORTED,
      absl::StrCat("COPY ", what, " must be a single one-byte character"));
  }
  return text[0];
}

int64_t ParseBigint(std::span<const Value> values, std::string_view option) {
  if (values.empty()) {
    ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                   absl::StrCat(option, " requires a numeric value"));
  }
  const auto text = OptionText(values);
  int64_t result = 0;
  const auto end = text.data() + text.size();
  const auto parsed = fast_float::from_chars(text.data(), end, result);
  if (parsed.ec != std::errc() || parsed.ptr != end) {
    ThrowCopyError(
      ERRCODE_INVALID_TEXT_REPRESENTATION,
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
    ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                   "header requires a Boolean value or \"match\"");
  }
}

CopyColumns ParseColumns(std::span<const Value> values,
                         std::string_view option) {
  if (values.empty()) {
    ThrowCopyError(
      ERRCODE_SYNTAX_ERROR,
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

CsvOptionValue ParsePostgresBinaryOption(const CopyDialect& dialect,
                                         const Identifier& key,
                                         std::span<const Value> values) {
  auto common = ParsePostgresCommonOption(key, values);
  if (common.id != CopyOptionId::IGNORED) {
    if (common.id == CopyOptionId::IGNORE_ERRORS && dialect.from &&
        common.flag) {
      ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                     "only ON_ERROR STOP is allowed in BINARY mode");
    }
    return common;
  }
  if (IsDelimiterKey(key)) {
    ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                   "cannot specify DELIMITER in BINARY mode");
  }
  if (key == "null" || key == "nullstr") {
    ThrowCopyError(ERRCODE_SYNTAX_ERROR, "cannot specify NULL in BINARY mode");
  }
  if (key == "default") {
    ThrowCopyError(ERRCODE_SYNTAX_ERROR,
                   "cannot specify DEFAULT in BINARY mode");
  }
  if (key == "header") {
    ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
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
  const auto format = FormatOptionId(key);
  if (format != CopyOptionId::IGNORED) {
    return TextOption(format, ParseDateFormatOption(FormatOptionType(format),
                                                    OptionText(values)));
  }
  return Option(CopyOptionId::IGNORED);
}

CsvOptionValue ParsePostgresOption(const CopyDialect& dialect,
                                   const Identifier& key,
                                   std::span<const Value> values) {
  const bool csv = dialect.format == CopyFormat::CSV;
  if (key == "format") {
    return Option(CopyOptionId::IGNORED);
  }
  if (dialect.format == CopyFormat::BINARY) {
    return ParsePostgresBinaryOption(dialect, key, values);
  }
  if (csv && !dialect.from) {
    auto option = ParsePostgresWriteOption(key, values);
    if (option.id != CopyOptionId::IGNORED) {
      return option;
    }
  }
  if (dialect.empty_disables && (key == "quote" || key == "escape") &&
      OptionText(values).empty()) {
    return Option(key == "quote" ? CopyOptionId::QUOTE : CopyOptionId::ESCAPE);
  }
  if (IsDelimiterKey(key)) {
    auto option = Option(CopyOptionId::DELIMITER);
    option.byte = OptionChar(values, "delimiter");
    return option;
  }
  if (key == "null" || key == "nullstr") {
    if (values.size() != 1) {
      ThrowInvalid("NULL requires a single string value");
    }
    const auto& value = values[0];
    if (value.IsNull() || value.type().id() != LogicalTypeId::LIST) {
      return TextOption(CopyOptionId::NULL_STR, value.ToString());
    }
    if (csv && dialect.from) {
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
    if (values.empty()) {
      ThrowCopyError(ERRCODE_SYNTAX_ERROR, "default requires a parameter");
    }
    return TextOption(CopyOptionId::DEFAULT_STR, values[0].ToString());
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
    option.byte = OptionChar(values, quote ? "quote" : "escape");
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

char DuckDBByte(const Value& value, const Identifier& key,
                const std::string& name) {
  const auto text = CopyOptionString(value, key);
  if (text.size() > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("The ", name, " option cannot exceed a size of 1 byte."));
  }
  return text.empty() ? '\0' : text[0];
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

std::vector<std::string> DuckDBNulls(const CopyDialect& dialect,
                                     const Value& value,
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
  if (result.size() > 1 && !dialect.from) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("CSV Writer function option ", SQLQuotedIdentifier::ToString(key),
              " only accepts one nullstr value."));
  }
  return result;
}

bool ParseDuckDBBaseOption(const CopyDialect& dialect, const Identifier& key,
                           const Value& value, CsvOptionValue& option) {
  if (key.StartsWith("delim") || key.StartsWith("sep")) {
    option.id = CopyOptionId::DELIMITER;
    option.text = CopyOptionString(value, key);
    if (dialect.tab_escape) {
      absl::StrReplaceAll({{"\\t", "\t"}}, &option.text);
    }
    if (option.text.size() > dialect.max_delimiter_bytes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("The delimiter option cannot exceed a size of ",
                              dialect.max_delimiter_bytes, " bytes."));
    }
  } else if (key == "quote" || key == "comment" || key == "escape") {
    option.id = key == "quote"     ? CopyOptionId::QUOTE
                : key == "comment" ? CopyOptionId::COMMENT
                                   : CopyOptionId::ESCAPE;
    option.byte = DuckDBByte(value, key, key.GetIdentifierName());
  } else if (key == "new_line") {
    option.id = CopyOptionId::NEW_LINE;
    const auto text = CopyOptionString(value, key);
    if (!dialect.from) {
      option.text = UnescapeNewLine(text);
    } else if (text == "\\n") {
      option.new_line = NewLineIdentifier::SINGLE_N;
    } else if (text == "\\r") {
      option.new_line = NewLineIdentifier::SINGLE_R;
    } else if (text == "\\r\\n") {
      option.new_line = NewLineIdentifier::CARRY_ON;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("This is not accepted as a newline: ", text));
    }
  } else if (FormatOptionId(key) != CopyOptionId::IGNORED) {
    const auto id = FormatOptionId(key);
    option =
      TextOption(id, ParseDateFormatOption(FormatOptionType(id),
                                           CopyOptionString(value, key)));
  } else if (key == "header") {
    option.id = CopyOptionId::HEADER;
    option.flag = CopyOptionBool(value, key);
  } else if (key == "nullstr" || key == "null") {
    option.id = CopyOptionId::NULL_STR;
    option.texts = DuckDBNulls(dialect, value, key);
  } else if (!dialect.from && key == "compression") {
    option.id = CopyOptionId::COMPRESSION;
    option.compression = FileCompressionType(CopyOptionString(value, key));
  } else if (key == "strict_mode") {
    option.id = CopyOptionId::STRICT_MODE;
    option.flag = CopyOptionBool(value, key);
  } else {
    return false;
  }
  return true;
}

std::string DuckDBRejectsName(const Value& value, const Identifier& key,
                              const std::string& empty_message) {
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

CsvOptionValue ParseDuckDBReadOption(const Identifier& key,
                                     const Value& value) {
  CsvOptionValue option;
  if (key == "auto_detect" || key == "ignore_errors" || key == "null_padding" ||
      key == "parallel" || key == "allow_quoted_nulls" ||
      key == "store_rejects" || key == "escape_sequences") {
    option.id = key == "auto_detect"          ? CopyOptionId::AUTO_DETECT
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "Unsupported parameter for SAMPLE_SIZE: cannot be smaller than 1"));
    }
  } else if (key == "skip") {
    option.id = CopyOptionId::SKIP;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("skip_rows option from read_csv scanner, must be "
                              "equal or higher than 0"));
    }
  } else if (key == "max_line_size" || key == "maximum_line_size") {
    option.id = CopyOptionId::MAX_LINE_SIZE;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid value for MAX_LINE_SIZE parameter: it "
                              "cannot be smaller than 0"));
    }
  } else if (key == "buffer_size") {
    option.id = CopyOptionId::BUFFER_SIZE;
    const auto size = NumericCast<idx_t>(CopyOptionInteger(value, key));
    if (size == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Buffer Size option must be higher than 0"));
    }
    option.number = static_cast<int64_t>(size);
  } else if (key == "decimal_separator") {
    option =
      TextOption(CopyOptionId::DECIMAL_SEPARATOR, CopyOptionString(value, key));
    if (option.text != "." && option.text != ",") {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "Unsupported parameter for DECIMAL_SEPARATOR: should be '.' or ','"));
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Unsupported parameter for REJECTS_LIMIT: cannot be negative"));
    }
  } else if (key == "rejects_line_size_limit") {
    option.id = CopyOptionId::REJECTS_LINE_SIZE_LIMIT;
    option.number = CopyOptionInteger(value, key);
    if (option.number < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Unsupported parameter for "
                              "REJECTS_LINE_SIZE_LIMIT: cannot be negative"));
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
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unsupported parameter for THOUSANDS: should "
                                "be max one character"));
      }
      if (!text.empty()) {
        option.flag = true;
        option.byte = text[0];
      }
    }
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Unrecognized option for CSV reader ",
                            SQLQuotedIdentifier::ToString(key)));
  }
  return option;
}

CsvOptionValue ParseDuckDBWriteOption(const Identifier& key,
                                      const Value& value) {
  CsvOptionValue option;
  if (key == "force_quote") {
    option.id = CopyOptionId::FORCE_QUOTE;
    option.columns = DuckDBColumns(value, key);
  } else if (key == "prefix") {
    option = TextOption(CopyOptionId::PREFIX, CopyOptionString(value, key));
  } else if (key == "suffix") {
    option = TextOption(CopyOptionId::SUFFIX, CopyOptionString(value, key));
  } else if (key == "compression_level") {
    option.id = CopyOptionId::COMPRESSION_LEVEL;
    option.number = CopyOptionInteger(value, key);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Unrecognized option CSV writer ",
                            SQLQuotedIdentifier::ToString(key)));
  }
  return option;
}

CsvOptionValue ParseDuckDBOption(const CopyDialect& dialect,
                                 const Identifier& key,
                                 std::span<const Value> values) {
  D_ASSERT(values.size() == 1);
  const auto& value = values[0];
  CsvOptionValue option;
  if (ParseDuckDBBaseOption(dialect, key, value, option)) {
    return option;
  }
  return dialect.from ? ParseDuckDBReadOption(key, value)
                      : ParseDuckDBWriteOption(key, value);
}

void Disjoint(char a, char b, const std::string& a_name,
              const std::string& b_name) {
  if (a == '\0' || b == '\0') {
    return;
  }
  if (a == b) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(a_name, " must not appear in the ", b_name,
                            " specification and vice versa"));
  }
}

void NotInside(char a, std::string_view b, const std::string& a_name,
               const std::string& b_name) {
  if (a == '\0' || b.empty()) {
    return;
  }
  if (b.contains(a)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(a_name, " must not appear in the ", b_name,
                            " specification and vice versa"));
  }
}

void NotInside(std::string_view a, std::string_view b,
               const std::string& a_name, const std::string& b_name) {
  if (a.empty() || b.empty()) {
    return;
  }
  if (b.contains(a)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(a_name, " must not appear in the ", b_name,
                            " specification and vice versa"));
  }
}

template<typename THROW>
void CheckPrefixSuffix(std::string_view prefix, std::string_view suffix,
                       bool header, THROW&& fail) {
  if (prefix.empty() != suffix.empty()) {
    fail(
      "COPY ... (FORMAT CSV) must have both PREFIX and SUFFIX, or none at all");
  }
  if (!prefix.empty() && header) {
    fail(
      "COPY ... (FORMAT CSV)'s HEADER cannot be combined with PREFIX/SUFFIX");
  }
}

void CheckDuckDB(const CopyOptionView& view) {
  NotInside(view.quote, view.delimiter, "QUOTE", "DELIMITER");
  NotInside(view.escape, view.delimiter, "ESCAPE", "DELIMITER");
  if (view.quote != view.escape) {
    Disjoint(view.quote, view.escape, "QUOTE", "ESCAPE");
  }
  Disjoint(view.comment, view.quote, "COMMENT", "QUOTE");
  NotInside(view.comment, view.delimiter, "COMMENT", "DELIMITER");
  NotInside(view.thousands, view.decimal_separator, "THOUSANDS",
            "DECIMAL_SEPARATOR");
  for (auto& null_str : *view.nulls) {
    if (null_str.empty()) {
      continue;
    }
    NotInside(view.delimiter, null_str, "DELIMITER", "NULL");
    NotInside(view.quote, null_str, "QUOTE", "NULL");
    if ((view.escape_sequences || !view.strict_mode) && null_str.size() == 2 &&
        null_str[0] == view.escape && null_str[1] != '\0') {
      continue;
    }
    NotInside(view.escape, null_str, "ESCAPE", "NULL");
  }
  CheckPrefixSuffix(view.prefix, view.suffix, view.header,
                    [](const char* message) {
                      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                                      ERR_MSG(message));
                    });
}

void CheckPostgresDirection(bool from, const CopyFormatOptions& options) {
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

void CheckPostgres(const CopyDialect& dialect,
                   const CopyFormatOptions& options) {
  if (options.format == CopyFormat::BINARY) {
    CheckPostgresDirection(dialect.from, options);
    return;
  }
  const bool from = dialect.from;
  const bool csv = options.format == CopyFormat::CSV;
  if (from && (options.delimiter == '\r' || options.delimiter == '\n')) {
    ThrowInvalid("COPY delimiter cannot be newline or carriage return");
  }
  CheckPrefixSuffix(options.prefix, options.suffix, options.header,
                    [](const char* message) { ThrowInvalid(message); });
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
    ThrowInvalid(absl::StrCat("COPY delimiter cannot be \"",
                              std::string_view(&options.delimiter, 1), "\""));
  }
  if (options.header_match && !from) {
    ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                   "cannot use \"match\" with HEADER in COPY TO");
  }
  if (csv && options.quote != '\0' && options.delimiter == options.quote) {
    ThrowInvalid("COPY delimiter and quote must be different");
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
  if (options.null_str.contains(options.delimiter)) {
    ThrowInvalid(
      "COPY delimiter character must not appear in the NULL specification");
  }
  if (csv && options.quote != '\0' &&
      options.null_str.contains(options.quote)) {
    ThrowInvalid(
      "CSV quote character must not appear in the NULL specification");
  }
  if (options.has_default) {
    if (!from) {
      ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                     "COPY DEFAULT cannot be used with COPY TO");
    }
    if (options.default_str.contains(options.delimiter)) {
      ThrowCopyError(ERRCODE_FEATURE_NOT_SUPPORTED,
                     "COPY delimiter character must not appear in the DEFAULT "
                     "specification");
    }
    if (csv && options.default_str.contains(options.quote)) {
      ThrowCopyError(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "CSV quote character must not appear in the DEFAULT specification");
    }
    if (options.default_str == options.null_str) {
      ThrowCopyError(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "NULL specification and DEFAULT specification cannot be the same");
    }
  }
  CheckPostgresDirection(from, options);
  if (!from && !options.foreign.empty()) {
    ThrowNotRecognized(options.foreign.front());
  }
}

}  // namespace

CopyDialect CopyDialect::ForPostgres(CopyFormat format, bool from) {
  CopyDialect dialect;
  dialect.kind = CopyDialectKind::PG_COPY;
  dialect.format = format;
  dialect.from = from;
  const bool csv = format == CopyFormat::CSV;
  dialect.default_delimiter = csv ? ',' : '\t';
  dialect.default_null = csv ? "" : "\\N";
  dialect.max_delimiter_bytes = 1;
  dialect.empty_disables = csv && !from;
  return dialect;
}

CopyDialect CopyDialect::ForDuckDB(bool from) {
  CopyDialect dialect;
  dialect.kind = CopyDialectKind::DUCKDB_CSV;
  dialect.format = CopyFormat::CSV;
  dialect.from = from;
  dialect.default_delimiter = ',';
  dialect.max_delimiter_bytes = 4;
  dialect.tab_escape = true;
  dialect.empty_disables = true;
  return dialect;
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
  const Value& kv_struct, const std::string& what, bool text) {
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
  std::initializer_list<BlockCodec> block_codecs,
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

static optional_ptr<const Value> SingleCompressionOption(
  const identifier_map_t<std::vector<Value>>& options, const char* key) {
  auto it = options.find(key);
  if (it == options.end()) {
    return nullptr;
  }
  if (it->second.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(absl::AsciiStrToUpper(key), " requires exactly one argument"));
  }
  return it->second.data();
}

CopyCompression ParseCompressionOptions(
  const identifier_map_t<std::vector<Value>>& options,
  std::initializer_list<BlockCodec> block_codecs,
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
                                 std::initializer_list<BlockCodec> block_codecs,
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

CsvOptionValue ParseCopyOption(const CopyDialect& dialect,
                               const Identifier& key,
                               std::span<const Value> values) {
  if (dialect.Postgres()) {
    return ParsePostgresOption(dialect, key, values);
  }
  return ParseDuckDBOption(dialect, key, values);
}

void ApplyCopyOption(CopyFormatOptions& options, const CsvOptionValue& option) {
  switch (option.id) {
    case CopyOptionId::DELIMITER:
      options.delimiter = option.byte;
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

void CheckCopyOptions(const CopyDialect& dialect, const CopyOptionView& view) {
  if (dialect.Postgres()) {
    CheckPostgres(dialect, *view.postgres);
    CheckCopyCompression(view.postgres->compression,
                         view.postgres->compression_level);
  } else {
    CheckDuckDB(view);
    if (view.compression) {
      CheckCopyCompression(*view.compression, view.compression_level);
    }
  }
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
  optional_ptr<FileSystem> codecs) {
  const auto dialect = CopyDialect::ForPostgres(format, from);
  CopyFormatOptions result;
  result.format = format;
  result.delimiter = dialect.default_delimiter;
  result.null_str = dialect.default_null;
  bool escape_set = false;
  const bool alias = HasFileCompressionAlias(format);
  const auto apply = [&](const auto& entry) {
    if (from && IsReadCompressionOption(entry.first, alias)) {
      return;
    }
    ApplyCopyOption(result,
                    ParseCopyOption(dialect, entry.first, entry.second));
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
  if (from && result.foreign.empty()) {
    result.compression = ParseReadCompression(options, alias, *codecs)
                           .value_or(FileCompressionType::AUTO_DETECT);
  }
  if (format == CopyFormat::CSV && !escape_set) {
    result.escape = result.quote;
  }
  return result;
}

void CheckCopyFormatOptions(const CopyFormatOptions& options, bool from) {
  CopyOptionView view;
  view.postgres = &options;
  CheckCopyOptions(CopyDialect::ForPostgres(options.format, from), view);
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
        ERRCODE_FEATURE_NOT_SUPPORTED,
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
