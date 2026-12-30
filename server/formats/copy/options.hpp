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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>

#include <optional>
#include <span>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/formats/csv/reader/option.hpp"
#include "server/formats/values/codecs.hpp"
#include "server/formats/values/postgres_bool.hpp"

namespace duckdb {

class FileSystem;

enum class CopyFormat : uint8_t {
  TEXT,
  CSV,
  BINARY,
};

constexpr bool HasFileCompressionAlias(CopyFormat format) {
  return format != CopyFormat::BINARY;
}

enum class CopyLogVerbosity : uint8_t {
  DEFAULT,
  VERBOSE,
  SILENT,
};

struct CopyColumns {
  bool all = false;
  std::vector<std::string> names;
};

struct CopyFormatOptions {
  CopyFormat format = CopyFormat::TEXT;
  char delimiter = '\t';
  char quote = '"';
  char escape = '"';
  bool has_default = false;
  std::string null_str = "\\N";
  std::string default_str;
  bool header = false;
  bool header_match = false;
  bool ignore_errors = false;
  CopyLogVerbosity log_verbosity = CopyLogVerbosity::DEFAULT;
  bool freeze = false;
  ValueRendering rendering = ValueRendering::POSTGRES;
  idx_t reject_limit = 0;
  CopyColumns force_quote;
  CopyColumns force_not_null;
  CopyColumns force_null;
  FileCompressionType compression = FileCompressionType::AUTO_DETECT;
  std::optional<int64_t> compression_level;
  std::string encoding = "utf-8";
  std::string new_line = "\n";
  std::string prefix;
  std::string suffix;
  std::string date_format;
  std::string timestamp_format;
  std::vector<std::string> foreign;

  bool IsDefault(std::string_view raw) const {
    return has_default && raw == default_str;
  }
};

enum class CopyDialectKind : uint8_t {
  PG_COPY,
  DUCKDB_CSV,
};

struct CopyDialect {
  CopyDialectKind kind = CopyDialectKind::PG_COPY;
  CopyFormat format = CopyFormat::CSV;
  bool from = true;
  char default_delimiter = ',';
  bool tab_escape = false;
  bool empty_disables = false;
  std::string default_null;
  idx_t max_delimiter_bytes = 1;

  bool Postgres() const { return kind == CopyDialectKind::PG_COPY; }

  static CopyDialect ForPostgres(CopyFormat format, bool from);
  static CopyDialect ForDuckDB(bool from);
};

enum class CopyOptionId : uint8_t {
  IGNORED,
  FOREIGN,
  DELIMITER,
  NULL_STR,
  HEADER,
  DEFAULT_STR,
  IGNORE_ERRORS,
  REJECTS_LIMIT,
  LOG_VERBOSITY,
  FREEZE,
  COMPRESSION,
  COMPRESSION_LEVEL,
  ENCODING,
  RENDERING,
  QUOTE,
  ESCAPE,
  COMMENT,
  FORCE_QUOTE,
  FORCE_NOT_NULL,
  FORCE_NULL,
  NEW_LINE,
  PREFIX,
  SUFFIX,
  DATE_FORMAT,
  TIMESTAMP_FORMAT,
  STRICT_MODE,
  AUTO_DETECT,
  SAMPLE_SIZE,
  SKIP,
  MAX_LINE_SIZE,
  BUFFER_SIZE,
  DECIMAL_SEPARATOR,
  NULL_PADDING,
  PARALLEL,
  ALLOW_QUOTED_NULLS,
  STORE_REJECTS,
  ESCAPE_SEQUENCES,
  REJECTS_TABLE,
  REJECTS_SCAN,
  REJECTS_LINE_SIZE_LIMIT,
  UTF8_VALIDATION,
  THOUSANDS,
};

struct CsvOptionValue {
  CopyOptionId id = CopyOptionId::IGNORED;
  bool flag = false;
  bool match = false;
  char byte = '\0';
  NewLineIdentifier new_line = NewLineIdentifier::SINGLE_N;
  CopyLogVerbosity verbosity = CopyLogVerbosity::DEFAULT;
  ValueRendering rendering = ValueRendering::POSTGRES;
  Utf8Validation utf8 = Utf8Validation::STRICT_UTF8;
  int64_t number = 0;
  std::string text;
  std::vector<std::string> texts;
  CopyColumns columns;
  FileCompressionType compression = FileCompressionType::AUTO_DETECT;
};

CsvOptionValue ParseCopyOption(const CopyDialect& dialect,
                               const Identifier& key,
                               std::span<const Value> values);

void ApplyCopyOption(CopyFormatOptions& options, const CsvOptionValue& option);

struct CopyOptionView {
  std::string_view delimiter;
  char quote = '\0';
  char escape = '\0';
  char comment = '\0';
  bool header = false;
  char thousands = '\0';
  bool escape_sequences = false;
  bool strict_mode = false;
  const std::vector<std::string>* nulls = nullptr;
  std::string_view prefix;
  std::string_view suffix;
  std::string_view decimal_separator;
  const FileCompressionType* compression = nullptr;
  std::optional<int64_t> compression_level;
  const CopyFormatOptions* postgres = nullptr;
};

void CheckCopyOptions(const CopyDialect& dialect, const CopyOptionView& view);

std::string ParseDateFormatOption(LogicalTypeId type, const std::string& text);
bool CopyOptionBool(const Value& value, const Identifier& key);
bool CopyOptionBool(std::span<const Value> values, const Identifier& key);
std::string CopyOptionString(const Value& value, const Identifier& key);
FileCompressionType ParseFileCompressionOption(const Value& value,
                                               const Identifier& key,
                                               FileSystem& codecs);
FileCompressionType ParseFileCompressionOption(const std::vector<Value>& values,
                                               const Identifier& key,
                                               FileSystem& codecs);

inline bool IsReadCompressionOption(const Identifier& key, bool alias) {
  return key == "file_compression" || (alias && key == "compression");
}

template<bool consume = false, typename Options>
std::optional<FileCompressionType> ParseReadCompression(Options& options,
                                                        bool alias,
                                                        FileSystem& codecs) {
  std::optional<FileCompressionType> mode;
  auto parse = [&](const Identifier& key) {
    auto it = options.find(key);
    if (it != options.end()) {
      auto parsed = ParseFileCompressionOption(it->second, key, codecs);
      if (mode && *mode != parsed) {
        throw InvalidInputException(
          "compression and file_compression must specify the same codec");
      }
      mode = std::move(parsed);
      if constexpr (consume) {
        options.erase(it);
      }
    }
  };
  parse("file_compression");
  if (alias) {
    parse("compression");
  }
  return mode;
}

template<typename Options>
std::optional<FileCompressionType> TakeReadCompression(Options& options,
                                                       bool alias,
                                                       FileSystem& codecs) {
  return ParseReadCompression<true>(options, alias, codecs);
}

struct CopyCompression {
  FileCompressionType file = FileCompressionType::AUTO_DETECT;
  std::optional<BlockCodec> block;
  std::optional<int64_t> level;
};

CopyCompression ParseCompressionOptions(
  optional_ptr<const Value> compression, optional_ptr<const Value> level,
  std::initializer_list<BlockCodec> block_codecs = {},
  std::optional<BlockCodec> default_block = std::nullopt,
  std::string_view format = {});
CopyCompression ParseCompressionOptions(
  const identifier_map_t<std::vector<Value>>& options,
  std::initializer_list<BlockCodec> block_codecs = {},
  std::optional<BlockCodec> default_block = std::nullopt,
  std::string_view format = {});
void CheckCopyCompression(const FileCompressionType& compression,
                          std::optional<int64_t> level);
void TakeBlockCompressionOptions(identifier_map_t<std::vector<Value>>& options,
                                 std::initializer_list<BlockCodec> block_codecs,
                                 std::string_view format);
std::vector<std::pair<std::string, std::string>> CopyOptionKeyValues(
  const Value& kv_struct, const std::string& what, bool text);
int64_t CopyOptionInteger(const Value& value, const Identifier& key);

InvalidInputException CopyError(std::string_view sqlstate,
                                std::string_view message,
                                std::string_view context = {},
                                std::string_view detail = {},
                                std::string_view hint = {});

[[noreturn]] void ThrowCopyError(std::string_view sqlstate,
                                 std::string_view message);

[[noreturn]] void ThrowCopyError(std::string_view sqlstate,
                                 std::string_view message,
                                 std::string_view context,
                                 std::string_view detail = {},
                                 std::string_view hint = {});

CopyFormatOptions ParseCopyFormatOptions(
  CopyFormat format, bool from,
  const identifier_map_t<std::vector<Value>>& options,
  optional_ptr<FileSystem> codecs = nullptr);

void CheckCopyFormatOptions(const CopyFormatOptions& options, bool from);

void NormalizeCopyErrorOptions(identifier_map_t<std::vector<Value>>& options);

template<typename Options>
auto CopyOptionsByName(Options& options) {
  std::vector<decltype(&*options.begin())> sorted;
  sorted.reserve(options.size());
  for (auto& option : options) {
    sorted.push_back(&option);
  }
  absl::c_sort(sorted, [](const auto* lhs, const auto* rhs) {
    return lhs->first < rhs->first;
  });
  return sorted;
}

bool IsCopyFormatOption(const Identifier& key);

CopyLogVerbosity ParseCopyLogVerbosity(std::span<const Value> values);

std::vector<bool> CopyColumnMask(const CopyColumns& columns,
                                 std::span<const Identifier> names,
                                 const Identifier& option,
                                 CopyDialectKind dialect,
                                 bool require_all = true);

std::string CopyEncodingName(const std::string& name, bool postgres);

std::string CopyEncodingTitle(const std::string& name);

class ClientContext;
class Expression;

//! strftime of [expr] under the date format for a DATE or the timestamp format
//! for a timestamp of any kind, an empty format meaning none; nullptr leaves
//! [expr] as it is
std::unique_ptr<Expression> BindCopyTimeFormat(
  ClientContext& context, std::unique_ptr<Expression>& expr,
  std::string_view date_format, std::string_view timestamp_format);

}  // namespace duckdb
