//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/copy_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/identifier.hpp"
#include <optional>
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/postgres_bool.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_option.hpp"
#include "iresearch/formats/block_codecs.hpp"
#include "iresearch/formats/utf8_validation.hpp"
#include "iresearch/formats/value_codecs.hpp"

#include <absl/strings/match.h>

namespace duckdb {

class FileSystem;

enum class CopyFormat : uint8_t { TEXT, CSV, BINARY };

enum class CopyLogVerbosity : uint8_t { DEFAULT, VERBOSE, SILENT };

struct CopyColumns {
	bool all = false;
	std::vector<std::string> names;
};

struct CopyFormatOptions {
	CopyFormat format = CopyFormat::TEXT;
	char delimiter = '\t';
	char quote = '"';
	char escape = '"';
	std::string null_str = "\\N";
	bool has_default = false;
	std::string default_str;
	bool header = false;
	bool header_match = false;
	bool ignore_errors = false;
	idx_t reject_limit = 0;
	CopyLogVerbosity log_verbosity = CopyLogVerbosity::DEFAULT;
	bool freeze = false;
	CopyColumns force_quote;
	CopyColumns force_not_null;
	CopyColumns force_null;
	FileCompressionType compression = FileCompressionType::AUTO_DETECT;
	std::optional<int64_t> compression_level;
	std::string encoding = "utf-8";
	ValueRendering rendering = ValueRendering::POSTGRES;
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

enum class CopyDialectKind : uint8_t { PG_COPY, DUCKDB_CSV };

struct CopyDialect {
	CopyDialectKind kind = CopyDialectKind::PG_COPY;
	CopyFormat format = CopyFormat::CSV;
	bool from = true;
	char default_delimiter = ',';
	std::string default_null;
	idx_t max_delimiter_bytes = 1;
	bool tab_escape = false;
	bool empty_disables = false;

	bool Postgres() const {
		return kind == CopyDialectKind::PG_COPY;
	}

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
	int64_t number = 0;
	char byte = '\0';
	std::string text;
	std::vector<std::string> texts;
	CopyColumns columns;
	NewLineIdentifier new_line = NewLineIdentifier::SINGLE_N;
	CopyLogVerbosity verbosity = CopyLogVerbosity::DEFAULT;
	ValueRendering rendering = ValueRendering::POSTGRES;
	FileCompressionType compression = FileCompressionType::AUTO_DETECT;
	Utf8Validation utf8 = Utf8Validation::STRICT_UTF8;
};

CsvOptionValue ParseCopyOption(const CopyDialect &dialect, const Identifier &key, const std::vector<Value> &values);

void ApplyCopyOption(CopyFormatOptions &options, const CsvOptionValue &option);

struct CopyOptionView {
	std::string_view delimiter;
	char quote = '\0';
	char escape = '\0';
	char comment = '\0';
	const std::vector<std::string> *nulls = nullptr;
	bool header = false;
	std::string_view prefix;
	std::string_view suffix;
	char thousands = '\0';
	std::string_view decimal_separator;
	bool escape_sequences = false;
	bool strict_mode = false;
	const FileCompressionType *compression = nullptr;
	std::optional<int64_t> compression_level;
	const CopyFormatOptions *postgres = nullptr;
};

void CheckCopyOptions(const CopyDialect &dialect, const CopyOptionView &view);

std::string ParseDateFormatOption(LogicalTypeId type, const std::string &text);
bool CopyOptionBool(const Value &value, const Identifier &key);
bool CopyOptionBool(const std::vector<Value> &values, const Identifier &key);
std::string CopyOptionString(const Value &value, const Identifier &key);
DUCKDB_API FileCompressionType ParseFileCompressionOption(const Value &value, const Identifier &key = "file_compression",
                                                         optional_ptr<FileSystem> codecs = nullptr);
DUCKDB_API FileCompressionType ParseFileCompressionOption(const std::vector<Value> &values, const Identifier &key,
                                                         optional_ptr<FileSystem> codecs = nullptr);

inline bool IsReadCompressionOption(const Identifier &key, bool alias) {
	return key == "file_compression" || (alias && key == "compression");
}

template <bool consume = false, typename Options>
std::optional<FileCompressionType> ParseReadCompression(Options &options, bool alias,
                                                        optional_ptr<FileSystem> codecs = nullptr) {
	std::optional<FileCompressionType> mode;
	auto parse = [&](const Identifier &key) {
		auto it = options.find(key);
		if (it != options.end()) {
			auto parsed = ParseFileCompressionOption(it->second, key, codecs);
			if (mode && *mode != parsed) {
				throw InvalidInputException("compression and file_compression must specify the same codec");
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

template <typename Options>
std::optional<FileCompressionType> TakeReadCompression(Options &options, bool alias, optional_ptr<FileSystem> codecs = nullptr) {
	return ParseReadCompression<true>(options, alias, codecs);
}

struct CopyCompression {
	FileCompressionType file = FileCompressionType::AUTO_DETECT;
	std::optional<BlockCodec> block;
	std::optional<int64_t> level;
};

CopyCompression ParseCompressionOptions(optional_ptr<const Value> compression, optional_ptr<const Value> level,
                                        std::initializer_list<BlockCodec> block_codecs = {},
                                        std::optional<BlockCodec> default_block = std::nullopt, std::string_view format = {});
CopyCompression ParseCompressionOptions(const identifier_map_t<std::vector<Value>> &options,
                                        std::initializer_list<BlockCodec> block_codecs = {},
                                        std::optional<BlockCodec> default_block = std::nullopt, std::string_view format = {});
void CheckCopyCompression(const FileCompressionType &compression, std::optional<int64_t> level);
void TakeBlockCompressionOptions(identifier_map_t<std::vector<Value>> &options,
                                 std::initializer_list<BlockCodec> block_codecs, std::string_view format);
std::vector<std::pair<std::string, std::string>> CopyOptionKeyValues(const Value &kv_struct, const std::string &what, bool text);
int64_t CopyOptionInteger(const Value &value, const Identifier &key);

InvalidInputException CopyError(std::string_view sqlstate, std::string_view message, std::string_view context = {},
                                std::string_view detail = {}, std::string_view hint = {});

[[noreturn]] void ThrowCopyError(std::string_view sqlstate, std::string_view message);

[[noreturn]] void ThrowCopyError(std::string_view sqlstate, std::string_view message, std::string_view context,
                                 std::string_view detail = {}, std::string_view hint = {});

CopyFormatOptions ParseCopyFormatOptions(CopyFormat format, bool from, const identifier_map_t<std::vector<Value>> &options);

void CheckCopyFormatOptions(const CopyFormatOptions &options, bool from);

void NormalizeCopyErrorOptions(identifier_map_t<std::vector<Value>> &options);

bool IsCopyFormatOption(const Identifier &key);

CopyLogVerbosity ParseCopyLogVerbosity(const std::vector<Value> &values);

//! The column an option names among [columns], whose names [name_of] gives: the one spelled exactly so, else the
//! first equal to it ignoring case
template <class COLUMNS, class NAME_OF>
optional_idx FindCopyColumn(const COLUMNS &columns, const std::string &name, NAME_OF &&name_of) {
	for (idx_t i = 0; i < columns.size(); i++) {
		if (name_of(columns[i]) == name) {
			return i;
		}
	}
	for (idx_t i = 0; i < columns.size(); i++) {
		if (absl::EqualsIgnoreCase(name_of(columns[i]), name)) {
			return i;
		}
	}
	return optional_idx();
}

inline optional_idx FindCopyColumn(const std::vector<Identifier> &names, const std::string &name) {
	return FindCopyColumn(names, name,
	                      [](const Identifier &column) -> const std::string & { return column.GetIdentifierName(); });
}

std::vector<bool> CopyColumnMask(const CopyColumns &columns, const std::vector<Identifier> &names, const Identifier &option,
                            CopyDialectKind dialect, bool require_all = true);

std::string CopyEncodingName(const std::string &name, bool postgres);

std::string CopyEncodingTitle(const std::string &name);

class ClientContext;
class Expression;

bool IsCopyTimestampType(LogicalTypeId id);

//! strftime of [expr] under the date format for a DATE or the timestamp format for a timestamp of any kind, an empty
//! format meaning none; nullptr leaves [expr] as it is
std::unique_ptr<Expression> BindCopyTimeFormat(ClientContext &context, std::unique_ptr<Expression> &expr,
                                          std::string_view date_format, std::string_view timestamp_format);

} // namespace duckdb
