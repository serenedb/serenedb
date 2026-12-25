#pragma once

#include <string>
#include <string_view>

#include "iresearch/common/types/value.hpp"

#include "iresearch/database_connector/query/query_writer_exception.hpp"

namespace dbconnector {
namespace query {

enum class QuoteEscapeStyle { BACKSLASH, DOUBLE_QUOTE };

// The remote SQL dialect a pushdown targets. Selects the dialect-specific bits
// that are not expressible through the quote/escape/blob knobs alone: string
// constant escaping, VARCHAR collation, and struct/tuple field access.
enum class Dialect { Postgres, ClickHouse };

class QueryWriter {
public:
	struct Config {
		char quote = '"';
		QuoteEscapeStyle escape_style = QuoteEscapeStyle::DOUBLE_QUOTE;
		std::string blob_literal_prefix;
		std::string blob_literal_suffix;
		Dialect dialect = Dialect::Postgres;
	};

	static Config CreateConfig(char quote, QuoteEscapeStyle escape_style, std::string_view blob_literal_prefix = {},
	                           std::string_view blob_literal_suffix = {}, Dialect dialect = Dialect::Postgres);
	static void AppendQuotedAndEscaped(std::string &out, const QueryWriter::Config &config, std::string_view text);
	static std::string WriteQuotedAndEscaped(const QueryWriter::Config &config, std::string_view text);
	static std::string WriteConstant(const QueryWriter::Config &config, const duckdb::Value &val);

private:
	static std::string EncodeBlob(const QueryWriter::Config &config, std::string_view val);
};

std::string_view TrimStatement(std::string_view sql);

} // namespace query
} // namespace dbconnector
