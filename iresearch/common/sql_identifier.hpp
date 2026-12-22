//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/sql_identifier.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>

#include <string_view>

namespace duckdb {

class Identifier;

class SQLIdentifier {
public:
	static inline constinit bool (*is_keyword)(std::string_view text) = nullptr;

	//! Emits an optionally quoted identifier including required escapes (i.e. ident -> ident, table -> "table")
	static std::string ToString(std::string_view identifier, bool allow_caps = true);
	static std::string ToString(const Identifier &identifier);

	//! Returns true if the given string needs to be quoted when written as an identifier
	static bool RequiresQuotes(std::string_view text, bool allow_caps = true);
};

class SQLQuotedIdentifier {
public:
	static std::string ToString(std::string_view identifier);
	static std::string ToString(const Identifier &identifier);
	static void Append(std::string &out, std::string_view identifier);
};

class SQLString {
public:
	//! Emits a quoted string literal including required escapes (i.e. ident -> 'ident')
	static std::string ToString(std::string_view literal);
};

struct SQLIdentifierFormatter {
	void operator()(std::string *out, std::string_view identifier) const;
	void operator()(std::string *out, const Identifier &identifier) const;
};

struct SQLStringFormatter {
	void operator()(std::string *out, std::string_view literal) const;
	void operator()(std::string *out, const Identifier &literal) const;
};

} // namespace duckdb
