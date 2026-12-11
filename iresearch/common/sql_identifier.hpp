//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/sql_identifier.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/string.hpp"

#include <string_view>

namespace duckdb {

class Identifier;

class SQLIdentifier {
public:
	//! Emits an optionally quoted identifier including required escapes (i.e. ident -> ident, table -> "table")
	static string ToString(std::string_view identifier);
	static string ToString(const Identifier &identifier);
};

class SQLQuotedIdentifier {
public:
	//! Emits an optionally quoted identifier including required escapes (i.e. ident -> ident, table -> "table")
	static string ToString(std::string_view identifier);
	static string ToString(const Identifier &identifier);
};

class SQLString {
public:
	//! Emits a quoted string literal including required escapes (i.e. ident -> 'ident')
	static string ToString(std::string_view literal);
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
