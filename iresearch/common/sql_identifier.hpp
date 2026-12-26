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
#include <vector>

#include "iresearch/common/identifier.hpp"

namespace duckdb {

class SQLIdentifier {
public:
	//! Emits an optionally quoted identifier including required escapes (i.e. ident -> ident, table -> "table")
	static std::string ToString(std::string_view identifier);
};

class SQLLabel {
public:
	static std::string ToString(std::string_view label);
};

class SQLQuotedIdentifier {
public:
	static std::string ToString(std::string_view identifier);
};

class SQLString {
public:
	//! Emits a quoted string literal including required escapes (i.e. ident -> 'ident')
	static std::string ToString(std::string_view literal);
};

struct SQLIdentifierFormatter {
	void operator()(std::string *out, std::string_view identifier) const;
};

std::string IdentifierPathToSQL(const std::vector<Identifier> &path);

struct SQLStringFormatter {
	void operator()(std::string *out, std::string_view literal) const;
};

} // namespace duckdb
