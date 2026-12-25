//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/copy_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include <vector>
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/parser/query_node.hpp"

namespace duckdb {

class QueryNode;

struct CopyInfo : public ParseInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::COPY_INFO;

public:
	CopyInfo();

	//! Whether or not this is a copy to file (false) or copy from a file (true)
	bool is_from;
	//! If the format is manually set (i.e., via the format parameter) or was discovered by inspecting the file path
	bool is_format_auto_detected;
	//! List of columns to copy to/from
	std::vector<Identifier> select_list;
	//! The file format of the external file
	std::string format;
	//! Expression to determine the file path (if any)
	std::unique_ptr<ParsedExpression> file_path_expression;
	//! The file path to copy to/from
	std::string file_path;
	//! Set of (key, value) options
	identifier_map_t<std::unique_ptr<ParsedExpression>> parsed_options;
	//! Set of (key, value) options
	identifier_map_t<std::vector<Value>> options;
	//! The SQL statement used instead of a table when copying data out to a file
	std::unique_ptr<QueryNode> select_statement;
	//! Optional WHERE clause for filtering rows during COPY FROM (PG 12+)
	std::unique_ptr<ParsedExpression> where_clause;

public:
	const QualifiedName &GetQualifiedName() const {
		return qualified_name;
	}
	QualifiedName &GetQualifiedNameMutable() {
		return qualified_name;
	}
	void SetQualifiedName(QualifiedName name) {
		qualified_name = std::move(name);
	}
	void SetQualifiedName(Identifier catalog, Identifier schema, Identifier name) {
		qualified_name = QualifiedName(std::move(catalog), std::move(schema), std::move(name));
	}
	const Identifier &Table() const {
		return qualified_name.Name();
	}
	void SetTable(Identifier table) {
		qualified_name = qualified_name.WithName(std::move(table));
	}

public:
	std::string CopyOptionsToString() const;

public:
	std::unique_ptr<CopyInfo> Copy() const;
	bool Equals(const CopyInfo &other) const;
	std::string ToString() const;
	std::string TablePartToString() const;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);

private:
	//! Qualified name of the table to copy to/from (catalog.schema.table)
	QualifiedName qualified_name;
};

} // namespace duckdb
