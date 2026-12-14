//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/show_select_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/parser/query_node.hpp"

namespace duckdb {

struct ShowSelectInfo : public ParseInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::SHOW_SELECT_INFO;

public:
	ShowSelectInfo() : ParseInfo(TYPE) {
	}

	//! Types of projected columns
	std::vector<LogicalType> types;
	//! The QueryNode of select query
	std::unique_ptr<QueryNode> query;
	//! Aliases of projected columns
	std::vector<std::string> aliases;
	//! Whether or not we are requesting a summary or a describe
	bool is_summary;

	std::unique_ptr<ShowSelectInfo> Copy() {
		auto result = std::make_unique<ShowSelectInfo>();
		result->types = types;
		result->query = query->Copy();
		result->aliases = aliases;
		result->is_summary = is_summary;
		return result;
	}
};

} // namespace duckdb
