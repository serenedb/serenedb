//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table_macro_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/macro_function.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/function/function.hpp"

namespace duckdb {

class TableMacroFunction : public MacroFunction {
public:
	static constexpr const MacroType TYPE = MacroType::TABLE_MACRO;

public:
	explicit TableMacroFunction(std::unique_ptr<QueryNode> query_node);
	TableMacroFunction(void);

	//! The main query node
	std::unique_ptr<QueryNode> query_node;

public:
	std::unique_ptr<MacroFunction> Copy() const override;

	std::string ToSQL() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<MacroFunction> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
