//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar_macro_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
//! The SelectStatement of the view
#include "iresearch/function/macro_function.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/function/function.hpp"

namespace duckdb {

class ScalarMacroFunction : public MacroFunction {
public:
	static constexpr const MacroType TYPE = MacroType::SCALAR_MACRO;

public:
	explicit ScalarMacroFunction(std::unique_ptr<ParsedExpression> expression);
	ScalarMacroFunction(void);

	//! The macro expression
	std::unique_ptr<ParsedExpression> expression;
	bool query_body = false;

public:
	std::unique_ptr<MacroFunction> Copy() const override;

	std::string ToSQL() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<MacroFunction> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
