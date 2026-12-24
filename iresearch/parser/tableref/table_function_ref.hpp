//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/tableref/table_function_ref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/reference.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/common/enums/ordinality_request_type.hpp"

namespace duckdb {
struct TableFunctionInfo;

//! Represents a Table producing function
class TableFunctionRef : public TableRef {
public:
	static constexpr const TableReferenceType TYPE = TableReferenceType::TABLE_FUNCTION;

public:
	DUCKDB_API TableFunctionRef();

	SeenRelation seen;

	std::unique_ptr<ParsedExpression> function;

	//! Process-local input for this invocation, retained when copying the reference
	std::shared_ptr<TableFunctionInfo> bind_info;

	// if the function takes a subquery as argument its in here
	std::unique_ptr<SelectStatement> subquery;

	//! Whether or not WITH ORDINALITY has been invoked
	OrdinalityType with_ordinality = OrdinalityType::WITHOUT_ORDINALITY;

public:
	std::string ToString() const override;

	bool Equals(const TableRef &other_p) const override;

	std::unique_ptr<TableRef> Copy() override;

	//! Deserializes a blob back into a BaseTableRef
	const std::unique_ptr<ParsedExpression> &SerializableFunction() const;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<TableRef> Deserialize(Deserializer &source);
};
} // namespace duckdb
