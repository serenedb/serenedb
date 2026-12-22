//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/tableref/subqueryref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/parser/statement/select.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {
//! Represents a subquery
class SubqueryRef : public TableRef {
public:
	static constexpr const TableReferenceType TYPE = TableReferenceType::SUBQUERY;

private:
	SubqueryRef();

public:
	DUCKDB_API explicit SubqueryRef(std::unique_ptr<SelectStatement> subquery, Identifier alias = Identifier());

	//! The subquery
	std::unique_ptr<SelectStatement> subquery;

public:
	std::string ToString() const override;
	bool Equals(const TableRef &other_p) const override;

	std::unique_ptr<TableRef> Copy() override;

	//! Deserializes a blob back into a SubqueryRef
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<TableRef> Deserialize(Deserializer &source);
};
} // namespace duckdb
