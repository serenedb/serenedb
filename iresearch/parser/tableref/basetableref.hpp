//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/tableref/basetableref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/table_description.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/parser/tableref/at_clause.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {
class MacroFunction;

//! Represents a TableReference to a base table in a catalog and schema.
class BaseTableRef : public TableRef {
public:
	static constexpr const TableReferenceType TYPE = TableReferenceType::BASE_TABLE;

public:
	BaseTableRef() : TableRef(TableReferenceType::BASE_TABLE) {
	}
	explicit BaseTableRef(const TableDescription &description)
	    : TableRef(TableReferenceType::BASE_TABLE), qualified_name(description.qualified_name) {
	}

	//! The timestamp/version at which to read this table entry (if any)
	std::unique_ptr<AtClause> at_clause;
	//! The SQL function whose body names the table: a WITH query of the function's caller isn't meant
	optional_ptr<const MacroFunction> function_body;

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
	std::string ToString() const override;
	bool Equals(const TableRef &other_p) const override;
	std::unique_ptr<TableRef> Copy() override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<TableRef> Deserialize(Deserializer &source);

private:
	//! Qualified name of the base table (catalog.schema.table).
	QualifiedName qualified_name;
};

} // namespace duckdb
