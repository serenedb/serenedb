//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_property_graph_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"

#include <absl/functional/function_ref.h>

namespace duckdb {

enum class PropertyGraphElementKind : uint8_t {
	VERTEX = 1,
	EDGE = 2,
};

struct PropertyGraphProperty {
	Identifier name;
	unique_ptr<ParsedExpression> expression;
	LogicalType type;
	idx_t oid = 0;

	PropertyGraphProperty Copy() const;
	void Serialize(Serializer &serializer) const;
	static PropertyGraphProperty Deserialize(Deserializer &deserializer);
};

struct PropertyGraphLabel {
	Identifier name;
	bool all_columns = true;
	vector<PropertyGraphProperty> properties;
	idx_t oid = 0;

	PropertyGraphLabel Copy() const;
	void Serialize(Serializer &serializer) const;
	static PropertyGraphLabel Deserialize(Deserializer &deserializer);
};

struct PropertyGraphEndpoint {
	Identifier vertex;
	vector<Identifier> key;
	vector<Identifier> references;

	void Serialize(Serializer &serializer) const;
	static PropertyGraphEndpoint Deserialize(Deserializer &deserializer);
};

struct PropertyGraphElement {
	PropertyGraphElementKind kind = PropertyGraphElementKind::VERTEX;
	QualifiedName table;
	Identifier alias;
	vector<Identifier> key;
	PropertyGraphEndpoint source;
	PropertyGraphEndpoint destination;
	vector<PropertyGraphLabel> labels;
	idx_t oid = 0;

	PropertyGraphElement Copy() const;
	void Serialize(Serializer &serializer) const;
	static PropertyGraphElement Deserialize(Deserializer &deserializer);
};

struct PropertyGraphName {
	Identifier name;
	idx_t oid = 0;

	void Serialize(Serializer &serializer) const;
	static PropertyGraphName Deserialize(Deserializer &deserializer);
};

string PropertyGraphIdentifier(const Identifier &name);
string PropertyGraphIdentifierList(const vector<Identifier> &names);
void AppendPropertyGraphElement(string &result, const PropertyGraphElement &element);
void AppendPropertyGraphElements(string &result, const vector<PropertyGraphElement> &elements,
                                 absl::FunctionRef<string(const PropertyGraphElement &)> table_name);
void AppendPropertyGraphProperties(string &result, const PropertyGraphLabel &label);

struct CreatePropertyGraphInfo : public CreateInfo {
	CreatePropertyGraphInfo();

	vector<PropertyGraphElement> elements;
	vector<PropertyGraphName> labels;
	vector<PropertyGraphName> properties;

	unique_ptr<CreateInfo> Copy() const override;
	unique_ptr<AlterInfo> GetAlterInfo() const override;
	string ToString() const override;

	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
