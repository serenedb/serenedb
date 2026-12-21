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
	std::unique_ptr<ParsedExpression> expression;
	LogicalType type;
	idx_t oid = 0;

	PropertyGraphProperty Copy() const;
	void Serialize(Serializer &serializer) const;
	static PropertyGraphProperty Deserialize(Deserializer &deserializer);
};

struct PropertyGraphLabel {
	Identifier name;
	bool all_columns = true;
	std::vector<PropertyGraphProperty> properties;
	idx_t oid = 0;

	PropertyGraphLabel Copy() const;
	void Serialize(Serializer &serializer) const;
	static PropertyGraphLabel Deserialize(Deserializer &deserializer);
};

struct PropertyGraphEndpoint {
	Identifier vertex;
	std::vector<Identifier> key;
	std::vector<Identifier> references;
	bool same_types = false;

	void Serialize(Serializer &serializer) const;
	static PropertyGraphEndpoint Deserialize(Deserializer &deserializer);
};

struct PropertyGraphElement {
	PropertyGraphElementKind kind = PropertyGraphElementKind::VERTEX;
	QualifiedName table;
	Identifier alias;
	std::vector<Identifier> key;
	PropertyGraphEndpoint source;
	PropertyGraphEndpoint destination;
	std::vector<PropertyGraphLabel> labels;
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

std::string PropertyGraphIdentifier(const Identifier &name);
std::string PropertyGraphIdentifierList(const std::vector<Identifier> &names);
void AppendPropertyGraphElement(std::string &result, const PropertyGraphElement &element);
void AppendPropertyGraphElements(std::string &result, const std::vector<PropertyGraphElement> &elements,
                                 absl::FunctionRef<std::string(const PropertyGraphElement &)> table_name);
void AppendPropertyGraphProperties(std::string &result, const PropertyGraphLabel &label);

struct CreatePropertyGraphInfo : public CreateInfo {
	CreatePropertyGraphInfo();

	std::vector<PropertyGraphElement> elements;
	std::vector<PropertyGraphName> labels;
	std::vector<PropertyGraphName> properties;

	std::unique_ptr<CreateInfo> Copy() const override;
	std::unique_ptr<AlterInfo> GetAlterInfo() const override;
	std::string ToString() const override;
	void StripCatalogQualification() override;

	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
