//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_type_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/parsed_data/domain_info.hpp"
#include "iresearch/parser/statement/select_statement.hpp"

#include "iresearch/common/identifier.hpp"
#include "iresearch/function/type_constructor.hpp"

namespace duckdb {

struct CreateTypeInfo : public CreateInfo {
	CreateTypeInfo();
	CreateTypeInfo(std::string name_p, LogicalType type_p, bind_logical_type_function_t bind_function_p = nullptr);
	CreateTypeInfo(std::string name_p, LogicalType type_p, TypeConstructorSet constructors_p);

	//! Name of the Type
	const Identifier &GetTypeName() const {
		return qualified_name.Name();
	}
	void SetTypeName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}
	//! Logical Type
	LogicalType type;
	//! Used by create enum from query
	std::unique_ptr<SQLStatement> query;
	//! The constructors used to bind type modifiers to the type
	TypeConstructorSet constructors;
	std::unique_ptr<DomainInfo> domain_info;
	std::string collation;

public:
	std::unique_ptr<CreateInfo> Copy() const override;

	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::string ToString() const override;
};

} // namespace duckdb
