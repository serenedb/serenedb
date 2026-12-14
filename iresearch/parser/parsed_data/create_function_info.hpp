//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_function_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"

#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct FunctionDescription {
	//! Parameter types (if any)
	std::vector<LogicalType> parameter_types;
	//! Parameter names (if any)
	std::vector<std::string> parameter_names;
	//! The description (if any)
	std::string description;
	//! Examples (if any)
	std::vector<std::string> examples;
	//! Categories (if any)
	std::vector<std::string> categories;
};

struct CreateFunctionInfo : public CreateInfo {
	explicit CreateFunctionInfo(CatalogType type, Identifier schema = Identifier::DefaultSchema());

	//! The function name of which this function is an alias
	Identifier alias_of;
	//! Function description
	std::vector<FunctionDescription> descriptions;
	RoleCapability required_capability = RoleCapability::None;

	const Identifier &GetFunctionName() const {
		return qualified_name.Name();
	}
	void SetFunctionName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}

	DUCKDB_API void CopyFunctionProperties(CreateFunctionInfo &other) const;
};

} // namespace duckdb
