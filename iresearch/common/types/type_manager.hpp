#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/string.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;
class CastFunctionSet;

class TypeManager {
public:
	TypeManager();

	~TypeManager();

	//! Get the CastFunctionSet from the TypeManager
	CastFunctionSet &GetCastFunctions();
	const CastFunctionSet &GetCastFunctions() const;

	//! Try to parse and bind a logical type from a string. Throws an exception if the type could not be parsed.
	static LogicalType ParseLogicalType(std::string_view type_str, ClientContext &context);

	static TypeManager &Get(ClientContext &context);

private:
	//! The set of cast functions
	std::unique_ptr<CastFunctionSet> cast_functions;
};

} // namespace duckdb
