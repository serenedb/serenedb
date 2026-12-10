#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/string.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;
class CastFunctionSet;
struct DBConfig;

class TypeManager {
public:
	explicit TypeManager(DBConfig &config);

	~TypeManager();

	//! Get the CastFunctionSet from the TypeManager
	CastFunctionSet &GetCastFunctions();
	const CastFunctionSet &GetCastFunctions() const;

	//! Try to parse and bind a logical type from a string. Throws an exception if the type could not be parsed.
	LogicalType ParseLogicalType(const string &type_str, ClientContext &context) const;

	//! Get the TypeManager from the DatabaseInstance
	static TypeManager &Get(DatabaseInstance &db);
	static TypeManager &Get(ClientContext &context);

private:
	//! The set of cast functions
	unique_ptr<CastFunctionSet> cast_functions;
};

} // namespace duckdb
