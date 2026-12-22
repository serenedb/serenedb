//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_schemas.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"

namespace duckdb {

class DefaultSchemaGenerator {
public:
	static bool IsDefaultSchema(const Identifier &input_schema);
};

} // namespace duckdb
