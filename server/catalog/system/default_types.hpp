//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/default/default_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/system/default_generator.hpp"

namespace duckdb {
class SchemaCatalogEntry;
class TypeConstructorSet;

using constructor_registration_t = void (*)(TypeConstructorSet &set);

struct DefaultType {
	const char *name;
	LogicalType type;
	//! Registers the constructors accepting this type's modifiers, or null if it takes no modifiers
	constructor_registration_t register_constructors;
};

class DefaultTypeGenerator : public DefaultGenerator {
public:
	DefaultTypeGenerator(Catalog &catalog, SchemaCatalogEntry &schema);

	SchemaCatalogEntry &schema;

public:
	DUCKDB_API static LogicalType PostgresNumericType();
	DUCKDB_API static LogicalType GetDefaultType(const Identifier &name);
	static LogicalTypeId GetDefaultTypeId(const Identifier &name);
	DUCKDB_API static LogicalType TryDefaultBind(const std::string &name, const std::vector<std::pair<std::string, Value>> &params,
	                                             optional_ptr<ClientContext> context = nullptr);

	std::unique_ptr<CatalogEntry> CreateDefaultEntry(ClientContext &context, const Identifier &entry_name) override;
	std::vector<Identifier> GetDefaultEntries() override;
};

} // namespace duckdb
