//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_database_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/types/value.hpp"
#include "server/parser/parsed_data/create_info.hpp"

namespace duckdb {

struct DatabaseSetting {
	idx_t role = 0;
	std::vector<std::string> config;

	void Serialize(Serializer &serializer) const;
	static DatabaseSetting Deserialize(Deserializer &deserializer);
};

struct CreateDatabaseInfo : public CreateInfo {
	CreateDatabaseInfo();

	case_insensitive_map_t<Value> options;
	std::vector<DatabaseSetting> settings;
	int32_t connection_limit = -1;
	bool allow_connections = true;
	Identifier owner;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
