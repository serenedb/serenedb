//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_foreign_server_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/parser/parsed_data/create_info.hpp"

namespace duckdb {

struct CreateForeignServerInfo : public CreateInfo {
	CreateForeignServerInfo();

	std::string server_type;
	std::string version;
	std::string fdw_name;
	case_insensitive_map_t<std::string> options;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
