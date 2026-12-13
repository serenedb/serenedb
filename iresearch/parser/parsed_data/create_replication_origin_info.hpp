//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_replication_origin_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

struct CreateReplicationOriginInfo : public CreateInfo {
	CreateReplicationOriginInfo();

	uint64_t remote_lsn = 0;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	unique_ptr<CreateInfo> Copy() const override;
	string ToString() const override;
};

} // namespace duckdb
