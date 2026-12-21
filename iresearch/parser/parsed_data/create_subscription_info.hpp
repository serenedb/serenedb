//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_subscription_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

struct SubscriptionRelation {
	std::string schema;
	std::string table;
	uint8_t state = 'i';
	uint64_t lsn = 0;
	//! Names this relation's initial synchronization in the subscription's shared state
	idx_t sync_id = 0;

	bool operator==(const SubscriptionRelation &other) const {
		return schema == other.schema && table == other.table && state == other.state && lsn == other.lsn &&
		       sync_id == other.sync_id;
	}

	void Serialize(Serializer &serializer) const;
	static SubscriptionRelation Deserialize(Deserializer &deserializer);
};

struct CreateSubscriptionInfo : public CreateInfo {
	CreateSubscriptionInfo();

	std::string conninfo;
	std::vector<std::string> publications;
	std::string slot_name;
	bool enabled = true;
	bool binary = false;
	bool copy_data = true;
	bool create_slot = true;
	bool disable_on_error = false;
	bool password_required = true;
	bool run_as_owner = false;
	bool failover = false;
	std::string origin = "any";
	std::string synchronous_commit = "off";
	std::string streaming = "off";
	std::vector<SubscriptionRelation> relations;
	uint64_t remote_lsn = 0;
	uint64_t skip_lsn = 0;
	case_insensitive_map_t<Value> options;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
