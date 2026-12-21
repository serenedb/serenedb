//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_external_resource.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types/value.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/parser/statement/external_resource_statement.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! Bound payload of a CREATE / REGISTER / DESTROY EXTERNAL RESOURCE statement.
struct BoundExternalResource {
	ExternalResourceOperation operation;
	//! Resource type (provider). Set for CREATE and REGISTER.
	std::string type;
	//! Local name: the `AS <name>` alias (CREATE/REGISTER) or the target (DESTROY).
	std::string name;
	//! Bound create params. Set for CREATE.
	irs::containers::NodeHashMap<std::string, Value> params;
	//! Bound handle value. Set for REGISTER.
	Value handle;

	void Serialize(Serializer &serializer) const;
	static BoundExternalResource Deserialize(Deserializer &deserializer);
};

//! LogicalExternalResource represents CREATE / REGISTER / DESTROY EXTERNAL RESOURCE.
class LogicalExternalResource : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_EXTERNAL_RESOURCE;

public:
	explicit LogicalExternalResource(BoundExternalResource data);

	BoundExternalResource data;

public:
	idx_t EstimateCardinality(ClientContext &context) override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

protected:
	void ResolveTypes() override;
};

} // namespace duckdb
