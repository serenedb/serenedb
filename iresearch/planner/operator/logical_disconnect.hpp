//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_disconnect.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/parser/parsed_data/disconnect_info.hpp"

namespace duckdb {

//! LogicalDisconnect represents a DISCONNECT statement
class LogicalDisconnect : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_DISCONNECT;

public:
	explicit LogicalDisconnect(std::unique_ptr<DisconnectInfo> info);
	~LogicalDisconnect() override;

	std::unique_ptr<DisconnectInfo> info;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	idx_t EstimateCardinality(ClientContext &context) override;

protected:
	void ResolveTypes() override;

private:
	explicit LogicalDisconnect(std::unique_ptr<ParseInfo> info);
};

} // namespace duckdb
