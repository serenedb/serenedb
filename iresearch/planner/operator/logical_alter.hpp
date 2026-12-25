//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_alter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"

namespace duckdb {

//! LogicalAlter represents an ALTER statement
class LogicalAlter : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_ALTER;

public:
	explicit LogicalAlter(std::unique_ptr<AlterInfo> info);
	~LogicalAlter() override;

	std::unique_ptr<AlterInfo> info;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	idx_t EstimateCardinality(ClientContext &context) override;

protected:
	void ResolveTypes() override;

private:
	explicit LogicalAlter(std::unique_ptr<ParseInfo> info);
};

} // namespace duckdb
