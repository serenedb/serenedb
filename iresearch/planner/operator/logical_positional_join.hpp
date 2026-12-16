//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_positional_join.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/operator/logical_unconditional_join.hpp"

namespace duckdb {

//! LogicalPositionalJoin represents a row-wise join between two relations
class LogicalPositionalJoin : public LogicalUnconditionalJoin {
	LogicalPositionalJoin() : LogicalUnconditionalJoin(LogicalOperatorType::LOGICAL_POSITIONAL_JOIN) {};

public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_POSITIONAL_JOIN;

public:
	LogicalPositionalJoin(std::unique_ptr<LogicalOperator> left, std::unique_ptr<LogicalOperator> right);

public:
	static std::unique_ptr<LogicalOperator> Create(std::unique_ptr<LogicalOperator> left, std::unique_ptr<LogicalOperator> right);

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
};
} // namespace duckdb
