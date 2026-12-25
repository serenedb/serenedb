//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"

namespace duckdb {

//! LogicalTransaction represents a transaction statement
class LogicalTransaction : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_TRANSACTION;

public:
	explicit LogicalTransaction(std::unique_ptr<TransactionInfo> info);
	~LogicalTransaction() override;

	std::unique_ptr<TransactionInfo> info;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	idx_t EstimateCardinality(ClientContext &context) override;

protected:
	void ResolveTypes() override;

private:
	explicit LogicalTransaction(std::unique_ptr<ParseInfo> info);
};

} // namespace duckdb
