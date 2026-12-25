//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_attach.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"

namespace duckdb {

//! LogicalAttach represents an ATTACH statement
class LogicalAttach : public LogicalOperator {
public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_ATTACH;

public:
	explicit LogicalAttach(std::unique_ptr<AttachInfo> info);
	~LogicalAttach() override;

	std::unique_ptr<AttachInfo> info;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	idx_t EstimateCardinality(ClientContext &context) override;

protected:
	void ResolveTypes() override;

private:
	explicit LogicalAttach(std::unique_ptr<ParseInfo> info);
};

} // namespace duckdb
