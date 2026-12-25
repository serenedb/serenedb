//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_explain.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/output_type.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

class LogicalExplain : public LogicalOperator {
	explicit LogicalExplain(ExplainType explain_type)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_EXPLAIN), explain_type(explain_type) {};

public:
	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_EXPLAIN;

public:
	LogicalExplain(std::unique_ptr<LogicalOperator> plan, ExplainType explain_type, const ProfilerPrintFormat &format,
	               ExplainFormatShape output_shape);

	ExplainType explain_type;
	ProfilerPrintFormat format;
	ExplainFormatShape output_shape = ExplainFormatShape::CLI;
	std::string physical_plan;
	std::string logical_plan_unopt;
	std::string logical_plan_opt;
	std::vector<Identifier> sql_output_names;
	bool allow_unsupported_sql = false;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	std::unique_ptr<LogicalOperator> CreateSQLResult(ClientContext &context, TableIndex table_index);

	idx_t EstimateCardinality(ClientContext &context) override;
	bool SupportSerialization() const override;

protected:
	void ResolveTypes() override;
	std::vector<ColumnBinding> GetColumnBindings() override;
};
} // namespace duckdb
