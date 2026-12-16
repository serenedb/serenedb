//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_extension_operator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/binder.hpp"

namespace duckdb {

class ColumnBindingResolver;

struct LogicalExtensionOperator : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR;

public:
	LogicalExtensionOperator() : LogicalOperator(LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR) {
	}
	explicit LogicalExtensionOperator(std::vector<std::unique_ptr<Expression>> expressions)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR, std::move(expressions)) {
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	virtual PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) = 0;

	//! Return a non-empty stable identity to opt into standard traversal and exact output binding/type verification
	virtual optional_ptr<const std::string> GetTypeBindingVerificationIdentifier() const noexcept {
		return nullptr;
	}

	virtual void ResolveColumnBindings(ColumnBindingResolver &res, std::vector<ColumnBinding> &bindings);
	virtual std::string GetExtensionName() const;
};
} // namespace duckdb
