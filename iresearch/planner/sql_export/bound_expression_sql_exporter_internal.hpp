////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/planner/bound_expression_sql_exporter.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/sql_export_helpers.hpp"
#include "iresearch/function/function.hpp"

namespace duckdb {

class BoundAggregateExpression;
class BoundCaseExpression;
class BoundColumnRefExpression;
class BoundConjunctionExpression;
class BoundConstantExpression;
class BoundFunctionExpression;
class BoundLambdaExpression;
class BoundOperatorExpression;
class BoundReferenceExpression;
class BoundUnnestExpression;
class BoundWindowExpression;

using BoundExpressionSQLExportResult = LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>;
using BoundAggregateSQLExportResult = LogicalPlanVerificationResult<std::unique_ptr<FunctionExpression>>;

class BoundExpressionSQLExportState {
public:
	static LogicalPlanVerificationIssue
	InternalInvariant(std::optional<LogicalPlanVerificationPath> path, std::string message,
	                  std::optional<LogicalPlanVerificationConstructIdentity> construct = {});

	static LogicalPlanVerificationIssue InternalExpressionInvariant(const LogicalPlanVerificationPath &path,
	                                                                const Expression &expression, std::string message);

	static LogicalPlanVerificationIssue UnsupportedFeature(const LogicalPlanVerificationPath &path, std::string feature,
	                                                       std::string message);

	static LogicalPlanVerificationIssue UnsupportedFunction(const LogicalPlanVerificationPath &path,
	                                                        LogicalPlanVerificationFunctionIdentity identity,
	                                                        std::string message);

	static bool HasNestedCollation(const LogicalType &type);

	static BoundExpressionSQLExportResult PreserveCollation(const LogicalType &type,
	                                                        BoundExpressionSQLExportResult result,
	                                                        const LogicalPlanVerificationPath &path);

	template <class FUNCTION>
	static LogicalPlanVerificationFunctionIdentity DefinitionFunctionIdentity(const FUNCTION &definition,
	                                                                          const std::vector<LogicalType> &arguments,
	                                                                          const LogicalType &return_type) {
		return {
		    .name = definition.GetName().GetIdentifierName(),
		    .arguments = arguments,
		    .return_type = return_type,
		};
	}

	static LogicalType SQLCastType(const LogicalType &type);

	static std::unique_ptr<ParsedExpression> SQLCast(const LogicalType &type, std::unique_ptr<ParsedExpression> child,
	                                            bool try_cast = false);

	column_binding_map_t<std::reference_wrapper<const ParsedExpression>> substitutions;

	explicit BoundExpressionSQLExportState(const BoundExpressionSQLExportContext &context_p);
	BoundExpressionSQLExportResult Export(const Expression &expression, const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportWindow(const BoundWindowExpression &expression,
	                                            const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportUnnest(const BoundUnnestExpression &expression,
	                                            const LogicalPlanVerificationPath &path);
	BoundAggregateSQLExportResult ExportAggregateCall(const BoundAggregateExpression &expression,
	                                                  const LogicalPlanVerificationPath &path);

private:
	struct ChildExpression {
		explicit ChildExpression(optional_ptr<const Expression> expression_p,
		                         std::optional<LogicalType> expected_type_p = {})
		    : expression(expression_p), expected_type(std::move(expected_type_p)) {
		}

		optional_ptr<const Expression> expression;
		std::optional<LogicalType> expected_type;
	};
	BoundExpressionSQLExportResult ExportInternal(const Expression &expression,
	                                              const LogicalPlanVerificationPath &path);
	template <class FUNCTION>
	BoundExpressionSQLExportResult ExportWindowFunction(const BoundWindowExpression &expression,
	                                                    const FUNCTION &function,
	                                                    const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult RestoreResultType(const LogicalType &type, std::unique_ptr<ParsedExpression> result,
	                                                 const LogicalPlanVerificationPath &path);
	static bool RequiresConstantConstructor(const LogicalType &type);
	BoundExpressionSQLExportResult CastToConstructedType(const LogicalType &type, std::unique_ptr<ParsedExpression> child,
	                                                     const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportConstant(const BoundConstantExpression &expression,
	                                              const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportReference(const BoundReferenceExpression &expression,
	                                               const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportLambda(const BoundLambdaExpression &lambda,
	                                            const BoundFunctionExpression &function, idx_t logical_argument_count,
	                                            const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportColumnRef(const BoundColumnRefExpression &expression,
	                                               const LogicalPlanVerificationPath &path);
	LogicalPlanVerificationIssue InvalidBinding(const LogicalPlanVerificationPath &path, const ColumnBinding &binding,
	                                            std::string message);
	BoundExpressionSQLExportResult ExportFunction(const BoundFunctionExpression &expression,
	                                              const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportCast(const BoundFunctionExpression &expression,
	                                          const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportComparison(const BoundFunctionExpression &expression,
	                                                const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportBetween(const BoundFunctionExpression &expression,
	                                             const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportConjunction(const BoundConjunctionExpression &expression,
	                                                 const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportCase(const BoundCaseExpression &expression,
	                                          const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportOperator(const BoundOperatorExpression &expression,
	                                              const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult CompressedMaterializationFailure(const BoundFunctionExpression &expression,
	                                                                const LogicalPlanVerificationPath &path,
	                                                                std::string message);
	std::optional<BoundExpressionSQLExportResult>
	TryExportCompressedMaterialization(const BoundFunctionExpression &expression,
	                                   const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportScalarFunction(const BoundFunctionExpression &expression,
	                                                    const LogicalPlanVerificationPath &path);
	BoundAggregateSQLExportResult BuildAggregateCall(const BoundAggregateExpression &expression,
	                                                 const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportAggregate(const BoundAggregateExpression &expression,
	                                               const LogicalPlanVerificationPath &path);
	BoundExpressionSQLExportResult ExportChild(const Expression &expression, const LogicalPlanVerificationPath &path,
	                                           idx_t child_index);
	void ExportChildren(const std::vector<std::unique_ptr<Expression>> &source, const LogicalPlanVerificationPath &path,
	                    std::vector<std::unique_ptr<ParsedExpression>> &result, std::vector<LogicalPlanVerificationIssue> &issues,
	                    const std::optional<LogicalType> &expected_type = {});
	void ExportChildren(const std::vector<ChildExpression> &source, const LogicalPlanVerificationPath &path,
	                    std::vector<std::unique_ptr<ParsedExpression>> &result, std::vector<LogicalPlanVerificationIssue> &issues);
	const BoundExpressionSQLExportContext &context;
	std::vector<std::vector<std::unique_ptr<ParsedExpression>>> lambda_reference_scopes;
};

} // namespace duckdb
