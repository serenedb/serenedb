//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/expression_binder.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/exception.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/lambdaref_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/parser/tokens.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/common/enums/collation_type.hpp"

#include <optional>

namespace duckdb {

class Binder;
class ClientContext;
class ColumnQualifier;
class QueryNode;
class SelectNode;

class ScalarFunctionCatalogEntry;
class AggregateFunctionCatalogEntry;
class WindowFunctionCatalogEntry;
class ScalarMacroCatalogEntry;
class MacroFunction;
class ScalarMacroFunction;
class CatalogEntry;
class SimpleFunction;
class HavingBinder;
class ColumnAliasBinder;

struct DummyBinding;
struct SelectBindState;
struct BoundMacroArgument;
struct MacroCall;
struct MacroArgumentScan;
struct MacroBodyUse;
struct MacroFunctionLookup;

struct BoundColumnReferenceInfo {
	Identifier name;
	QueryLocation query_location;
};

//! The outcome of resolving a name against the chain of enclosing query scopes
struct ColumnResolution {
	//! Whether some scope in the chain resolves the name
	bool found = false;
	//! The index of the resolving scope, i.e. the depth a reference to it binds at
	idx_t depth = 0;
	//! The qualified replacement produced by the resolving scope
	std::unique_ptr<ParsedExpression> qualified;
	//! The errors of every probed scope, combined - only set when the name is not found
	ErrorData error;
};

struct BindResult {
	BindResult() {
	}
	explicit BindResult(const Exception &ex) : error(ex) {
	}
	explicit BindResult(const std::string &error_msg) : error(ExceptionType::BINDER, error_msg) {
	}
	explicit BindResult(ErrorData error) : error(std::move(error)) {
	}
	explicit BindResult(std::unique_ptr<Expression> expr) : expression(std::move(expr)) {
	}

	bool HasError() const {
		return error.HasError();
	}
	void SetError(const std::string &error_message) {
		error = ErrorData(ExceptionType::BINDER, error_message);
	}

	std::unique_ptr<Expression> expression;
	ErrorData error;
};

class ExpressionBinder {
public:
	ExpressionBinder(Binder &binder, ClientContext &context);
	virtual ~ExpressionBinder();

	virtual bool TryResolveAliasReference(ColumnRefExpression &colref, idx_t depth, bool root_expression,
	                                      BindResult &result, std::unique_ptr<ParsedExpression> &expr_ptr) {
		return false;
	}

	virtual bool IsLateralBinder() const {
		return false;
	}

	Binder &GetBinder() const {
		return binder;
	}

	// Returns true if the ColumnRef could be an alias reference (unqualified or qualified with table name "alias")
	static bool IsPotentialAlias(const ColumnRefExpression &colref);

	bool InlineSqlFunctionBody(ScalarMacroFunction &function);
	void ExpandSqlFunctionBody(DummyBinding &binding, std::vector<std::unique_ptr<ParsedExpression>> &arguments,
	                           std::unique_ptr<ParsedExpression> &expr, optional_ptr<const ExpressionBinder> caller);
	BindResult BindMacroArgumentType(std::unique_ptr<ParsedExpression> &argument, idx_t depth);
	bool PrefersShadowedRoutine(FunctionExpression &function, const EntryLookupInfo &lookup,
	                            const CatalogEntry &builtin, CatalogEntry &routine, idx_t depth);
	std::unique_ptr<TableRef> BindTableMacroArguments(QueryNode &body, DummyBinding &binding,
	                                             std::vector<std::unique_ptr<ParsedExpression>> &arguments);
	bool BindsAnywhere(const ParsedExpression &argument);
	bool BindAnywhere(const std::vector<std::unique_ptr<ParsedExpression>> &arguments);
	void FoldArguments(std::vector<std::unique_ptr<ParsedExpression>> &arguments);
	static std::unique_ptr<TableRef> LiftArguments(const Identifier &alias, const MacroFunction &overload, idx_t positional,
	                                          DummyBinding &binding, std::vector<std::unique_ptr<ParsedExpression>> &arguments,
	                                          std::vector<FunctionArgument> &call_arguments);
	void ShareAliasReferences(std::unique_ptr<ParsedExpression> &expr, SelectBindState &bind_state);

	//! The target type that should result from the binder. If the result is not of this type, a cast to this type will
	//! be added. Defaults to INVALID.
	LogicalType target_type;

	optional_ptr<DummyBinding> macro_binding;
	optional_ptr<std::vector<DummyBinding>> lambda_bindings;

public:
	std::unique_ptr<Expression> Bind(std::unique_ptr<ParsedExpression> &expr, optional_ptr<LogicalType> result_type = nullptr,
	                            bool root_expression = true);

	//! Returns whether or not any columns have been bound by the expression binder
	bool HasBoundColumns() {
		return !bound_columns.empty();
	}
	const std::vector<BoundColumnReferenceInfo> &GetBoundColumns() {
		return bound_columns;
	}
	void TruncateBoundColumns(idx_t count) {
		if (bound_columns.size() > count) {
			bound_columns.resize(count);
		}
	}

	void SetCatalogLookupCallback(catalog_entry_callback_t callback);
	//! Bind the expression at the given depth, returning the bound expression or the error
	[[nodiscard]] BindResult Bind(std::unique_ptr<ParsedExpression> &expr, idx_t depth, bool root_expression = false);

	//! Returns the STRUCT_EXTRACT operator expression
	std::unique_ptr<ParsedExpression> CreateStructExtract(std::unique_ptr<ParsedExpression> base, const Identifier &field_name);

	BindResult BindQualifiedColumnName(ColumnRefExpression &colref, const Identifier &table_name);

	//! Entry point for qualifying the column references of the expression
	static void QualifyColumnNames(Binder &binder, std::unique_ptr<ParsedExpression> &expr,
	                               optional_ptr<ColumnAliasBinder> alias_binder = nullptr);
	static void QualifyColumnNames(HavingBinder &having_binder, std::unique_ptr<ParsedExpression> &expr);

	static void VerifyLambdaSyntax(LambdaSyntaxType syntax_type);
	//! Whether the expression is a lambda, or a list literal holding one at any depth
	static bool HoldsLambda(const ParsedExpression &expr);

	//! Create the qualifier that resolves names against this binder's scope, with this binder's hooks
	virtual std::unique_ptr<ColumnQualifier> CreateColumnQualifier();

	//! Whether this scope groups by the given expression, i.e. whether a reference to it resolves to a group
	virtual bool MatchesGroup(ParsedExpression &expr);

	//! Whether the name matches a select-list alias of this scope. Such a scope owns the name even
	//! though qualification cannot resolve it, and it is the one that reports any error.
	virtual bool ClaimsAlias(ColumnRefExpression &colref);

	//! Unify the types of two bound operands and build the bound comparison over them
	std::unique_ptr<Expression> CreateBoundComparison(ExpressionType comparison_type, std::unique_ptr<Expression> left,
	                                             std::unique_ptr<Expression> right, ErrorData &error);
	bool PrepareComparison(ExpressionType comparison_type, std::unique_ptr<Expression> &left, std::unique_ptr<Expression> &right,
	                       ErrorData &error);

	static bool PushCollation(ClientContext &context, std::unique_ptr<Expression> &source, const LogicalType &sql_type,
	                          CollationType type = CollationType::ALL_COLLATIONS);
	static CollationType ComparisonCollationType(ExpressionType comparison_type);
	static void TestCollation(ClientContext &context, const std::string &collation);

	//! The query scopes an expression can be resolved against, innermost first: this binder followed by
	//! its enclosing scopes. The index of a scope is the depth a reference bound against it receives.
	idx_t ScopeCount() const;
	ExpressionBinder &ScopeAt(idx_t depth);

	//! Resolve a column reference against the scopes at or beyond the given depth, without binding it.
	//! Resolution consults exactly what a real bind against a scope would, by reusing the qualifier
	//! that scope builds for itself.
	ColumnResolution ResolveColumn(ColumnRefExpression &colref, idx_t start, bool report_errors = true);
	//! The scope that owns an aggregate: the innermost one at or beyond `start` in which any of its
	//! arguments resolves a column. Invalid when no argument resolves a column at or beyond `start` -
	//! at `start == 0` that pins a constant-only aggregate to the scope it appears in.
	optional_idx ResolveAggregateOwner(FunctionExpression &aggregate, idx_t start);
	//! The innermost scope at or beyond `start` whose groups all of the expressions match
	optional_idx ResolveOuterGroup(std::vector<std::reference_wrapper<ParsedExpression>> &expressions, idx_t start);
	//! Merge the error of a newly probed scope into the error accumulated over the previous ones,
	//! preferring a missing column over any other error and merging the candidate bindings
	static void CombineErrors(ErrorData &current, ErrorData new_error);

	//! Bind the expression in the scope at the given depth, so that the semantics of that scope apply,
	//! and register the correlated columns of the result on this binder
	BindResult DispatchToScope(idx_t scope, std::unique_ptr<ParsedExpression> &expr_ptr, idx_t base_depth);

	//! Bind a column that does not resolve in this scope against the innermost enclosing scope that does.
	//! A scope that resolves the name but cannot bind it is passed over, and the search continues outward.
	BindResult BindInEnclosingScope(ColumnRefExpression &col_ref, idx_t depth, std::unique_ptr<ParsedExpression> &expr_ptr,
	                                ErrorData local_error);

	//! Bind an aggregate owned by an enclosing scope, starting at the given scope. Ownership follows from
	//! column resolutions, which are only a lower bound, so a scope that owns the aggregate but cannot
	//! bind it is passed over and the search continues outward.
	BindResult BindAggregateInEnclosingScope(FunctionExpression &aggregate, idx_t owner, idx_t depth,
	                                         std::unique_ptr<ParsedExpression> &expr_ptr);

	//! Bind a GROUPING owned by an enclosing scope, starting at the given scope. A scope that groups by
	//! all of the arguments can still fail to bind them, so it is passed over like any other.
	BindResult BindGroupingInEnclosingScope(OperatorExpression &op, std::vector<std::reference_wrapper<ParsedExpression>> &children,
	                                        idx_t owner, idx_t depth);

	//! Bind a child expression, returning it. A null child, or one that fails to bind, returns null;
	//! the first error encountered is recorded in the accumulator.
	[[nodiscard]] std::unique_ptr<Expression> BindChild(std::unique_ptr<ParsedExpression> &expr, idx_t depth, ErrorData &error);
	static void ExtractCorrelatedExpressions(Binder &binder, Expression &expr);

	//! Bind the given expression. Unlike Bind(), this does *not* mute the given ParsedExpression.
	//! Exposed to be used from sub-binders that aren't subclasses of ExpressionBinder.
	virtual BindResult BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth,
	                                  bool root_expression = false);
	BindResult BindExpressionOrNull(std::unique_ptr<ParsedExpression> &expr, idx_t depth, bool root_expression);

	//! FIXME: Generalise this for extensibility.
	//! Recursively replaces macro parameters with the provided input parameters.
	void ReplaceMacroParameters(std::unique_ptr<ParsedExpression> &expr, std::vector<identifier_set_t> &lambda_params,
	                            optional_ptr<MacroCall> call = nullptr, bool in_query = false);
	//! Enables special-handling of lambda parameters during macro replacement by tracking them in the lambda_params
	//! vector.
	void ReplaceMacroParametersInLambda(FunctionExpression &function, std::vector<identifier_set_t> &lambda_params,
	                                    optional_ptr<MacroCall> call, bool in_query);
	ColumnResolution ResolveMacroParameter(ColumnRefExpression &colref);
	std::unique_ptr<ParsedExpression> MacroParameterArgument(const ColumnRefExpression &colref);

	static LogicalType GetExpressionReturnType(const Expression &expr);

	std::unique_ptr<ParsedExpression> QualifyColumnName(ColumnRefExpression &col_ref, ErrorData &error);

	//! Returns true if the function name is an alias for the UNNEST function
	static bool IsUnnestFunction(const Identifier &function_name);
	//! Returns true if the catalog function returns a set (expands to rows) at
	//! the top level of a SELECT list, i.e. the select binder prefers its table
	//! variant and rewrites it through UNNEST. UNNEST itself is not a catalog
	//! function - check IsUnnestFunction first where it can occur.
	static bool IsSelectListSetReturningFunction(const Identifier &function_name);

private:
	idx_t binds_since_interrupt_check = 0;

protected:
	BindResult BindExpression(ArrayOperatorExpression &expr, idx_t depth);
	BindResult BindExpression(BetweenExpression &expr, idx_t depth);
	BindResult BindExpression(CaseExpression &expr, idx_t depth);
	BindResult BindExpression(CollateExpression &expr, idx_t depth);
	BindResult BindExpression(CastExpression &expr, idx_t depth);
	BindResult BindExpression(ColumnRefExpression &expr, idx_t depth, bool root_expression,
	                          std::unique_ptr<ParsedExpression> &expr_ptr);
	BindResult BindExpression(LambdaRefExpression &expr, idx_t depth);
	BindResult BindExpression(ComparisonExpression &expr, idx_t depth);
	BindResult BindExpression(ConjunctionExpression &expr, idx_t depth);
	BindResult BindExpression(ConstantExpression &expr, idx_t depth);
	BindResult BindExpression(FunctionExpression &expr, idx_t depth, std::unique_ptr<ParsedExpression> &expr_ptr);
	BindResult BindExpression(TypeExpression &expr, idx_t depth);
	LogicalType BindTypeExpression(TypeExpression &type_expr);

	BindResult BindExpression(LambdaExpression &expr, idx_t depth, const std::vector<LogicalType> &function_child_types,
	                          optional_ptr<bind_lambda_function_t> bind_lambda_function,
	                          optional_ptr<BindLambdaContext> bind_lambda_context);
	BindResult BindExpression(OperatorExpression &expr, idx_t depth);
	BindResult BindOperatorAsFunction(OperatorExpression &op, const Identifier &function_name,
	                                  std::vector<std::unique_ptr<Expression>> children);
	BindResult BindExpression(ParameterExpression &expr, idx_t depth);
	void CastUnknownArray(std::unique_ptr<ParsedExpression> &array, const LogicalType &compared_to);
	std::unique_ptr<Expression> BindElementOperator(const ArrayOperatorExpression &expr, std::unique_ptr<Expression> left,
	                                                std::unique_ptr<Expression> element);
	BindResult BindExpression(SubqueryExpression &expr, idx_t depth);
	BindResult BindPositionalReference(std::unique_ptr<ParsedExpression> &expr, idx_t depth, bool root_expression);

	void TransformCapturedLambdaColumn(std::unique_ptr<Expression> &original, std::unique_ptr<Expression> &replacement,
	                                   BoundLambdaExpression &bound_lambda_expr,
	                                   const optional_ptr<bind_lambda_function_t> bind_lambda_function,
	                                   const optional_ptr<BindLambdaContext> bind_lambda_context,
	                                   const std::vector<LogicalType> &function_child_types);

	std::unique_ptr<Expression> CaptureLambdaColumns(BoundLambdaExpression &bound_lambda_expr, Expression &expr,
	                                            const optional_ptr<bind_lambda_function_t> bind_lambda_function,
	                                            const optional_ptr<BindLambdaContext> bind_lambda_context,
	                                            const std::vector<LogicalType> &function_child_types);

	std::unique_ptr<ParsedExpression> GetSQLValueFunction(const Identifier &column_name);

	LogicalType ResolveOperatorType(OperatorExpression &op, std::vector<std::unique_ptr<Expression>> &children);
	LogicalType ResolveCoalesceType(OperatorExpression &op, std::vector<std::unique_ptr<Expression>> &children);
	LogicalType ResolveNotType(OperatorExpression &op, std::vector<std::unique_ptr<Expression>> &children);

	BindResult BindUnsupportedExpression(ParsedExpression &expr, idx_t depth, const std::string &message);

	CatalogEntryLookup BindFunction(FunctionExpression &function);

protected:
	virtual BindResult BindGroupingFunction(OperatorExpression &op, idx_t depth);
	BindResult BindFunction(FunctionExpression &expr, ScalarFunctionCatalogEntry &function, idx_t depth);
	virtual BindResult BindLambdaFunction(FunctionExpression &expr, ScalarFunctionCatalogEntry &function, idx_t depth);
	BindResult BindLambdaFunction(const FunctionExpression &function, ScalarFunctionCatalogEntry &func,
	                              LambdaExpression &lambda_expr, idx_t lambda_expr_idx,
	                              std::vector<std::unique_ptr<Expression>> bound_children,
	                              std::vector<LogicalType> function_child_types, idx_t depth);
	bool IsArgumentReference(const ColumnRefExpression &col_ref);
	BindResult BindChunkColumn(const Identifier &name, const LogicalType &type, idx_t position);
	virtual BindResult BindAggregate(FunctionExpression &expr, AggregateFunctionCatalogEntry &function, idx_t depth);
	BindResult BindWindow(FunctionExpression &expr, WindowFunctionCatalogEntry &function, idx_t depth);
	virtual BindResult BindUnnest(FunctionExpression &expr, idx_t depth, bool root_expression);
	virtual BindResult BindStar(StarExpression &expr, idx_t depth, bool root_expression);
	BindResult BindMacro(FunctionExpression &expr, ScalarMacroCatalogEntry &macro, idx_t depth,
	                             std::unique_ptr<ParsedExpression> &expr_ptr);
	void FindAggregateExprs(std::unique_ptr<ParsedExpression> &expr, std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> &exprs);
	void UnfoldWindowMacroExpression(std::unique_ptr<ParsedExpression> &expr, ScalarMacroFunction &macro_def);
	ScalarMacroFunction &UnfoldMacroExpression(FunctionExpression &function, ScalarMacroCatalogEntry &macro_func,
	                                           std::unique_ptr<ParsedExpression> &expr, idx_t depth,
	                                           std::vector<std::unique_ptr<Expression>> &shared_arguments, bool &probed,
	                                           optional_ptr<const RoleAccess> &body_role, bool &body_search_path);
	MacroFunctionLookup LookupMacroFunction(const FunctionExpression &function);
	const MacroBodyUse &GetMacroBodyUse(const ScalarMacroFunction &macro_def, const Identifier &name);
	std::vector<bool> MacroArgumentsBindInPlace(FunctionExpression &function, ScalarMacroCatalogEntry &macro_func,
	                                       std::vector<std::optional<MacroArgumentScan>> &scans);
	bool IsSetReturningFunction(const FunctionExpression &function);
	bool HasSetReturningFunction(const ParsedExpression &expr);
	bool ReturnsAtMostOneRow(SelectNode &node, bool from_parameters_only);
	bool MayAggregate(SelectNode &node);
	std::vector<bool> BindSubqueryBodyArguments(const MacroBodyUse &use, DummyBinding &binding,
	                                       std::vector<std::unique_ptr<ParsedExpression>> &arguments,
	                                       std::vector<std::optional<MacroArgumentScan>> &scans,
	                                       std::vector<std::unique_ptr<Expression>> &prebound, idx_t depth);
	std::unique_ptr<Expression> BindMacroArgument(const BoundMacroArgument &argument);
	void ExpandSubqueryArguments(DummyBinding &binding, std::vector<std::unique_ptr<ParsedExpression>> &arguments,
	                             const std::vector<bool> &bound_once, std::unique_ptr<ParsedExpression> &expr, bool sql_function,
	                             optional_ptr<const ExpressionBinder> caller);
	idx_t MacroParameterReferenceFor(MacroCall &call, const ColumnRefExpression &colref, idx_t names);
	void MaterializeMacroParameters(std::unique_ptr<ParsedExpression> &expr);
	void UnfoldParameterDotCall(FunctionExpression &function, DummyBinding &parameters);
	void AddSqlFunctionParameters(std::unique_ptr<ParsedExpression> &expr, const Identifier &alias,
	                              const std::vector<Identifier> &names, std::vector<std::unique_ptr<ParsedExpression>> arguments,
	                              bool sql_function);
	void AnalyzeMacroBody(ParsedExpression &expr, bool shareable, bool aggregated, bool in_subquery,
	                      std::vector<identifier_set_t> &lambda_params, DummyBinding &parameters, MacroBodyUse &use);
	bool ResolvesInScope(ParsedExpression &argument);
	void LiftCallerExpressions(std::unique_ptr<ParsedExpression> &expr, idx_t depth);
	std::unique_ptr<Expression> BindSubqueryArgument(const ParsedExpression &argument, idx_t depth, ErrorData &error);
	virtual std::unique_ptr<Expression> BindAggregateInput(const ParsedExpression &input, idx_t depth, ErrorData &error);
	void BindInCaller(std::unique_ptr<ParsedExpression> &expr, idx_t depth, bool aggregated);
	void ScanMacroArgument(ParsedExpression &argument, MacroArgumentScan &scan);
	const MacroArgumentScan &ScanMacroArgument(ParsedExpression &argument, std::optional<MacroArgumentScan> &scan);

	virtual std::string UnsupportedAggregateMessage();
	std::string UnsupportedWindowMessage();
	std::string UnsupportedUnnestMessage();
	//! Look up an entry using the (possibly nested) qualification carried in the lookup itself
	optional_ptr<CatalogEntry> GetCatalogEntry(AclMode use, const EntryLookupInfo &lookup_info,
	                                           OnEntryNotFound on_entry_not_found);
	optional_ptr<CatalogEntry> ProbeCatalogEntry(const EntryLookupInfo &lookup_info);

	Binder &binder;
	ClientContext &context;
	std::vector<BoundColumnReferenceInfo> bound_columns;
	bool inside_try = false;
	bool whole_row_call = false;
	bool binding_subquery_argument = false;

	BindResult TryBindLambdaOrJson(FunctionExpression &function, idx_t depth, CatalogEntry &func,
	                               const LambdaSyntaxType syntax_type);
	//! Binds a lambda as its source text, a value of FunctionSignature::LambdaSourceType(), and a list literal as a
	//! list whose lambdas are bound so
	std::unique_ptr<Expression> BindLambdaSource(std::unique_ptr<ParsedExpression> &expr, idx_t depth, ErrorData &error);

	virtual void ThrowIfUnnestInLambda(const ColumnBinding &column_binding);

private:
	TableIndex chunk_columns;
};

} // namespace duckdb
