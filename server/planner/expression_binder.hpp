////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <memory>
#include <optional>
#include <span>

#include "iresearch/utils/error/sql_error.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/function/scalar_function.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/lambdaref.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/tableref.hpp"
#include "server/parser/tokens.hpp"
#include "server/planner/collation_type.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/lambda.hpp"

namespace duckdb {

class Binder;
class ClientContext;
class ColumnQualifier;
class QueryNode;
class SelectNode;

class HavingBinder;
class ColumnAliasBinder;

struct BodyScope;
struct CallSite;
struct DummyBinding;
struct SelectBindState;
struct BoundMacroArgument;
struct MacroCall;
struct MacroArgumentScan;
struct MacroBodyUse;
struct MacroFunctionLookup;

struct FoundFunctions {
  explicit operator bool() const noexcept {
    return function || table_function || !routines.empty();
  }
  std::span<const sdb::catalog::Object* const> BeforeBuiltin() const noexcept {
    return std::span{routines}.first(before_builtin);
  }
  const sdb::catalog::Object* Aggregate() const noexcept {
    return aggregate_beside ? aggregate_beside
           : function && function->header.kind == sdb::catalog::Kind::Aggregate
             ? function
             : nullptr;
  }

  const sdb::catalog::Object* function = nullptr;
  const sdb::catalog::Object* aggregate_beside = nullptr;
  const sdb::catalog::Object* table_function = nullptr;
  sdb::catalog::Functions routines;
  size_t before_builtin = 0;
};

struct UnfoldedRoutine {
  const sdb::catalog::Object* function = nullptr;
  optional_ptr<BodyScope> scope;
  std::unique_ptr<Expression> placeholder;
  std::vector<std::unique_ptr<Expression>> shared_arguments;
};

struct BoundColumnReferenceInfo {
  Identifier name;
  QueryLocation query_location;
};

struct ColumnError {
  std::unique_ptr<irs::pg::SqlErrorData> error;
  std::optional<std::vector<Identifier>> similar;
};

//! The outcome of resolving a name against the chain of enclosing query scopes
struct ColumnResolution {
  //! Whether some scope in the chain resolves the name
  bool found = false;
  //! The index of the resolving scope, i.e. the depth a reference to it binds
  //! at
  idx_t depth = 0;
  idx_t place = 0;
  //! The qualified replacement produced by the resolving scope
  std::unique_ptr<ParsedExpression> qualified;
  //! The errors of every probed scope, combined - only set when the name is not
  //! found
  ColumnError error;
};

struct BindResult {
  BindResult() {}
  explicit BindResult(irs::pg::SqlErrorData error);
  explicit BindResult(absl::FunctionRef<void(irs::pg::SqlErrorData&)> fill);
  explicit BindResult(std::unique_ptr<irs::pg::SqlErrorData> error)
    : error(std::move(error)) {}
  explicit BindResult(std::unique_ptr<Expression> expr)
    : expression(std::move(expr)) {}

  bool HasError() const { return static_cast<bool>(error); }

  std::unique_ptr<Expression> expression;
  std::unique_ptr<irs::pg::SqlErrorData> error;
};

#define BIND_ERROR(...) \
  ::duckdb::BindResult( \
    [&](::irs::pg::SqlErrorData& sdb_sql_error_data) { __VA_ARGS__; })

class ExpressionBinder {
 public:
  ExpressionBinder(Binder& binder, ClientContext& context)
    : binder(binder), context(context) {}
  virtual ~ExpressionBinder() = default;

  virtual bool TryResolveAliasReference(
    ColumnRefExpression& colref, idx_t depth, bool root_expression,
    BindResult& result, std::unique_ptr<ParsedExpression>& expr_ptr) {
    return false;
  }

  Binder& GetBinder() const { return binder; }

  // Returns true if the ColumnRef could be an alias reference (unqualified or
  // qualified with table name "alias")
  static bool IsPotentialAlias(const ColumnRefExpression& colref);
  bool IsLambdaParameter(const Identifier& name) const;
  bool HasSetReturningFunction(const ParsedExpression& expr);

  std::span<const sdb::catalog::Object* const> RoutinesToCall(
    FunctionExpression& function, const FoundFunctions& found,
    const sdb::catalog::Object* builtin, idx_t depth);
  BindResult BindMacroArgumentType(std::unique_ptr<ParsedExpression>& argument,
                                   idx_t depth);
  std::unique_ptr<SubqueryRef> BindTableMacroArguments(
    BodyScope& scope, QueryNode& body, DummyBinding& binding,
    std::vector<std::unique_ptr<ParsedExpression>>& arguments,
    const CallSite& site, bool takes_names, bool writes);
  void AddSqlFunctionParameters(
    std::unique_ptr<ParsedExpression>& expr, const Identifier& alias,
    const std::vector<Identifier>& names,
    std::vector<std::unique_ptr<ParsedExpression>> arguments,
    bool sql_function);
  bool BindsAnywhere(const ParsedExpression& argument);
  std::unique_ptr<ParsedExpression> DefaultArgument(
    const sdb::catalog::Object& function, const ParsedExpression& value,
    const LogicalType& type);
  void ShareAliasReferences(std::unique_ptr<ParsedExpression>& expr,
                            SelectBindState& bind_state);

  //! The target type that should result from the binder. If the result is not
  //! of this type, a cast to this type will be added. Defaults to INVALID.
  LogicalType target_type;

  optional_ptr<DummyBinding> macro_binding;
  optional_ptr<std::vector<DummyBinding>> lambda_bindings;
  //! how deep we are inside another function's arguments. PostgreSQL only
  //! expands a set-returning function at the top level of the select list;
  //! nested in an argument the value is wanted, so generate_series must stay
  //! the scalar LIST-returning overload there (`list_apply(generate_series(1,
  //! n), ...)`).
  idx_t function_arg_level = 0;
  bool searched_last = false;

 public:
  std::unique_ptr<Expression> Bind(
    std::unique_ptr<ParsedExpression>& expr,
    optional_ptr<LogicalType> result_type = nullptr,
    bool root_expression = true);

  //! Returns whether or not any columns have been bound by the expression
  //! binder
  bool HasBoundColumns() { return !bound_columns.empty(); }
  const std::vector<BoundColumnReferenceInfo>& GetBoundColumns() {
    return bound_columns;
  }
  void TruncateBoundColumns(idx_t count) {
    if (bound_columns.size() > count) {
      bound_columns.resize(count);
    }
  }

  //! Bind the expression at the given depth, returning the bound expression or
  //! the error
  [[nodiscard]] BindResult Bind(std::unique_ptr<ParsedExpression>& expr,
                                idx_t depth, bool root_expression = false);
  [[nodiscard]] BindResult BindParameter(
    std::unique_ptr<ParsedExpression>& expr, idx_t depth, bool root_expression);

  //! Entry point for qualifying the column references of the expression
  static void QualifyColumnNames(
    Binder& binder, std::unique_ptr<ParsedExpression>& expr,
    optional_ptr<ColumnAliasBinder> alias_binder = nullptr);
  static void QualifyColumnNames(HavingBinder& having_binder,
                                 std::unique_ptr<ParsedExpression>& expr);

  static constexpr const char* LAMBDA_SYNTAX_HINT =
    "Write a lambda as \"lambda x: x + 1\".";
  static void RejectArrowLambda(const ParsedExpression& expr,
                                bool takes_value = true);
  //! Whether the expression is a lambda, or a list literal holding one at any
  //! depth
  static bool HoldsLambda(const ParsedExpression& expr);

  //! Create the qualifier that resolves names against this binder's scope, with
  //! this binder's hooks
  virtual std::unique_ptr<ColumnQualifier> CreateColumnQualifier();

  //! Whether this scope groups by the given expression, i.e. whether a
  //! reference to it resolves to a group
  virtual bool MatchesGroup(ParsedExpression& expr) { return false; }
  virtual bool ReadsRows() const { return true; }

  //! Whether the name matches a select-list alias of this scope. Such a scope
  //! owns the name even though qualification cannot resolve it, and it is the
  //! one that reports any error.
  virtual bool ClaimsAlias(ColumnRefExpression& colref) { return false; }

  //! Unify the types of two bound operands and build the bound comparison over
  //! them
  std::unique_ptr<Expression> CreateBoundComparison(
    ExpressionType comparison_type, std::unique_ptr<Expression> left,
    std::unique_ptr<Expression> right,
    std::unique_ptr<irs::pg::SqlErrorData>& error);
  bool PrepareComparison(ExpressionType comparison_type,
                         std::unique_ptr<Expression>& left,
                         std::unique_ptr<Expression>& right,
                         std::unique_ptr<irs::pg::SqlErrorData>& error);
  void CompareAsOneType(
    const ParsedExpression& expr, std::span<std::unique_ptr<Expression>> sides,
    std::string_view clause,
    CollationType collations = CollationType::ALL_COLLATIONS);

  static bool PushCollation(ClientContext& context,
                            std::unique_ptr<Expression>& source,
                            const LogicalType& sql_type,
                            CollationType type = CollationType::ALL_COLLATIONS);
  static bool HasOwnOrder(const LogicalType& type);
  static CollationType ComparisonCollationType(ExpressionType comparison_type);
  static void TestCollation(ClientContext& context, std::string_view collation);

  //! The query scopes an expression can be resolved against, innermost first:
  //! this binder followed by its enclosing scopes. The index of a scope is the
  //! depth a reference bound against it receives.
  idx_t ScopeCount() const;
  ExpressionBinder& ScopeAt(idx_t depth);
  absl::InlinedVector<idx_t, 8> SearchOrder(idx_t start) const;
  ColumnResolution ResolveColumn(ColumnRefExpression& colref,
                                 std::span<const idx_t> scopes,
                                 bool report_errors = true);
  //! The scope that owns an aggregate: the innermost one at or beyond `start`
  //! in which any of its arguments resolves a column. Invalid when no argument
  //! resolves a column at or beyond `start` - at `start == 0` that pins a
  //! constant-only aggregate to the scope it appears in.
  optional_idx ResolveAggregateOwner(FunctionExpression& aggregate,
                                     idx_t start);
  //! The innermost scope at or beyond `start` whose groups all of the
  //! expressions match
  optional_idx ResolveOuterGroup(
    std::vector<std::reference_wrapper<ParsedExpression>>& expressions,
    idx_t start);
  //! Merge the error of a newly probed scope into the error accumulated over
  //! the previous ones, preferring a missing column over any other error and
  //! merging the candidate bindings
  static void CombineErrors(const Identifier& name, ColumnError& current,
                            ColumnError added);

  //! Bind the expression in the scope at the given depth, so that the semantics
  //! of that scope apply, and register the correlated columns of the result on
  //! this binder
  BindResult DispatchToScope(idx_t scope,
                             std::unique_ptr<ParsedExpression>& expr_ptr,
                             idx_t base_depth);

  //! Bind a column that does not resolve in this scope against the innermost
  //! enclosing scope that does. A scope that resolves the name but cannot bind
  //! it is passed over, and the search continues outward.
  BindResult BindInEnclosingScope(ColumnRefExpression& col_ref, idx_t depth,
                                  std::unique_ptr<ParsedExpression>& expr_ptr,
                                  ColumnError local_error);

  //! Bind an aggregate owned by an enclosing scope, starting at the given
  //! scope. Ownership follows from column resolutions, which are only a lower
  //! bound, so a scope that owns the aggregate but cannot bind it is passed
  //! over and the search continues outward.
  BindResult BindAggregateInEnclosingScope(
    FunctionExpression& aggregate, idx_t owner, idx_t depth,
    std::unique_ptr<ParsedExpression>& expr_ptr);

  //! Bind a GROUPING owned by an enclosing scope, starting at the given scope.
  //! A scope that groups by all of the arguments can still fail to bind them,
  //! so it is passed over like any other.
  BindResult BindGroupingInEnclosingScope(
    OperatorExpression& op,
    std::vector<std::reference_wrapper<ParsedExpression>>& children,
    idx_t owner, idx_t depth);

  //! Bind a child expression, returning it. A null child, or one that fails to
  //! bind, returns null; the first error encountered is recorded in the
  //! accumulator.
  [[nodiscard]] std::unique_ptr<Expression> BindChild(
    std::unique_ptr<ParsedExpression>& expr, idx_t depth,
    std::unique_ptr<irs::pg::SqlErrorData>& error);
  static void ExtractCorrelatedExpressions(Binder& binder,
                                           const Expression& expr);

  //! Bind the given expression. Unlike Bind(), this does *not* mute the given
  //! ParsedExpression. Exposed to be used from sub-binders that aren't
  //! subclasses of ExpressionBinder.
  virtual BindResult BindExpression(std::unique_ptr<ParsedExpression>& expr_ptr,
                                    idx_t depth, bool root_expression = false);

  //! FIXME: Generalise this for extensibility.
  //! Recursively replaces macro parameters with the provided input parameters.
  void ReplaceMacroParameters(std::unique_ptr<ParsedExpression>& expr,
                              std::vector<identifier_set_t>& lambda_params,
                              optional_ptr<MacroCall> call = nullptr,
                              bool in_query = false);
  ColumnResolution ResolveMacroParameter(ColumnRefExpression& colref);
  std::unique_ptr<ParsedExpression> MacroParameterArgument(
    const ColumnRefExpression& colref);

  static LogicalType GetExpressionReturnType(const Expression& expr);

  std::unique_ptr<ParsedExpression> QualifyColumnName(
    ColumnRefExpression& col_ref, ColumnError& error);

  //! Returns true if the function name is an alias for the UNNEST function
  static bool IsUnnestFunction(const Identifier& function_name) {
    return function_name == "unnest" || function_name == "unlist";
  }
  //! Returns true if the catalog function returns a set (expands to rows) at
  //! the top level of a SELECT list, i.e. the select binder prefers its table
  //! variant and rewrites it through UNNEST. UNNEST itself is not a catalog
  //! function - check IsUnnestFunction first where it can occur.
  static bool IsSelectListSetReturningFunction(const Identifier& function_name);

 protected:
  bool inside_try = false;
  bool binding_subquery_argument = false;

 private:
  idx_t binds_since_interrupt_check = 0;

 protected:
  BindResult BindExpression(ArrayOperatorExpression& expr, idx_t depth);
  BindResult BindExpression(BetweenExpression& expr, idx_t depth);
  BindResult BindExpression(CaseExpression& expr, idx_t depth);
  BindResult BindExpression(CollateExpression& expr, idx_t depth);
  BindResult BindExpression(CastExpression& expr, idx_t depth);
  BindResult BindExpression(ColumnRefExpression& expr, idx_t depth,
                            bool root_expression,
                            std::unique_ptr<ParsedExpression>& expr_ptr);
  BindResult BindExpression(LambdaRefExpression& expr, idx_t depth);
  BindResult BindExpression(ComparisonExpression& expr, idx_t depth);
  BindResult BindExpression(ConjunctionExpression& expr, idx_t depth);
  BindResult BindExpression(ConstantExpression& expr, idx_t depth);
  BindResult BindExpression(FunctionExpression& expr, idx_t depth,
                            std::unique_ptr<ParsedExpression>& expr_ptr);
  BindResult BindExpression(TypeExpression& expr, idx_t depth);

  BindResult BindExpression(
    LambdaExpression& expr, idx_t depth,
    const std::vector<LogicalType>& function_child_types,
    optional_ptr<bind_lambda_function_t> bind_lambda_function);
  void RebindReduceLambda(LambdaExpression& lambda, idx_t depth,
                          bind_lambda_function_t bind_lambda_function,
                          std::vector<LogicalType>& function_child_types,
                          BindResult& bound);
  BindResult BindExpression(OperatorExpression& expr, idx_t depth);
  BindResult BindOperatorAsFunction(
    OperatorExpression& op, std::string_view builtin,
    std::vector<std::unique_ptr<Expression>> children);
  BindResult BindExpression(ParameterExpression& expr, idx_t depth);
  void CastUnknownArray(std::unique_ptr<ParsedExpression>& array,
                        const LogicalType& compared_to);
  std::unique_ptr<Expression> BindElementOperator(
    const ArrayOperatorExpression& expr, std::unique_ptr<Expression> left,
    std::unique_ptr<Expression> element);
  BindResult BindExpression(SubqueryExpression& expr, idx_t depth);
  BindResult BindOverParameter(SubqueryExpression& expr,
                               std::unique_ptr<ParsedExpression>& parameter,
                               idx_t depth);
  BindResult BindSubquery(SubqueryExpression& expr,
                          std::unique_ptr<Expression> child, idx_t depth);
  BindResult FinishSubquery(SubqueryExpression& expr,
                            std::shared_ptr<Binder>&& subquery_binder,
                            BoundStatement&& node,
                            std::unique_ptr<Expression>&& bound_child,
                            idx_t depth);
  BindResult BindPositionalReference(std::unique_ptr<ParsedExpression>& expr,
                                     idx_t depth, bool root_expression);

  void TransformCapturedLambdaColumn(
    std::unique_ptr<Expression>& original,
    std::unique_ptr<Expression>& replacement,
    BoundLambdaExpression& bound_lambda_expr,
    const optional_ptr<bind_lambda_function_t> bind_lambda_function,
    const std::vector<LogicalType>& function_child_types);

  std::unique_ptr<Expression> CaptureLambdaColumns(
    BoundLambdaExpression& bound_lambda_expr, Expression& expr,
    const optional_ptr<bind_lambda_function_t> bind_lambda_function,
    const std::vector<LogicalType>& function_child_types);

  LogicalType ResolveOperatorType(
    OperatorExpression& op, std::vector<std::unique_ptr<Expression>>& children);
  LogicalType ResolveCoalesceType(
    OperatorExpression& op, std::vector<std::unique_ptr<Expression>>& children);
  LogicalType ResolveNotType(
    OperatorExpression& op, std::vector<std::unique_ptr<Expression>>& children);

  BindResult BindUnsupportedExpression(ParsedExpression& expr, idx_t depth,
                                       int errcode, const std::string& message);

  bool IsCastToType(const FunctionExpression& call,
                    const FoundFunctions& found);
  FoundFunctions FindFunctions(FunctionExpression& function);
  std::optional<std::vector<LogicalType>> ArgumentTypes(
    FunctionExpression& function, idx_t depth);
  bool CallsAggregate(FunctionExpression& function, const FoundFunctions& found,
                      idx_t depth);
  bool CallReturnsSet(const FunctionExpression& function,
                      std::span<const sdb::catalog::Object* const> routines,
                      idx_t depth);
  BindResult BindCall(
    const sdb::catalog::Object& function,
    std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
    bool is_operator, QueryLocation location);

 protected:
  virtual BindResult BindGroupingFunction(OperatorExpression& op, idx_t depth);
  BindResult BindFunction(FunctionExpression& expr,
                          const sdb::catalog::Object& function, idx_t depth);
  std::unique_ptr<ParsedExpression> PresenceOf(const FunctionExpression& row);
  void OnlyWherePresent(BindResult& row,
                        std::unique_ptr<ParsedExpression> presence,
                        idx_t depth);
  BindResult BindOverLambdaSource(FunctionExpression& function,
                                  const sdb::catalog::Object& func,
                                  idx_t depth);
  virtual BindResult BindLambdaFunction(FunctionExpression& expr,
                                        const sdb::catalog::Object& function,
                                        idx_t depth);
  BindResult BindLambdaFunction(
    const FunctionExpression& function, const sdb::catalog::Object& func,
    LambdaExpression& lambda_expr, idx_t lambda_expr_idx,
    std::vector<std::unique_ptr<Expression>> bound_children,
    const std::vector<LogicalType>& function_child_types, idx_t depth);
  bool IsArgumentReference(const ColumnRefExpression& col_ref);
  virtual BindResult BindAggregate(FunctionExpression& expr,
                                   const sdb::catalog::Object& function,
                                   idx_t depth);
  BindResult BindWindow(FunctionExpression& expr,
                        const sdb::catalog::Object& function, idx_t depth);
  BindResult BindHypotheticalSet(FunctionExpression& function, idx_t depth,
                                 std::unique_ptr<ParsedExpression>& expr_ptr);
  virtual BindResult BindUnnest(FunctionExpression& expr, idx_t depth,
                                bool root_expression) {
    return BindUnsupportedExpression(expr, depth, ERRCODE_FEATURE_NOT_SUPPORTED,
                                     UnsupportedUnnestMessage());
  }
  virtual bool ExpandsSets() const { return false; }
  virtual BindResult BindSet(FunctionExpression& call, idx_t depth) {
    return BindUnsupportedExpression(call, depth, ERRCODE_FEATURE_NOT_SUPPORTED,
                                     UnsupportedUnnestMessage());
  }
  std::unique_ptr<ParsedExpression> RowsOfCall(const FunctionExpression& call,
                                               idx_t depth);
  virtual BindResult BindStar(StarExpression& expr, idx_t depth,
                              bool root_expression);
  BindResult BindMacro(FunctionExpression& expr,
                       std::span<const sdb::catalog::Object* const> overloads,
                       idx_t depth,
                       std::unique_ptr<ParsedExpression>& expr_ptr);
  void FindAggregateExprs(
    std::unique_ptr<ParsedExpression>& expr,
    std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>>&
      exprs);
  UnfoldedRoutine UnfoldMacroExpression(
    FunctionExpression& function,
    std::span<const sdb::catalog::Object* const> overloads,
    std::unique_ptr<ParsedExpression>& expr, idx_t depth);
  MacroFunctionLookup LookupMacroFunction(const FunctionExpression& function);
  const MacroBodyUse& GetMacroBodyUse(const sdb::catalog::Object& function);
  bool IsAggregate(const FunctionExpression& function);
  bool HasAggregate(const ParsedExpression& expr);
  std::unique_ptr<ParsedExpression> LiteralOf(const Expression& bound,
                                              bool of_caller = true);
  [[noreturn]] static void ThrowNoModifiers(
    const sdb::catalog::Header& function, QueryLocation location);
  std::vector<bool> MacroArgumentsBindInPlace(
    FunctionExpression& function,
    std::span<const sdb::catalog::Object* const> overloads,
    std::vector<std::optional<MacroArgumentScan>>& scans);
  bool IsSetReturningFunction(const FunctionExpression& function);
  bool ReturnsAtMostOneRow(SelectNode& node, bool from_parameters_only);
  bool MayAggregate(SelectNode& node);
  std::vector<bool> BindSubqueryBodyArguments(
    const MacroBodyUse& use, DummyBinding& binding,
    std::vector<std::unique_ptr<ParsedExpression>>& arguments,
    std::vector<std::optional<MacroArgumentScan>>& scans,
    std::vector<std::unique_ptr<Expression>>& prebound, MacroCall& call,
    bool takes_names, idx_t depth);
  void ExpandSubqueryArguments(
    DummyBinding& binding,
    std::vector<std::unique_ptr<ParsedExpression>>& arguments,
    const std::vector<bool>& bound_once,
    std::unique_ptr<ParsedExpression>& expr, bool sql_function,
    MacroCall& call);
  bool BindAnywhere(
    const std::vector<std::unique_ptr<ParsedExpression>>& arguments);
  std::unique_ptr<Expression> BindMacroArgument(
    const BoundMacroArgument& argument);
  idx_t MacroParameterReferenceFor(MacroCall& call,
                                   const ColumnRefExpression& colref,
                                   idx_t names);
  void MaterializeMacroParameters(std::unique_ptr<ParsedExpression>& expr);
  std::unique_ptr<ParsedExpression> AsWritten(
    std::unique_ptr<ParsedExpression> argument, const CallSite& site);
  void UnfoldParameterDotCall(FunctionExpression& function,
                              DummyBinding& parameters);
  void AnalyzeMacroBody(ParsedExpression& expr, bool shareable, bool aggregated,
                        bool in_subquery,
                        std::vector<identifier_set_t>& lambda_params,
                        DummyBinding& parameters, MacroBodyUse& use);
  void LiftCallerExpressions(std::unique_ptr<ParsedExpression>& expr,
                             idx_t depth);
  std::unique_ptr<Expression> BindSubqueryArgument(
    const ParsedExpression& argument, idx_t depth,
    std::unique_ptr<irs::pg::SqlErrorData>& error);
  virtual std::unique_ptr<Expression> BindAggregateInput(
    const ParsedExpression& input, idx_t depth,
    std::unique_ptr<irs::pg::SqlErrorData>& error) {
    return BindSubqueryArgument(input, depth, error);
  }
  void BindInCaller(std::unique_ptr<ParsedExpression>& expr, idx_t depth);
  void ScanMacroArgument(ParsedExpression& argument, MacroArgumentScan& scan);
  const MacroArgumentScan& ScanMacroArgument(
    ParsedExpression& argument, std::optional<MacroArgumentScan>& scan);

  virtual std::string UnsupportedAggregateMessage() {
    return "Aggregate functions are not supported here";
  }
  std::string UnsupportedWindowMessage() {
    return "Window functions are not supported here";
  }
  std::string UnsupportedUnnestMessage() { return "UNNEST not supported here"; }

  Binder& binder;
  ClientContext& context;
  std::vector<BoundColumnReferenceInfo> bound_columns;

  //! Binds a lambda as its source text, a value of
  //! FunctionSignature::LambdaSourceType(), and a list literal as a list whose
  //! lambdas are bound so
  std::unique_ptr<Expression> BindLambdaSource(
    std::unique_ptr<ParsedExpression>& expr, idx_t depth,
    std::unique_ptr<irs::pg::SqlErrorData>& error);

  virtual void ThrowIfUnnestInLambda(const ColumnBinding& column_binding) {}
};

}  // namespace duckdb
