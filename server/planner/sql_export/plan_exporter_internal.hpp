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

#include "server/parser/query_node/select.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/sql_export/context.hpp"
#include "server/planner/sql_export/helpers.hpp"

namespace duckdb {

class Expression;
class LogicalOperator;
class LogicalMaterializedCTE;
class LogicalCTERef;
class LogicalRecursiveCTE;
class LogicalComparisonJoin;
class LogicalColumnDataGet;
class LogicalGet;
class LogicalExpressionGet;
class LogicalFilter;
class LogicalProjection;
class LogicalSecureView;
class LogicalSample;
class LogicalPivot;
class LogicalLimit;
class LogicalSetOperation;
class LogicalAggregate;
struct LogicalExtensionOperator;
class ClientContext;

using LogicalPlanSQLFieldResult =
  LogicalPlanVerificationResult<std::vector<LogicalPlanSQLExportField>>;
struct SQLSourceQueryResult {
  std::unique_ptr<QueryNode> query;
  std::string unsupported_reason;
};

//! Helpers shared by the logical operators' SQL reconstruction
struct LogicalPlanSQLExportHelpers {
  static SQLSourceQueryResult ReconstructSQLSource(
    ClientContext& context, const LogicalGet& get,
    std::unique_ptr<TableRef> input, const Identifier& relation_alias,
    bool source_ordinality);

  static LogicalPlanVerificationPath PlanChildPath(
    const LogicalPlanVerificationPath& path, idx_t ordinal);

  static LogicalPlanVerificationPath PlanExpressionPath(
    const LogicalPlanVerificationPath& path, idx_t ordinal);

  static LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>
  ExportTypedNull(const LogicalType& type,
                  const LogicalPlanVerificationPath& path);

  static LogicalPlanVerificationIssue PlanUnsupportedFeature(
    const LogicalPlanVerificationPath& path, std::string feature,
    std::string message);

  static LogicalPlanVerificationFunctionIdentity LogicalSourceIdentity();

  static LogicalPlanVerificationFunctionIdentity LogicalSourceIdentity(
    const LogicalGet& get);

  static LogicalPlanVerificationIssue UnsupportedSource(
    const LogicalPlanVerificationPath& path,
    LogicalPlanVerificationFunctionIdentity source, std::string guard);

  static Identifier FieldIdentifier(idx_t ordinal);
  static std::vector<Identifier> FieldIdentifiers(idx_t count);

  static LogicalPlanSQLFieldResult CreateFields(
    LogicalOperator& op, const LogicalPlanVerificationPath& path);

  static BoundExpressionSQLExportContext CreateBindingContext(
    const std::vector<
      std::reference_wrapper<const LogicalPlanSQLExportedChild>>& children,
    const std::vector<optional_ptr<const SelectNode>>& plain_scopes = {});

  static void PropagateSemanticTypes(
    std::vector<LogicalPlanSQLExportField>& fields,
    const std::vector<
      std::reference_wrapper<const LogicalPlanSQLExportedChild>>& children);

  static std::unique_ptr<TableRef> CreateSubquery(
    LogicalPlanSQLExportedChild child);

  static std::unique_ptr<ParsedExpression> ChildColumn(
    const LogicalPlanSQLExportedChild& child, idx_t field_index,
    optional_ptr<const SelectNode> plain = nullptr);

  static std::vector<std::reference_wrapper<const Expression>>
  CollectExpressions(const LogicalOperator& op);

  static bool HasEffectfulExpressions(const LogicalOperator& op);

  static bool CollectScopeAliases(const TableRef& table,
                                  identifier_set_t& aliases);

  static optional_ptr<const SelectNode> PlainScope(const QueryNode& query);

  static void SetChildScope(SelectNode& select,
                            LogicalPlanSQLExportedChild child,
                            optional_ptr<const SelectNode> plain);

  static optional_ptr<const SelectNode> ComposeInput(
    LogicalOperator& op, const LogicalPlanSQLExportedChild& child,
    BoundExpressionSQLExportState& state);

  static bool HasSimpleGroups(const LogicalAggregate& aggregate);

  static bool ComposeProjection(LogicalProjection& projection,
                                LogicalPlanSQLExportedChild& child,
                                SelectNode& select,
                                const BoundExpressionSQLExportContext& context,
                                const LogicalPlanVerificationPath& path);

  static bool ComposeOrder(LogicalOperator& op,
                           LogicalPlanSQLExportedChild& child,
                           SelectNode& select,
                           const BoundExpressionSQLExportContext& context,
                           const LogicalPlanVerificationPath& path);

  static bool IsIdentityProjection(
    const LogicalProjection& projection,
    const std::vector<LogicalPlanSQLExportField>& fields);
};

}  // namespace duckdb
