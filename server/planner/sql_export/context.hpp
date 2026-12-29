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
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"

namespace duckdb {

class Expression;
class BoundExpressionSQLExportState;
class LogicalOperator;
class LogicalComparisonJoin;
struct LogicalExtensionOperator;
class ClientContext;

struct LogicalPlanSQLExportedChild {
  LogicalPlanSQLExportRelation relation;
  Identifier relation_alias;
};

//! The fields of an operator and its only child, with what the operator's
//! expressions refer to
struct LogicalPlanSQLExportedInput {
  std::vector<LogicalPlanSQLExportField> fields;
  LogicalPlanSQLExportedChild child;
  optional_ptr<const SelectNode> plain;
  BoundExpressionSQLExportContext expression_context;
};

struct LogicalPlanSQLExportSource {
  std::reference_wrapper<LogicalOperator> op;
  Identifier name;
  LogicalPlanSQLExportRelation relation;
};

class LogicalPlanSQLExportContext {
 public:
  explicit LogicalPlanSQLExportContext(ClientContext& context_p);
  LogicalPlanSQLExportResult Export(LogicalOperator& op,
                                    const LogicalPlanVerificationPath& path);

 public:
  ClientContext& GetClientContext() const { return context; }

  Identifier NextRelationAlias(const Identifier& preferred = Identifier());
  LogicalPlanVerificationResult<LogicalPlanSQLExportedChild> ExportChild(
    LogicalOperator& child, const LogicalPlanVerificationPath& path);
  LogicalPlanVerificationResult<LogicalPlanSQLExportedChild> ExportChild(
    LogicalOperator& child, const LogicalPlanVerificationPath& path,
    const std::vector<LogicalPlanSQLExportSource>& sources);
  LogicalPlanVerificationResult<LogicalPlanSQLExportedInput> ExportInput(
    LogicalOperator& op, const LogicalPlanVerificationPath& path);
  LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>
  ExportExpression(
    const LogicalOperator& op,
    const std::vector<std::reference_wrapper<const Expression>>& expressions,
    idx_t expression_ordinal,
    const BoundExpressionSQLExportContext& expression_context,
    const LogicalPlanVerificationPath& path,
    optional_ptr<BoundExpressionSQLExportState> composition = nullptr);
  std::unique_ptr<SelectNode> CreateNamedSource(
    const Identifier& name,
    const std::vector<LogicalPlanSQLExportField>& fields,
    bool recurring = false);

  LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>
  ExportNamedProducer(LogicalOperator& op,
                      const LogicalPlanVerificationPath& path,
                      const Identifier& name);

  LogicalPlanSQLExportResult ExportRow(
    std::unique_ptr<SelectNode> select, std::unique_ptr<ParsedExpression> value,
    std::vector<LogicalPlanSQLExportField> fields);
  std::unique_ptr<SelectNode> ForwardFields(
    const LogicalPlanSQLExportedChild& child,
    const std::vector<LogicalPlanSQLExportField>& fields,
    optional_ptr<const SelectNode> plain = nullptr);

  //! Operators from the root down to the operator currently being exported
  const std::vector<std::reference_wrapper<LogicalOperator>>& Ancestors()
    const {
    return ancestors;
  }
  //! Make a CTE relation referenceable while its consumers are exported
  void PushNamedRelation(TableIndex index, const Identifier& name,
                         bool is_recurring);
  //! Remove the innermost named relation and return how often it was referenced
  idx_t PopNamedRelation();
  //! Reference the innermost named relation with this index; empty when it is
  //! out of scope
  std::optional<Identifier> ReferenceNamedRelation(TableIndex index,
                                                   bool is_recurring);

 private:
  struct SourceScope;
  optional_ptr<const SourceScope> source_scope;
  struct NamedRelation {
    TableIndex index;
    Identifier name;
    bool is_recurring;
    idx_t references;
  };
  ClientContext& context;
  idx_t next_relation_ordinal = 0;
  identifier_set_t relation_aliases;
  std::vector<std::reference_wrapper<LogicalOperator>> ancestors;
  std::vector<NamedRelation> named_relations;
};

}  // namespace duckdb
