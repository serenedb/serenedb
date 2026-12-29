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

#include <absl/strings/str_cat.h>

#include <ranges>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter.hpp"
#include "server/planner/sql_export/plan_exporter_internal.hpp"

namespace duckdb {

LogicalPlanVerificationPath LogicalPlanSQLExportHelpers::PlanChildPath(
  const LogicalPlanVerificationPath& path, idx_t ordinal) {
  return SQLExportHelpers::ChildPath(
    path, ordinal, LogicalPlanVerificationPathComponentType::OPERATOR_CHILD);
}

LogicalPlanVerificationPath LogicalPlanSQLExportHelpers::PlanExpressionPath(
  const LogicalPlanVerificationPath& path, idx_t ordinal) {
  return SQLExportHelpers::ChildPath(
    path, ordinal,
    LogicalPlanVerificationPathComponentType::OPERATOR_EXPRESSION);
}

LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>
LogicalPlanSQLExportHelpers::ExportTypedNull(
  const LogicalType& type, const LogicalPlanVerificationPath& path) {
  auto result = BoundExpressionSQLExporter::Export(
    BoundConstantExpression(Value(type)), {});
  if (!result.HasError()) {
    return result;
  }
  auto issues = result.GetIssues();
  for (auto& issue : issues) {
    issue.path = path;
    issue.phase = LogicalPlanVerificationPhase::PLAN_EXPORT;
  }
  return LogicalPlanVerificationResult<
    std::unique_ptr<ParsedExpression>>::Failure(std::move(issues));
}

LogicalPlanVerificationIssue
LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
  const LogicalPlanVerificationPath& path, std::string feature,
  std::string message) {
  return SQLExportHelpers::MakeIssue(
    LogicalPlanVerificationIssueCode::UNSUPPORTED_EXPORT_FEATURE,
    LogicalPlanVerificationPhase::PLAN_EXPORT, path,
    LogicalPlanVerificationConstructIdentity::ExportFeature(std::move(feature)),
    std::move(message));
}

LogicalPlanVerificationFunctionIdentity
LogicalPlanSQLExportHelpers::LogicalSourceIdentity() {
  LogicalPlanVerificationFunctionIdentity source;
  source.name = "logical_source";
  source.return_type = LogicalType::TABLE;
  return source;
}

LogicalPlanVerificationFunctionIdentity
LogicalPlanSQLExportHelpers::LogicalSourceIdentity(const LogicalGet& get) {
  LogicalPlanVerificationFunctionIdentity source;
  source.name = get.function.GetName().GetIdentifierName();
  for (auto& parameter : get.parameters) {
    source.arguments.push_back(parameter.type());
  }
  for (auto& parameter : get.named_parameters) {
    source.arguments.push_back(parameter.second.type());
  }
  source.return_type = LogicalType::TABLE;
  return source;
}

LogicalPlanVerificationIssue LogicalPlanSQLExportHelpers::UnsupportedSource(
  const LogicalPlanVerificationPath& path,
  LogicalPlanVerificationFunctionIdentity source, std::string guard) {
  auto issue = SQLExportHelpers::MakeIssue(
    LogicalPlanVerificationIssueCode::UNSUPPORTED_SOURCE,
    LogicalPlanVerificationPhase::PLAN_EXPORT, path,
    LogicalPlanVerificationConstructIdentity::SourceFunction(std::move(source)),
    "The logical source does not expose structural SQL export semantics");
  issue.facts.emplace_back("guard", Value(std::move(guard)));
  return issue;
}

Identifier LogicalPlanSQLExportHelpers::FieldIdentifier(idx_t ordinal) {
  return Identifier(absl::StrCat("c", ordinal));
}

std::vector<Identifier> LogicalPlanSQLExportHelpers::FieldIdentifiers(
  idx_t count) {
  return {std::from_range, std::views::iota(idx_t{0}, count) |
                             std::views::transform(
                               LogicalPlanSQLExportHelpers::FieldIdentifier)};
}

LogicalPlanSQLFieldResult LogicalPlanSQLExportHelpers::CreateFields(
  LogicalOperator& op, const LogicalPlanVerificationPath& path) {
  auto bindings = op.GetColumnBindings();
  D_ASSERT(bindings.size() == op.types.size());
  std::vector<LogicalPlanSQLExportField> fields;
  for (idx_t i = 0; i < bindings.size(); i++) {
    D_ASSERT(bindings[i].table_index.IsValid() &&
             bindings[i].column_index.IsValid());
    if (!SQLExportHelpers::IsSQLValueType(op.types[i])) {
      auto issue = LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "output_type", "Output type cannot be represented in SQL");
      issue.facts.emplace_back("column_index", Value::UBIGINT(i));
      issue.facts.emplace_back("logical_type", Value(op.types[i].ToString()));
      issue.facts.emplace_back(
        "varchar_collations",
        Value(SQLExportHelpers::TypeCollationSignature(op.types[i])));
      return LogicalPlanSQLFieldResult::Failure({std::move(issue)});
    }
    fields.push_back({bindings[i], op.types[i]});
  }
  return LogicalPlanSQLFieldResult::Success(std::move(fields));
}

BoundExpressionSQLExportContext
LogicalPlanSQLExportHelpers::CreateBindingContext(
  const std::vector<std::reference_wrapper<const LogicalPlanSQLExportedChild>>&
    children,
  const std::vector<optional_ptr<const SelectNode>>& plain_scopes) {
  D_ASSERT(plain_scopes.empty() || plain_scopes.size() == children.size());
  column_binding_map_t<ResolvedSQLColumnReference> entries;
  for (idx_t child_index = 0; child_index < children.size(); child_index++) {
    auto& child = children[child_index].get();
    auto plain = plain_scopes.empty() ? nullptr : plain_scopes[child_index];
    for (idx_t i = 0; i < child.relation.fields.size(); i++) {
      auto& field = child.relation.fields[i];
      auto names =
        plain
          ? downCast<ColumnRefExpression>(*plain->select_list[i]).ColumnNames()
          : std::vector<Identifier>{
              child.relation_alias,
              LogicalPlanSQLExportHelpers::FieldIdentifier(i)};
      entries.emplace(field.source_binding,
                      ResolvedSQLColumnReference{std::move(names), field.type,
                                                 field.optimizer_type});
    }
  }
  BoundExpressionSQLExportContext result;
  result.discard_optimizer_metadata = true;
  result.resolve_binding = [entries =
                              std::move(entries)](const ColumnBinding& binding)
    -> std::optional<ResolvedSQLColumnReference> {
    auto entry = entries.find(binding);
    if (entry != entries.end()) {
      return entry->second;
    }
    return {};
  };
  return result;
}

void LogicalPlanSQLExportHelpers::PropagateSemanticTypes(
  std::vector<LogicalPlanSQLExportField>& fields,
  const std::vector<std::reference_wrapper<const LogicalPlanSQLExportedChild>>&
    children) {
  for (auto& field : fields) {
    for (auto& child : children) {
      for (auto& child_field : child.get().relation.fields) {
        if (field.source_binding != child_field.source_binding ||
            field.type == child_field.type) {
          continue;
        }
        field.optimizer_type = field.type;
        field.type = child_field.type;
      }
    }
  }
}

std::unique_ptr<TableRef> LogicalPlanSQLExportHelpers::CreateSubquery(
  LogicalPlanSQLExportedChild child) {
  auto statement = std::make_unique<SelectStatement>();
  statement->node = std::move(child.relation.query);
  auto result = std::make_unique<SubqueryRef>(std::move(statement),
                                              std::move(child.relation_alias));
  result->column_name_alias =
    LogicalPlanSQLExportHelpers::FieldIdentifiers(child.relation.fields.size());
  return std::move(result);
}

std::unique_ptr<ParsedExpression> LogicalPlanSQLExportHelpers::ChildColumn(
  const LogicalPlanSQLExportedChild& child, idx_t field_index,
  optional_ptr<const SelectNode> plain) {
  D_ASSERT(field_index < child.relation.fields.size());
  if (plain) {
    return plain->select_list[field_index]->Copy();
  }
  return std::make_unique<ColumnRefExpression>(
    LogicalPlanSQLExportHelpers::FieldIdentifier(field_index),
    child.relation_alias);
}

std::vector<std::reference_wrapper<const Expression>>
LogicalPlanSQLExportHelpers::CollectExpressions(const LogicalOperator& op) {
  std::vector<std::reference_wrapper<const Expression>> expressions;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expression) {
      D_ASSERT(expression && *expression);
      expressions.push_back(
        std::reference_wrapper<const Expression>(**expression));
    });
  return expressions;
}

bool LogicalPlanSQLExportHelpers::HasEffectfulExpressions(
  const LogicalOperator& op) {
  for (auto& expression : LogicalPlanSQLExportHelpers::CollectExpressions(op)) {
    if (expression.get().IsVolatile() || expression.get().CanThrow()) {
      return true;
    }
  }
  return false;
}

bool LogicalPlanSQLExportHelpers::CollectScopeAliases(
  const TableRef& table, identifier_set_t& aliases) {
  if (table.sample) {
    return false;
  }
  if (!table.alias.empty()) {
    return aliases.insert(table.alias).second;
  }
  if (table.type != TableReferenceType::JOIN) {
    return false;
  }
  auto& join = downCast<JoinRef>(table);
  return join.left && join.right &&
         LogicalPlanSQLExportHelpers::CollectScopeAliases(*join.left,
                                                          aliases) &&
         LogicalPlanSQLExportHelpers::CollectScopeAliases(*join.right, aliases);
}

optional_ptr<const SelectNode> LogicalPlanSQLExportHelpers::PlainScope(
  const QueryNode& query) {
  if (query.type != QueryNodeType::SELECT_NODE || !query.modifiers.empty() ||
      !query.cte_map.map.empty()) {
    return nullptr;
  }
  auto& select = downCast<SelectNode>(query);
  if (!select.from_table || select.sample || select.from_table->sample) {
    return nullptr;
  }
  const bool has_groups = !select.groups.group_expressions.empty() ||
                          !select.groups.grouping_sets.empty();
  const bool has_aggregate_handling =
    select.aggregate_handling != AggregateHandling::STANDARD_HANDLING;
  if (has_groups || select.having || select.qualify || has_aggregate_handling) {
    return nullptr;
  }
  identifier_set_t aliases;
  if (!LogicalPlanSQLExportHelpers::CollectScopeAliases(*select.from_table,
                                                        aliases)) {
    return nullptr;
  }
  for (auto& expression : select.select_list) {
    if (expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
      return nullptr;
    }
    auto& names = downCast<ColumnRefExpression>(*expression).ColumnNames();
    if (names.size() != 2 || !aliases.count(names[0])) {
      return nullptr;
    }
  }
  return select;
}

void LogicalPlanSQLExportHelpers::SetChildScope(
  SelectNode& select, LogicalPlanSQLExportedChild child,
  optional_ptr<const SelectNode> plain) {
  if (!plain) {
    select.from_table =
      LogicalPlanSQLExportHelpers::CreateSubquery(std::move(child));
    return;
  }
  auto& source = downCast<SelectNode>(*child.relation.query);
  select.from_table = std::move(source.from_table);
  select.where_clause = ConjunctionExpression::Conjoin(
    std::move(source.where_clause), std::move(select.where_clause));
}

bool LogicalPlanSQLExportHelpers::IsIdentityProjection(
  const LogicalProjection& projection,
  const std::vector<LogicalPlanSQLExportField>& fields) {
  if (projection.expressions.size() != fields.size()) {
    return false;
  }
  for (idx_t i = 0; i < fields.size(); i++) {
    auto& expression = *projection.expressions[i];
    if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
      return false;
    }
    auto& column = downCast<BoundColumnRefExpression>(expression);
    if (column.Depth() != 0 || column.Binding() != fields[i].source_binding ||
        !column.GetReturnType().EqualsIncludingCollation(fields[i].type)) {
      return false;
    }
  }
  return true;
}

}  // namespace duckdb
