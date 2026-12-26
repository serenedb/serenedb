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

#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/query_node/recursive_cte_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/bound_expression_sql_exporter.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_plan_sql_exporter.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_recursive_cte.hpp"
#include "iresearch/planner/sql_export/logical_plan_sql_exporter_internal.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

LogicalPlanSQLExportResult LogicalMaterializedCTE::ToSQL(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path) {
  auto& cte = *this;
  D_ASSERT(cte.children.size() == 2);
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(cte, path);
  if (fields.HasError()) {
    return LogicalPlanSQLExportResult::Failure(fields);
  }
  auto name = export_context.NextRelationAlias(cte.ctename);
  auto producer = export_context.ExportNamedProducer(
    *cte.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0),
    name);
  if (producer.HasError()) {
    return LogicalPlanSQLExportResult::Failure(producer);
  }
  export_context.PushNamedRelation(cte.table_index, name, false);
  auto consumer = export_context.ExportChild(
    *cte.children[1], LogicalPlanSQLExportHelpers::PlanChildPath(path, 1));
  auto references = export_context.PopNamedRelation();
  if (consumer.HasError()) {
    return LogicalPlanSQLExportResult::Failure(consumer);
  }
  if (references == 0) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "cte_unreferenced_evaluation",
        "SQL would discard the unreferenced CTE producer")});
  }
  auto info = std::make_unique<CommonTableExpressionInfo>();
  for (idx_t i = 0; i < producer.GetValue().relation.fields.size(); i++) {
    info->aliases.push_back(LogicalPlanSQLExportHelpers::FieldIdentifier(i));
  }
  if (producer.GetValue().relation.query->type ==
      QueryNodeType::RECURSIVE_CTE_NODE) {
    for (auto& key :
         downCast<RecursiveCTENode>(*producer.GetValue().relation.query)
           .key_targets) {
      info->key_targets.push_back(key->Copy());
    }
  }
  info->query_node = std::move(producer.GetValue().relation.query);
  info->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
  auto select =
    export_context.ForwardFields(consumer.GetValue(), fields.GetValue());
  select->from_table =
    LogicalPlanSQLExportHelpers::CreateSubquery(std::move(consumer.GetValue()));
  select->cte_map.map.insert(name, std::move(info));
  return LogicalPlanSQLExportResult::Success(
    {std::move(select), std::move(fields.GetValue())});
}

LogicalPlanSQLExportResult LogicalCTERef::ToSQL(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path) {
  auto& ref = *this;
  D_ASSERT(ref.children.empty());
  auto name =
    export_context.ReferenceNamedRelation(ref.cte_index, ref.is_recurring);
  if (!name) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "cte_reference_scope",
        "The referenced CTE is not in the exported relation scope")});
  }
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(ref, path);
  if (fields.HasError()) {
    return LogicalPlanSQLExportResult::Failure(fields);
  }
  return LogicalPlanSQLExportResult::Success(
    {export_context.CreateNamedSource(*name, fields.GetValue(),
                                      ref.is_recurring),
     std::move(fields.GetValue())});
}

std::unique_ptr<SelectNode> LogicalPlanSQLExportContext::CreateNamedSource(
  const Identifier& name, const std::vector<LogicalPlanSQLExportField>& fields,
  bool recurring) {
  auto table = std::make_unique<BaseTableRef>(
    recurring ? QualifiedName("recurring", name) : QualifiedName(name));
  table->alias = NextRelationAlias();
  auto select = std::make_unique<SelectNode>();
  for (idx_t i = 0; i < fields.size(); i++) {
    table->column_name_alias.push_back(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i));
    select->select_list.push_back(std::make_unique<ColumnRefExpression>(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i), table->alias));
  }
  select->from_table = std::move(table);
  return select;
}

LogicalPlanSQLExportResult LogicalRecursiveCTE::ExportSQLDefinition(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path, const Identifier& name) {
  auto& cte = *this;
  D_ASSERT(cte.children.size() == 2);
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(cte, path);
  if (fields.HasError()) {
    return LogicalPlanSQLExportResult::Failure(fields);
  }
  auto seed = export_context.Export(
    *cte.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
  if (seed.HasError()) {
    return LogicalPlanSQLExportResult::Failure(seed);
  }
  export_context.PushNamedRelation(cte.table_index, name, false);
  export_context.PushNamedRelation(cte.table_index, name, true);
  auto step = export_context.Export(
    *cte.children[1], LogicalPlanSQLExportHelpers::PlanChildPath(path, 1));
  auto recurring_references = export_context.PopNamedRelation();
  auto references = export_context.PopNamedRelation();
  if (step.HasError()) {
    return LogicalPlanSQLExportResult::Failure(step);
  }
  if ((references == 0 && recurring_references == 0) ||
      (cte.ref_recurring && recurring_references == 0)) {
    // Binding still needs a self reference when optimization removed the
    // recursive scan.
    auto empty = export_context.CreateNamedSource(name, fields.GetValue(),
                                                  cte.ref_recurring);
    empty->select_list.clear();
    for (auto& type : cte.internal_types) {
      auto value = LogicalPlanSQLExportHelpers::ExportTypedNull(type, path);
      if (value.HasError()) {
        return LogicalPlanSQLExportResult::Failure(value);
      }
      empty->select_list.push_back(std::move(value.GetValue()));
    }
    empty->where_clause = ConstantExpression::FromValue(Value::BOOLEAN(false));
    auto recursive_step = std::make_unique<SetOperationNode>();
    recursive_step->setop_type = SetOperationType::UNION;
    recursive_step->setop_all = true;
    recursive_step->children.push_back(std::move(step.GetValue().query));
    recursive_step->children.push_back(std::move(empty));
    step.GetValue().query = std::move(recursive_step);
  }
  auto query = std::make_unique<RecursiveCTENode>();
  query->ctename = name;
  query->union_all = cte.union_all;
  for (idx_t i = 0; i < fields.GetValue().size(); i++) {
    query->aliases.push_back(LogicalPlanSQLExportHelpers::FieldIdentifier(i));
  }
  BoundExpressionSQLExportContext key_context;
  key_context.resolve_binding = [&](const ColumnBinding& binding)
    -> std::optional<ResolvedSQLColumnReference> {
    if (binding.table_index != cte.table_index ||
        binding.column_index.GetIndex() >= cte.internal_types.size()) {
      return {};
    }
    return ResolvedSQLColumnReference{
      {LogicalPlanSQLExportHelpers::FieldIdentifier(
        binding.column_index.GetIndex())},
      cte.internal_types[binding.column_index.GetIndex()]};
  };
  auto expressions = LogicalPlanSQLExportHelpers::CollectExpressions(cte);
  idx_t expression_ordinal = 0;
  irs::containers::FlatHashSet<ProjectionIndex> key_columns;
  for (auto& key : cte.key_targets) {
    auto exported = export_context.ExportExpression(
      cte, expressions, expression_ordinal++, key_context, path);
    if (exported.HasError()) {
      return LogicalPlanSQLExportResult::Failure(exported);
    }
    key_columns.insert(
      downCast<BoundColumnRefExpression>(*key).Binding().column_index);
    query->key_targets.push_back(std::move(exported.GetValue()));
  }
  if (!cte.key_targets.empty()) {
    for (idx_t column = 0; column < cte.internal_types.size(); column++) {
      if (key_columns.count(ProjectionIndex(column))) {
        continue;
      }
      auto ordinal = expression_ordinal++;
      auto& aggregate =
        downCast<BoundAggregateExpression>(expressions[ordinal].get());
      const bool has_order =
        aggregate.GetOrderBys() && !aggregate.GetOrderBys()->orders.empty();
      const bool has_modifiers =
        aggregate.IsDistinct() || aggregate.GetFilter() || has_order;
      if (has_modifiers ||
          aggregate.StateExportMode() != AggregateStateExportMode::NONE) {
        return LogicalPlanSQLExportResult::Failure(
          {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
            LogicalPlanSQLExportHelpers::PlanExpressionPath(path, ordinal),
            "recursive_payload_modifiers",
            "The recursive payload clause cannot preserve these aggregate "
            "modifiers")});
      }
      auto exported = BoundExpressionSQLExporter::ExportAggregateCallAtPath(
        aggregate, key_context,
        LogicalPlanSQLExportHelpers::PlanExpressionPath(path, ordinal));
      if (exported.HasError()) {
        return LogicalPlanSQLExportResult::Failure(exported);
      }
      exported.GetValue()->SetAlias(
        LogicalPlanSQLExportHelpers::FieldIdentifier(column));
      query->key_targets.push_back(std::move(exported.GetValue()));
    }
  }
  query->left = std::move(seed.GetValue().query);
  query->right = std::move(step.GetValue().query);
  return LogicalPlanSQLExportResult::Success(
    {std::move(query), std::move(fields.GetValue())});
}

LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>
LogicalPlanSQLExportContext::ExportNamedProducer(
  LogicalOperator& op, const LogicalPlanVerificationPath& path,
  const Identifier& name) {
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    D_ASSERT(op.children.size() == 1);
    auto fields = LogicalPlanSQLExportHelpers::CreateFields(op, path);
    auto child_path = LogicalPlanSQLExportHelpers::PlanChildPath(path, 0);
    auto child_fields =
      LogicalPlanSQLExportHelpers::CreateFields(*op.children[0], child_path);
    if (fields.IsSuccess() && child_fields.IsSuccess() &&
        LogicalPlanSQLExportHelpers::IsIdentityProjection(
          downCast<LogicalProjection>(op), child_fields.GetValue())) {
      ancestors.push_back(op);
      auto exported = ExportNamedProducer(*op.children[0], child_path, name);
      ancestors.pop_back();
      if (exported.IsSuccess()) {
        exported.GetValue().relation.fields = std::move(fields.GetValue());
      }
      return exported;
    }
  }
  if (op.type != LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
    return ExportChild(op, path);
  }
  ancestors.push_back(op);
  auto exported =
    downCast<LogicalRecursiveCTE>(op).ExportSQLDefinition(*this, path, name);
  ancestors.pop_back();
  if (exported.HasError()) {
    return LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>::Failure(
      exported);
  }
  return LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>::Success(
    {std::move(exported.GetValue()), NextRelationAlias()});
}

LogicalPlanSQLExportResult LogicalRecursiveCTE::ToSQL(
  LogicalPlanSQLExportContext& export_context,
  const LogicalPlanVerificationPath& path) {
  auto& cte = *this;
  if (Optimizer::OptimizerDisabled(export_context.GetClientContext(),
                                   OptimizerType::CTE_INLINING)) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        path, "recursive_cte_materialization",
        "The SQL wrapper requires CTE inlining to preserve recursive "
        "evaluation")});
  }
  auto name = export_context.NextRelationAlias(cte.ctename);
  auto recursive = ExportSQLDefinition(export_context, path, name);
  if (recursive.HasError()) {
    return recursive;
  }
  auto info = std::make_unique<CommonTableExpressionInfo>();
  info->aliases =
    downCast<RecursiveCTENode>(*recursive.GetValue().query).aliases;
  for (auto& key :
       downCast<RecursiveCTENode>(*recursive.GetValue().query).key_targets) {
    info->key_targets.push_back(key->Copy());
  }
  info->query_node = std::move(recursive.GetValue().query);
  info->materialized = CTEMaterialize::CTE_MATERIALIZE_NEVER;
  auto select =
    export_context.CreateNamedSource(name, recursive.GetValue().fields);
  select->cte_map.map.insert(name, std::move(info));
  return LogicalPlanSQLExportResult::Success(
    {std::move(select), std::move(recursive.GetValue().fields)});
}

}  // namespace duckdb
