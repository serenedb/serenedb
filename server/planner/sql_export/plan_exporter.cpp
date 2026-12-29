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

#include "server/planner/sql_export/plan_exporter.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/plan_verifier.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/planner/sql_export/expression_exporter_internal.hpp"
#include "server/planner/sql_export/helpers.hpp"
#include "server/planner/sql_export/plan_exporter_internal.hpp"

namespace duckdb {

static LogicalPlanVerificationIssue UnsupportedOperator(
  const LogicalPlanVerificationPath& path, LogicalOperatorType type) {
  return SQLExportHelpers::MakeIssue(
    LogicalPlanVerificationIssueCode::UNSUPPORTED_OPERATOR,
    LogicalPlanVerificationPhase::PLAN_EXPORT, path,
    LogicalPlanVerificationConstructIdentity::LogicalOperator(type),
    "The logical operator does not have a SQL AST representation in this "
    "exporter");
}

static std::optional<Value> ConstantSQLInput(const Expression& expression,
                                             LogicalOperator& input) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    return downCast<BoundConstantExpression>(expression).GetValue();
  }
  if (auto wrapped = CMUtils::GetWrappedInput(expression)) {
    return ConstantSQLInput(*wrapped, input);
  }
  if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
      input.children.size() != 1) {
    return {};
  }
  auto& column = downCast<BoundColumnRefExpression>(expression);
  if (column.Depth() != 0) {
    return {};
  }
  switch (input.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(input);
      if (column.Binding().table_index != projection.table_index) {
        return {};
      }
      return ConstantSQLInput(
        *projection.expressions[column.Binding().column_index],
        *input.children[0]);
    }
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggregate = downCast<LogicalAggregate>(input);
      auto index = column.Binding().column_index;
      if (column.Binding().table_index != aggregate.group_index) {
        return {};
      }
      for (auto& grouping_set : aggregate.grouping_sets) {
        if (!grouping_set.count(index)) {
          return {};
        }
      }
      return ConstantSQLInput(*aggregate.groups[index], *input.children[0]);
    }
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N:
    case LogicalOperatorType::LOGICAL_LIMIT:
      return ConstantSQLInput(expression, *input.children[0]);
    default:
      return {};
  }
}

static LogicalPlanSQLExportResult EnsureSQLProjection(
  LogicalPlanSQLExportResult result) {
  if (result.HasError() || !result.GetValue().fields.empty() ||
      result.GetValue().query->type != QueryNodeType::SELECT_NODE) {
    return result;
  }
  auto& select = downCast<SelectNode>(*result.GetValue().query);
  if (select.select_list.empty()) {
    // SQL needs a SELECT expression even when the logical relation only carries
    // row counts.
    select.select_list.push_back(
      std::make_unique<ConstantExpression>(Literal::Null()));
  }
  return result;
}

static LogicalPlanSQLExportResult ApplyOutputNames(
  LogicalPlanSQLExportResult result,
  const std::vector<Identifier>& output_names) {
  if (result.HasError()) {
    return result;
  }
  if (output_names.size() != result.GetValue().fields.size()) {
    return LogicalPlanSQLExportResult::Failure(
      {LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
        LogicalPlanVerificationPath(), "output_names",
        "Output name count does not match the exported plan")});
  }
  if (output_names.empty()) {
    return result;
  }
  if (result.GetValue().query->type == QueryNodeType::SELECT_NODE) {
    auto& select = downCast<SelectNode>(*result.GetValue().query);
    D_ASSERT(select.select_list.size() == output_names.size());
    for (idx_t i = 0; i < output_names.size(); i++) {
      select.select_list[i]->SetAlias(output_names[i]);
    }
    return result;
  }
  auto fields = result.GetValue().fields;
  LogicalPlanSQLExportedChild child{std::move(result.GetValue()),
                                    Identifier("exported_query")};
  auto select = std::make_unique<SelectNode>();
  for (idx_t i = 0; i < output_names.size(); i++) {
    auto expression = std::make_unique<ColumnRefExpression>(
      LogicalPlanSQLExportHelpers::FieldIdentifier(i), child.relation_alias);
    expression->SetAlias(output_names[i]);
    select->select_list.push_back(std::move(expression));
  }
  select->from_table =
    LogicalPlanSQLExportHelpers::CreateSubquery(std::move(child));
  return LogicalPlanSQLExportResult::Success(
    {std::move(select), std::move(fields)});
}

struct LogicalPlanSQLExportContext::SourceScope {
  SourceScope(LogicalPlanSQLExportContext& context_p,
              const std::vector<LogicalPlanSQLExportSource>& sources_p)
    : context(context_p), sources(sources_p), parent(context.source_scope) {
    context.source_scope = this;
  }
  ~SourceScope() { context.source_scope = parent; }

  LogicalPlanSQLExportContext& context;
  const std::vector<LogicalPlanSQLExportSource>& sources;
  optional_ptr<const SourceScope> parent;
};

LogicalPlanSQLExportContext::LogicalPlanSQLExportContext(
  ClientContext& context_p)
  : context(context_p) {}

LogicalPlanSQLExportResult LogicalPlanSQLExportContext::Export(
  LogicalOperator& op, const LogicalPlanVerificationPath& path) {
  StackDepth::Check();
  for (auto scope = source_scope; scope; scope = scope->parent) {
    for (auto& source : scope->sources) {
      if (&source.op.get() == &op) {
        return EnsureSQLProjection(LogicalPlanSQLExportResult::Success(
          {CreateNamedSource(source.name, source.relation.fields),
           source.relation.fields}));
      }
    }
  }
  ancestors.push_back(op);
  auto result = op.ToSQL(*this, path);
  ancestors.pop_back();
  return EnsureSQLProjection(std::move(result));
}

void LogicalPlanSQLExportContext::PushNamedRelation(TableIndex index,
                                                    const Identifier& name,
                                                    bool is_recurring) {
  named_relations.push_back({index, name, is_recurring, 0});
}

idx_t LogicalPlanSQLExportContext::PopNamedRelation() {
  D_ASSERT(!named_relations.empty());
  auto references = named_relations.back().references;
  named_relations.pop_back();
  return references;
}

std::optional<Identifier> LogicalPlanSQLExportContext::ReferenceNamedRelation(
  TableIndex index, bool is_recurring) {
  for (idx_t i = named_relations.size(); i > 0; i--) {
    auto& relation = named_relations[i - 1];
    if (relation.index == index && relation.is_recurring == is_recurring) {
      relation.references++;
      return relation.name;
    }
  }
  return std::optional<Identifier>();
}

Identifier LogicalPlanSQLExportContext::NextRelationAlias(
  const Identifier& preferred) {
  if (!preferred.empty() && relation_aliases.insert(preferred).second) {
    return preferred;
  }
  while (true) {
    auto name = Identifier(absl::StrCat("r", next_relation_ordinal++));
    if (relation_aliases.insert(name).second) {
      return name;
    }
  }
}

LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>
LogicalPlanSQLExportContext::ExportChild(
  LogicalOperator& child, const LogicalPlanVerificationPath& path) {
  auto exported = Export(child, path);
  if (exported.HasError()) {
    return LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>::Failure(
      exported);
  }
  LogicalPlanSQLExportedChild result{std::move(exported.GetValue()),
                                     NextRelationAlias()};
  return LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>::Success(
    std::move(result));
}

LogicalPlanVerificationResult<LogicalPlanSQLExportedChild>
LogicalPlanSQLExportContext::ExportChild(
  LogicalOperator& child, const LogicalPlanVerificationPath& path,
  const std::vector<LogicalPlanSQLExportSource>& sources) {
  SourceScope scope(*this, sources);
  return ExportChild(child, path);
}

LogicalPlanVerificationResult<LogicalPlanSQLExportedInput>
LogicalPlanSQLExportContext::ExportInput(
  LogicalOperator& op, const LogicalPlanVerificationPath& path) {
  using Result = LogicalPlanVerificationResult<LogicalPlanSQLExportedInput>;
  D_ASSERT(op.children.size() == 1);
  auto fields = LogicalPlanSQLExportHelpers::CreateFields(op, path);
  if (fields.HasError()) {
    return Result::Failure(fields);
  }
  auto exported = ExportChild(
    *op.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
  if (exported.HasError()) {
    return Result::Failure(exported);
  }
  auto& child = exported.GetValue();
  LogicalPlanSQLExportHelpers::PropagateSemanticTypes(fields.GetValue(),
                                                      {child});
  auto plain = LogicalPlanSQLExportHelpers::PlainScope(*child.relation.query);
  auto expression_context =
    LogicalPlanSQLExportHelpers::CreateBindingContext({child}, {plain});
  return Result::Success({std::move(fields.GetValue()), std::move(child), plain,
                          std::move(expression_context)});
}

LogicalPlanVerificationResult<std::unique_ptr<ParsedExpression>>
LogicalPlanSQLExportContext::ExportExpression(
  const LogicalOperator& op,
  const std::vector<std::reference_wrapper<const Expression>>& expressions,
  idx_t expression_ordinal,
  const BoundExpressionSQLExportContext& expression_context,
  const LogicalPlanVerificationPath& path,
  optional_ptr<BoundExpressionSQLExportState> composition) {
  D_ASSERT(expression_ordinal < expressions.size());
  auto& expression = expressions[expression_ordinal].get();
  std::unique_ptr<Expression> restored;
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
      op.children.size() == 1) {
    auto& arguments =
      downCast<BoundAggregateExpression>(expression).GetChildren();
    for (idx_t i = 0; i < arguments.size(); i++) {
      if (arguments[i]->GetExpressionClass() ==
          ExpressionClass::BOUND_CONSTANT) {
        continue;
      }
      auto value = ConstantSQLInput(*arguments[i], *op.children[0]);
      if (value && value->type().EqualsIncludingCollation(
                     arguments[i]->GetReturnType())) {
        if (!restored) {
          restored = expression.Copy();
        }
        downCast<BoundAggregateExpression>(*restored).GetChildrenMutable()[i] =
          std::make_unique<BoundConstantExpression>(*value);
      }
    }
  }
  if (composition) {
    return composition->Export(restored ? *restored : expression,
                               LogicalPlanSQLExportHelpers::PlanExpressionPath(
                                 path, expression_ordinal));
  }
  return BoundExpressionSQLExporter::ExportAtPath(
    restored ? *restored : expression, expression_context,
    LogicalPlanSQLExportHelpers::PlanExpressionPath(path, expression_ordinal));
}

std::unique_ptr<SelectNode> LogicalPlanSQLExportContext::ForwardFields(
  const LogicalPlanSQLExportedChild& child,
  const std::vector<LogicalPlanSQLExportField>& fields,
  optional_ptr<const SelectNode> plain) {
  auto select = std::make_unique<SelectNode>();
  for (auto& field : fields) {
    bool found = false;
    for (idx_t i = 0; i < child.relation.fields.size(); i++) {
      if (field.source_binding != child.relation.fields[i].source_binding) {
        continue;
      }
      auto expression = plain
                          ? plain->select_list[i]->Copy()
                          : LogicalPlanSQLExportHelpers::ChildColumn(child, i);
      expression->SetAlias(LogicalPlanSQLExportHelpers::FieldIdentifier(
        select->select_list.size()));
      select->select_list.push_back(std::move(expression));
      found = true;
      break;
    }
    D_ASSERT(found);
    (void)found;
  }
  return select;
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
LogicalOperator::ToSQL(LogicalPlanSQLExportContext&,
                       const LogicalPlanVerificationPath& path) {
  D_ASSERT(type != LogicalOperatorType::LOGICAL_INVALID);
  return LogicalPlanSQLExportResult::Failure({UnsupportedOperator(path, type)});
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
LogicalPlanSQLExporter::Export(ClientContext& context, LogicalOperator& root,
                               const LogicalPlanSQLExportOptions& options) {
  auto verification = LogicalPlanVerifier::VerifyAlways(root);
  if (verification.HasError()) {
    return LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>::Failure(
      verification);
  }
  LogicalPlanSQLExportContext state(context);
  auto result = state.Export(root, LogicalPlanVerificationPath());
  if (!options.output_names) {
    return result;
  }
  return ApplyOutputNames(std::move(result), *options.output_names);
}

}  // namespace duckdb
