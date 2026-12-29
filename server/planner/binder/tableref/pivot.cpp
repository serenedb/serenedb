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

#include "server/parser/tableref/pivot.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/value_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/type_constructor.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"
#include "server/parser/tableref/column_data.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/binder/statement/label_command.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/expression_binder/where.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/pivot.hpp"
#include "server/planner/routine.hpp"
#include "server/planner/subquery/recursive_dependent_join_planner.hpp"
#include "server/planner/table_binding.hpp"
#include "server/planner/tableref/pivot.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

using PivotValues = std::vector<PivotValueElement>;

static constexpr std::string_view PIVOT_ROWS = "__internal_pivot_rows";
static constexpr std::string_view PIVOT_VALUE = "__internal_pivot_value";
static constexpr std::string_view PIVOT_POSITION = "__internal_pivot_position";

static std::string TextOf(ClientContext& context, const Value& value) {
  return value.IsNull()
           ? "NULL"
           : StringValue::Get(value.CastAs(context, LogicalType::VARCHAR));
}

static Identifier LabelOf(const ParsedExpression& aggregate) {
  if (!aggregate.GetAlias().empty()) {
    return aggregate.GetAlias();
  }
  std::vector<std::pair<std::string, std::string>> unquoted;
  ParsedExpressionIterator::VisitExpressionClass(
    aggregate, ExpressionClass::COLUMN_REF, [&](const ParsedExpression& child) {
      for (const std::string_view name :
           downCast<ColumnRefExpression>(child).ColumnNames()) {
        const auto lower = absl::AsciiStrToLower(name);
        if (SQLIdentifier::ToString(lower) == lower) {
          unquoted.emplace_back(SQLQuotedIdentifier::ToString(name), name);
        }
      }
    });
  return Identifier(absl::StrReplaceAll(aggregate.ToString(), unquoted));
}

static std::string NameOfPivot(ClientContext& context,
                               const PivotColumnEntry& entry) {
  std::string name = entry.alias.GetIdentifierName();
  if (!name.empty()) {
    return name;
  }
  for (const auto& value : entry.values) {
    absl::StrAppend(&name, name.empty() ? "" : "_", TextOf(context, value));
  }
  return name;
}

static void CombinePivots(std::span<const PivotValues> columns,
                          const PivotValueElement& chosen,
                          PivotValues& result) {
  for (const auto& entry : columns.front()) {
    PivotValueElement combined = chosen;
    absl::c_copy(entry.values, std::back_inserter(combined.values));
    absl::StrAppend(&combined.name, chosen.name.empty() ? "" : "_", entry.name);
    if (combined.name.empty()) {
      combined.name = "''";
    }
    if (columns.size() == 1) {
      result.push_back(std::move(combined));
    } else {
      CombinePivots(columns.subspan(1), combined, result);
    }
  }
}

static Identifier NameInSource(BindContext& source, const Identifier& written,
                               QueryLocation location) {
  if (source.Knows(written)) {
    return written;
  }
  auto name = source.OtherSpelling({.name = written}, location);
  return name.empty() ? written : name;
}

static Identifier NameInSource(BindContext& source,
                               const ColumnRefExpression& column) {
  return NameInSource(source, column.GetColumnName(),
                      column.GetQueryLocation());
}

static void ExtractPivotExpressions(BindContext& source,
                                    ParsedExpression& root_expr,
                                    identifier_set_t& handled_columns,
                                    optional_ptr<DummyBinding> macro_binding) {
  ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
    root_expr, [&](const ColumnRefExpression& child_colref) {
      if (child_colref.MacroParameter().IsValid() &&
          (child_colref.IsQualified() ||
           !source.Knows(child_colref.GetColumnName()))) {
        return;
      }
      if (child_colref.IsQualified()) {
        if (child_colref.ColumnNames()[0].StartsWith(
              DummyBinding::DUMMY_NAME) &&
            macro_binding &&
            macro_binding->FindParameter(
              child_colref, child_colref.ColumnNames().size() - 1)) {
          throw irs::ParameterNotResolved{};
        }
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG("PIVOT expression cannot contain qualified columns"),
          CURSOR_POS(child_colref));
      }
      handled_columns.insert(NameInSource(source, child_colref));
    });
}

template<typename Visit>
static void VisitPivotAggregates(Binder& binder,
                                 std::unique_ptr<ParsedExpression>& expr,
                                 const Visit& visit) {
  if (expr->GetExpressionType() == ExpressionType::FUNCTION) {
    auto& function = downCast<FunctionExpression>(*expr);
    const auto found = binder.FindFunctions(function);
    if (!found) {
      binder.GetLookup().GetFunctions(
        {.name = function.GetQualifiedName(),
         .location = function.GetQueryLocation()},
        WrittenArguments{function.GetArguments()});
    }
    if (found.function &&
        found.function->header.kind == sdb::catalog::Kind::Aggregate) {
      visit(expr);
      return;
    }
  }
  if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("Columns can only be referenced within the "
                            "aggregate of a PIVOT expression"),
                    CURSOR_POS(*expr));
  }
  ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<ParsedExpression>& child) {
      VisitPivotAggregates(binder, child, visit);
    });
}

static void ExtractPivotAggregateExpression(
  Binder& binder, std::unique_ptr<ParsedExpression>& expr,
  std::vector<std::reference_wrapper<FunctionExpression>>& aggregates) {
  VisitPivotAggregates(
    binder, expr, [&](std::unique_ptr<ParsedExpression>& aggregate) {
      aggregates.push_back(downCast<FunctionExpression>(*aggregate));
    });
}

static void ReplacePivotAggregateExpression(
  Binder& binder, std::unique_ptr<ParsedExpression>& expr,
  std::unique_ptr<ParsedExpression>& replacement_expr) {
  VisitPivotAggregates(
    binder, expr, [&](std::unique_ptr<ParsedExpression>& aggregate) {
      if (replacement_expr->GetExpressionType() != ExpressionType::COLUMN_REF) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Pivot expression can only have one aggregate"),
                        CURSOR_POS(aggregate->GetQueryLocation()));
      }
      std::swap(aggregate, replacement_expr);
    });
}

static void SelectGroup(SelectNode& query, const Identifier& column) {
  query.groups.group_expressions.push_back(
    std::make_unique<ColumnRefExpression>(column));
  query.select_list.push_back(std::make_unique<ColumnRefExpression>(column));
}

static std::vector<Identifier> ColumnsIn(
  std::span<const std::unique_ptr<ParsedExpression>> star) {
  std::vector<Identifier> names;
  names.reserve(star.size());
  for (const auto& item : star) {
    const auto column = Binder::GetResolvedColumnExpression(*item);
    if (!column) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unexpected child of pivot source - not a ColumnRef"));
    }
    names.push_back(downCast<ColumnRefExpression>(*column).GetColumnName());
  }
  return names;
}

static std::unique_ptr<SelectNode> GroupedRows(
  PivotRef& ref, std::span<const Identifier> groups) {
  auto rows = std::make_unique<SelectNode>();
  rows->from_table = std::move(ref.source);
  for (const auto& group : groups) {
    SelectGroup(*rows, group);
  }
  return rows;
}

static std::unique_ptr<ParsedExpression> HasPivotValue(
  Binder& binder, const PivotRef& ref, const std::vector<Value>& values,
  idx_t value_count) {
  if (values.size() != value_count) {
    return ConstantExpression::Boolean(false);
  }
  std::unique_ptr<ParsedExpression> filter;
  auto value = values.begin();
  for (auto& pivot_column : ref.pivots) {
    for (auto& pivot_expr : pivot_column.pivot_expressions) {
      auto comparison = std::make_unique<ComparisonExpression>(
        ExpressionType::COMPARE_NOT_DISTINCT_FROM, pivot_expr->Copy(),
        binder.KeepBound(std::make_unique<BoundConstantExpression>(*value++)));
      filter = ConjunctionExpression::Conjoin(std::move(filter),
                                              std::move(comparison));
    }
  }
  return filter;
}

static std::unique_ptr<SelectNode> PivotFilteredAggregate(
  Binder& binder, PivotRef& ref, std::span<const Identifier> groups,
  const PivotValues& pivot_values, idx_t value_count) {
  auto subquery = GroupedRows(ref, groups);

  // push the filtered aggregates
  for (auto& pivot_value : pivot_values) {
    auto filter = HasPivotValue(binder, ref, pivot_value.values, value_count);
    for (auto& aggregate : ref.aggregates) {
      auto copied_aggr = aggregate->Copy();

      std::vector<std::reference_wrapper<FunctionExpression>> aggregates;
      ExtractPivotAggregateExpression(binder, copied_aggr, aggregates);
      D_ASSERT(aggregates.size() == 1);

      auto& aggregate_filter = aggregates[0].get().FilterMutable();
      aggregate_filter = ConjunctionExpression::Conjoin(
        std::move(aggregate_filter), aggregate == ref.aggregates.back()
                                       ? std::move(filter)
                                       : filter->Copy());
      // if there are multiple aggregates specified we add the name of the
      // aggregate as well
      auto name = ref.aggregates.size() > 1 || !aggregate->GetAlias().empty()
                    ? absl::StrCat(pivot_value.name, "_",
                                   LabelOf(*aggregate).GetIdentifierName())
                    : pivot_value.name;
      copied_aggr->SetAlias(Identifier(std::move(name)));
      subquery->select_list.push_back(std::move(copied_aggr));
    }
  }
  return subquery;
}

struct PivotBindState {
  std::vector<Identifier> internal_group_names;
  std::vector<Identifier> group_names;
  std::vector<Identifier> aggregate_names;
  std::vector<Identifier> internal_aggregate_names;
};

static std::unique_ptr<SelectNode> PivotInitialAggregate(
  Binder& binder, PivotBindState& bind_state, PivotRef& ref,
  std::span<const Identifier> groups) {
  auto subquery_stage1 = GroupedRows(ref, groups);

  idx_t group_count = 0;
  for (auto& expr : subquery_stage1->select_list) {
    bind_state.group_names.push_back(expr->GetName());
    if (expr->GetAlias().empty()) {
      expr->SetAlias(
        Identifier(absl::StrCat("__internal_pivot_group", ++group_count)));
    }
    bind_state.internal_group_names.emplace_back(expr->GetAlias());
  }
  // group by all of the pivot values
  idx_t pivot_count = 0;
  for (auto& pivot_column : ref.pivots) {
    for (auto& pivot_expr : pivot_column.pivot_expressions) {
      const Identifier pivot_alias(
        absl::StrCat("__internal_pivot_ref", ++pivot_count));
      pivot_expr->SetAlias(pivot_alias);
      subquery_stage1->groups.group_expressions.push_back(
        std::make_unique<ColumnRefExpression>(pivot_alias));
      subquery_stage1->select_list.push_back(std::move(pivot_expr));
      pivot_expr = std::make_unique<ColumnRefExpression>(pivot_alias);
    }
  }
  idx_t aggregate_count = 0;
  // finally add the aggregates
  for (auto& aggregate : ref.aggregates) {
    auto aggregate_alias =
      absl::StrCat("__internal_pivot_aggregate", ++aggregate_count);
    auto aggr_name =
      ref.aggregates.size() > 1 ? LabelOf(*aggregate) : aggregate->GetAlias();
    if (!aggr_name.empty()) {
      aggr_name = Identifier(absl::StrCat("_", aggr_name.GetIdentifierName()));
    }

    std::unique_ptr<ParsedExpression> aggregate_ref;
    aggregate_ref =
      std::make_unique<ColumnRefExpression>(Identifier(aggregate_alias));
    ReplacePivotAggregateExpression(binder, aggregate, aggregate_ref);

    bind_state.aggregate_names.emplace_back(std::move(aggr_name));
    bind_state.internal_aggregate_names.push_back(Identifier(aggregate_alias));
    aggregate_ref->SetAlias(Identifier(std::move(aggregate_alias)));
    subquery_stage1->select_list.push_back(std::move(aggregate_ref));
  }
  return subquery_stage1;
}

static std::unique_ptr<TableRef> PivotTable(
  std::span<const LogicalType> value_types, const PivotValues& pivot_values) {
  std::vector<LogicalType> types{value_types.begin(), value_types.end()};
  std::vector<Identifier> names;
  names.reserve(types.size() + 1);
  for (idx_t i = 0; i < types.size(); i++) {
    names.emplace_back(absl::StrCat(PIVOT_VALUE, i + 1));
  }
  types.push_back(LogicalType::INTEGER);
  names.emplace_back(PIVOT_POSITION);

  auto& allocator = Allocator::DefaultAllocator();
  auto table = std::make_unique<ColumnDataCollection>(allocator, types);
  DataChunk chunk;
  chunk.Initialize(allocator, types);
  for (idx_t position = 0; position < pivot_values.size(); position++) {
    auto& values = pivot_values[position].values;
    if (values.size() != value_types.size()) {
      continue;
    }
    const auto row = chunk.size();
    for (idx_t i = 0; i < values.size(); i++) {
      chunk.data[i].SetValue(row, values[i]);
    }
    chunk.data[values.size()].SetValue(
      row, Value::INTEGER(NumericCast<int32_t>(position)));
    chunk.SetCardinalityUnsafe(row + 1);
    if (chunk.size() == STANDARD_VECTOR_SIZE) {
      table->Append(chunk);
      chunk.Reset();
    }
  }
  if (chunk.size() != 0) {
    table->Append(chunk);
  }
  auto values =
    std::make_unique<ColumnDataRef>(std::move(table), std::move(names));
  values->alias = Identifier(PIVOT_VALUE);
  return values;
}

static std::unique_ptr<SelectNode> PivotListAggregate(
  PivotBindState& bind_state, PivotRef& ref,
  std::unique_ptr<SelectNode> subquery_stage1,
  std::unique_ptr<TableRef> pivot_table) {
  auto subquery_stage2 = std::make_unique<SelectNode>();
  // wrap the subquery of stage 1
  auto subquery_select = std::make_unique<SelectStatement>();
  subquery_select->node = std::move(subquery_stage1);
  auto subquery_ref = std::make_unique<SubqueryRef>(std::move(subquery_select));

  // add all of the groups
  for (const auto& group : bind_state.internal_group_names) {
    SelectGroup(*subquery_stage2, group);
  }

  // construct the list aggregates
  for (idx_t aggr = 0; aggr < bind_state.internal_aggregate_names.size();
       aggr++) {
    auto colref = std::make_unique<ColumnRefExpression>(
      bind_state.internal_aggregate_names[aggr]);
    std::vector<std::unique_ptr<ParsedExpression>> list_children;
    list_children.push_back(std::move(colref));
    auto aggregate = FunctionExpression::Builtin(
      "list", std::move(list_children), sdb::catalog::Kind::Aggregate);
    aggregate->SetAlias(bind_state.internal_aggregate_names[aggr]);
    subquery_stage2->select_list.push_back(std::move(aggregate));
  }
  // construct the pivot list
  std::vector<std::unique_ptr<ParsedExpression>> list_children;
  list_children.push_back(
    std::make_unique<ColumnRefExpression>(Identifier(PIVOT_POSITION)));
  auto aggregate = FunctionExpression::Builtin("list", std::move(list_children),
                                               sdb::catalog::Kind::Aggregate);
  aggregate->SetAlias(Identifier(PIVOT_POSITION));
  subquery_stage2->select_list.push_back(std::move(aggregate));

  auto join = std::make_unique<JoinRef>();
  join->type = JoinType::LEFT;
  join->left = std::move(subquery_ref);
  join->right = std::move(pivot_table);
  idx_t pivot_count = 0;
  for (auto& pivot : ref.pivots) {
    for (auto& pivot_expr : pivot.pivot_expressions) {
      auto value = std::make_unique<ColumnRefExpression>(
        Identifier(absl::StrCat(PIVOT_VALUE, ++pivot_count)));
      auto comparison = std::make_unique<ComparisonExpression>(
        ExpressionType::COMPARE_NOT_DISTINCT_FROM, std::move(pivot_expr),
        std::move(value));
      join->condition = ConjunctionExpression::Conjoin(
        std::move(join->condition), std::move(comparison));
    }
  }
  subquery_stage2->from_table = std::move(join);
  return subquery_stage2;
}

void ReplacePivotColumnRef(ParsedExpression& root_expr,
                           const Identifier& name) {
  ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
    root_expr, [&](ColumnRefExpression& colref) {
      colref.ColumnNamesMutable()[0] = name;
    });
}

namespace {

std::vector<Identifier> PivotColumnNames(const PivotRef& ref) {
  std::vector<Identifier> names;
  names.reserve(ref.bound_group_names.size() +
                ref.bound_pivot_values.size() *
                  ref.bound_aggregate_names.size());
  names.insert(names.end(), ref.bound_group_names.begin(),
               ref.bound_group_names.end());
  for (const auto& pivot_value : ref.bound_pivot_values) {
    for (const auto& aggr_name : ref.bound_aggregate_names) {
      names.emplace_back(
        absl::StrCat(pivot_value.name, aggr_name.GetIdentifierName()));
    }
  }
  QueryResult::DeduplicateColumns(names);
  return names;
}

}  // namespace

static std::unique_ptr<SelectNode> PivotFinalOperator(
  PivotBindState& bind_state, PivotRef& ref,
  std::unique_ptr<SelectNode> subquery,
  std::vector<PivotValueElement> pivot_values) {
  auto final_pivot_operator = std::make_unique<SelectNode>();
  // wrap the subquery of stage 1
  auto subquery_select = std::make_unique<SelectStatement>();
  subquery_select->node = std::move(subquery);
  auto subquery_ref = std::make_unique<SubqueryRef>(std::move(subquery_select));

  auto bound_pivot = std::make_unique<PivotRef>();
  bound_pivot->bound_pivot_values = std::move(pivot_values);
  bound_pivot->bound_group_names = std::move(bind_state.group_names);
  bound_pivot->bound_aggregate_names = std::move(bind_state.aggregate_names);
  bound_pivot->source = std::move(subquery_ref);

  for (auto& group_name : bound_pivot->bound_group_names) {
    final_pivot_operator->select_list.push_back(
      std::make_unique<ColumnRefExpression>(group_name));
  }
  auto names = PivotColumnNames(*bound_pivot);
  idx_t aggr_name_idx = bound_pivot->bound_group_names.size();
  for (idx_t pivot_idx = 0; pivot_idx < bound_pivot->bound_pivot_values.size();
       pivot_idx++) {
    for (idx_t aggr_idx = 0; aggr_idx < ref.aggregates.size(); aggr_idx++) {
      auto aggr = ref.aggregates[aggr_idx]->Copy();
      auto& pivot_aggr_name = names[aggr_name_idx++];
      // replace column ref with name
      ReplacePivotColumnRef(*aggr, pivot_aggr_name);
      aggr->SetAlias(pivot_aggr_name);

      final_pivot_operator->select_list.push_back(std::move(aggr));
    }
  }

  final_pivot_operator->from_table = std::move(bound_pivot);
  return final_pivot_operator;
}

void ExtractPivotAggregates(
  BoundStatement& node, std::vector<std::unique_ptr<Expression>>& aggregates) {
  std::reference_wrapper<LogicalOperator> op(*node.plan);
  bool found_first_aggregate = false;
  while (true) {
    if (op.get().type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      if (found_first_aggregate) {
        break;
      }
      found_first_aggregate = true;
    }
    if (op.get().children.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Pivot - expected an aggregate"));
    }
    op = *op.get().children[0];
  }
  auto& aggr_op = downCast<LogicalAggregate>(op.get());
  for (auto& aggr : aggr_op.expressions) {
    if (aggr->GetAlias() == "__collated_group") {
      continue;
    }
    aggregates.push_back(aggr->Copy());
  }
}

BoundStatement Binder::BindBoundPivot(PivotRef& ref) {
  // bind the child table in a child binder
  BoundPivotRef result;
  result.bind_index = GenerateTableIndex();
  result.child_binder = Binder::CreateBinder(context, this);
  result.child = result.child_binder->Bind(*ref.source);
  if (!result.child_binder->correlated_columns.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("PIVOT is not supported in correlated subqueries yet"));
  }

  auto& aggregates = result.bound_pivot.aggregates;
  ExtractPivotAggregates(result.child, aggregates);

  if (aggregates.size() < ref.bound_aggregate_names.size()) {
    std::vector<std::string> unique_names;
    identifier_set_t seen;
    for (auto& name : ref.bound_aggregate_names) {
      if (seen.find(name) == seen.end()) {
        unique_names.push_back(name.GetIdentifierName());
        seen.insert(name);
      }
    }

    if (unique_names.size() != aggregates.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Pivot aggregate mismatch: ", unique_names.size(),
                " unique names, ", aggregates.size(), " aggregates"));
    }

    identifier_map_t<idx_t> name_to_position;
    for (idx_t i = 0; i < unique_names.size(); i++) {
      name_to_position[Identifier(unique_names[i])] = i;
    }

    std::vector<std::unique_ptr<Expression>> expanded_aggs;
    for (auto& expected_name : ref.bound_aggregate_names) {
      idx_t position = name_to_position[expected_name];
      expanded_aggs.push_back(aggregates[position]->Copy());
    }

    result.bound_pivot.aggregates = std::move(expanded_aggs);
  }

  if (aggregates.size() != ref.bound_aggregate_names.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Pivot aggregate count mismatch (expected ",
                            ref.bound_aggregate_names.size(), ", found ",
                            aggregates.size(), ")"));
  }

  std::vector<Identifier> child_names;
  std::vector<LogicalType> child_types;
  result.child_binder->bind_context.GetTypesAndNames(child_names, child_types);

  auto names = PivotColumnNames(ref);
  std::vector<LogicalType> types;
  types.reserve(names.size());
  // emit the groups
  for (idx_t i = 0; i < ref.bound_group_names.size(); i++) {
    types.push_back(child_types[i]);
  }
  // emit the pivot columns
  for (idx_t i = 0; i < ref.bound_pivot_values.size(); i++) {
    for (auto& aggr : aggregates) {
      types.push_back(aggr->GetReturnType());
    }
  }
  result.bound_pivot.group_count = ref.bound_group_names.size();
  result.bound_pivot.types = types;
  Identifier subquery_alias =
    ref.alias.empty() ? Identifier("__unnamed_pivot") : ref.alias;
  bind_context.AddGenericBinding(result.bind_index, subquery_alias, names,
                                 types);
  const auto& grouped =
    *result.child_binder->bind_context.GetBindingsList().front();
  auto& sources = bind_context.GetBindingsList().back()->sources;
  for (idx_t i = 0; i < ref.bound_group_names.size(); i++) {
    sources.push_back(grouped.SourceOf(i));
  }

  MoveCorrelatedExpressions(*result.child_binder);

  BoundStatement result_statement;
  result_statement.plan = std::make_unique<LogicalPivot>(
    result.bind_index, std::move(result.child.plan),
    std::move(result.bound_pivot));
  return result_statement;
}

static void BindPivotConstantInList(std::unique_ptr<ParsedExpression>& expr,
                                    std::vector<Value>& values,
                                    Binder& binder) {
  if (binder.macro_binding) {
    ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
      *expr, [](const ColumnRefExpression& column) {
        if (column.MacroParameter().IsValid()) {
          throw irs::ParameterNotResolved{};
        }
      });
  }
  ConstantBinder const_binder(binder, binder.context, "PIVOT IN list");
  auto bound_expr = const_binder.Bind(expr);
  if (!bound_expr->IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("PIVOT IN list must contain constant expressions"),
                    CURSOR_POS(*expr));
  }
  auto folded_value =
    ExpressionExecutor::EvaluateScalar(binder.context, *bound_expr);
  values.push_back(folded_value);
}

static bool TryExtractUnpivotList(
  const ParsedExpression& expr,
  std::vector<std::unique_ptr<ParsedExpression>>& columns) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::COLUMN_REF: {
      if (downCast<ColumnRefExpression>(expr).IsQualified()) {
        return false;
      }
      auto& column = columns.emplace_back(expr.Copy());
      column->SetAlias(Identifier());
      return true;
    }
    case ExpressionType::VALUE_CONSTANT: {
      Identifier name(
        downCast<ConstantExpression>(expr).GetLiteral().ToValue().ToString());
      if (name.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("UNPIVOT - empty column name not supported"),
                        CURSOR_POS(expr));
      }
      columns.push_back(std::make_unique<ColumnRefExpression>(std::move(name)));
      return true;
    }
    case ExpressionType::FUNCTION: {
      auto& function = downCast<FunctionExpression>(expr);
      return function.FunctionName() == "row" &&
             !function.GetArguments().empty() &&
             absl::c_all_of(
               function.GetArguments(), [&](const FunctionArgument& child) {
                 return TryExtractUnpivotList(child.GetExpression(), columns);
               });
    }
    default:
      return false;
  }
}

static void BindPivotInList(std::unique_ptr<ParsedExpression>& expr,
                            std::vector<Value>& values, Binder& binder) {
  switch (expr->GetExpressionType()) {
    case ExpressionType::COLUMN_REF: {
      auto& colref = downCast<ColumnRefExpression>(*expr);
      if (colref.MacroParameter().IsValid()) {
        BindPivotConstantInList(expr, values, binder);
        break;
      }
      if (colref.IsQualified()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG("PIVOT IN list cannot contain qualified column references"),
          CURSOR_POS(*expr));
      }
      values.emplace_back(colref.GetColumnName());
    } break;
    case ExpressionType::FUNCTION: {
      auto& function = downCast<FunctionExpression>(*expr);
      if (function.FunctionName() == "row") {
        for (auto& child : function.GetArgumentsMutable()) {
          BindPivotInList(child.GetExpressionMutable(), values, binder);
        }
      } else {
        BindPivotConstantInList(expr, values, binder);
      }
    } break;
    default: {
      BindPivotConstantInList(expr, values, binder);
    } break;
  }
}

std::vector<PivotColumnEntry> Binder::ValuesOfEnum(const PivotRef& ref,
                                                   idx_t pivot) {
  const auto& name = ref.pivots[pivot].pivot_enum;
  const auto type = TypeOf(GetObject(sdb::catalog::NameSet::Types, name, {},
                                     ref.query_location, true));
  if (type.id() != LogicalTypeId::ENUM) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("Pivot must reference an ENUM type: \"", name,
                            "\" is of type \"", type.ToString(), "\""),
                    CURSOR_POS(ref.query_location));
  }
  if (!type.IsComplete()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("ENUM type is incomplete"),
                    CURSOR_POS(ref.query_location));
  }
  const auto list = [&] {
    std::vector<PivotColumnEntry> entries;
    const auto count = EnumType::GetSize(type);
    entries.reserve(count);
    for (idx_t i = 0; i < count; ++i) {
      auto& entry = entries.emplace_back();
      entry.alias = Identifier{EnumType::GetString(type, i).AsView()};
      entry.values.emplace_back(entry.alias.GetIdentifierName());
    }
    return entries;
  };
  if (auto recorder = GetRecorder(); recorder && ref.node != 0) {
    recorder->EnumValues(ref.node, pivot, list());
  }
  return list();
}

namespace {

class PivotLabels final : public LabelCommand {
 public:
  explicit PivotLabels(std::vector<Value>& values) : _values{values} {}

  std::string_view Name() const noexcept final { return "PIVOT"; }

  void Run(ClientContext&, GlobalSinkState* taken) const final {
    const auto labels = LabelsOf(*taken);
    _values.reserve(labels.size());
    for (const auto label : labels) {
      _values.emplace_back(label);
    }
  }

 private:
  std::vector<Value>& _values;
};

std::vector<PivotColumnEntry> EntriesOf(std::vector<Value> values) {
  std::vector<PivotColumnEntry> entries;
  entries.reserve(values.size());
  for (auto& value : values) {
    entries.emplace_back().values.push_back(std::move(value));
  }
  return entries;
}

}  // namespace

static void RequireUncorrelated(const Binder& binder) {
  if (!binder.correlated_columns.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("PIVOT is not supported in correlated subqueries yet"));
  }
}

std::vector<PivotColumnEntry> Binder::ValuesOfQuery(QueryNode& query) {
  const auto child_binder = CreateBinder(context, this);
  auto values = child_binder->BindNode(query);
  RequireUncorrelated(*child_binder);
  if (values.types.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("subquery has too many columns"));
  }
  RecursiveDependentJoinPlanner::Plan(*child_binder, values.plan);
  DependOnRows(*values.plan);
  return EntriesOf(
    ReadNow([&] {
      PlanningRead read;
      auto labels = CastLogicalOperatorToTypes(
        values.types, {LogicalType::VARCHAR}, std::move(values.plan));
      labels = child_binder->WithOpenCTEs(std::move(labels));
      sdb::ConnectionContext::Get(context).RunBound(
        *child_binder, PlanCommand(std::make_unique<PivotLabels>(read.values),
                                   std::move(labels)));
      return read;
    }).values);
}

std::vector<PivotColumnEntry> Binder::ValuesInRows(
  BoundStatement& rows, const std::vector<Identifier>& names,
  const ParsedExpression& value) {
  BoundStatement again{
    .plan = ReadAgain(rows, false), .types = rows.types, .names = rows.names};
  DependOnRows(*rows.plan);
  const auto table = CreateBinder(context, this);
  table->bind_context.AddGenericBinding(
    again.plan->GetRootIndex(), Identifier(PIVOT_ROWS), names, again.types);

  SelectNode select;
  select.from_table =
    std::make_unique<BoundRefWrapper>(std::move(again), table);
  select.select_list.push_back(value.Copy());
  select.where_clause = std::make_unique<OperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, value.Copy());
  select.groups.group_expressions.push_back(value.Copy());
  auto order = std::make_unique<OrderModifier>();
  order->orders.emplace_back(
    OrderType::ASCENDING, OrderByNullType::ORDER_DEFAULT,
    std::make_unique<CastExpression>(LogicalType::VARCHAR, value.Copy()));
  select.modifiers.push_back(std::move(order));

  const auto child_binder = CreateBinder(context, this);
  auto query = child_binder->BindNode(select);
  return EntriesOf(ReadNow([&] {
                     PlanningRead read;
                     query.plan =
                       child_binder->WithOpenCTEs(std::move(query.plan));
                     const auto found =
                       sdb::ConnectionContext::Get(context)
                         .RunBound(*child_binder, std::move(query))
                         ->TakeCollection();
                     read.values.reserve(found->Count());
                     for (auto& chunk : found->Chunks()) {
                       for (idx_t i = 0; i < chunk.size(); i++) {
                         read.values.push_back(chunk.GetValue(0, i));
                       }
                     }
                     return read;
                   }).values);
}

static std::optional<Value> ValueOfType(ClientContext& context,
                                        const Value& value,
                                        const LogicalType& type) {
  auto typed = value.TryCastAs(context, type);
  if (!typed || value.IsNull() || type.id() == LogicalTypeId::VARCHAR ||
      value.type().id() == LogicalTypeId::VARCHAR) {
    return typed;
  }
  const auto back = typed->TryCastAs(context, value.type());
  return back && Value::NotDistinctFrom(*back, value) ? std::move(typed)
                                                      : std::nullopt;
}

static PivotValues NamedValues(ClientContext& context, const PivotRef& ref,
                               const PivotColumn& column,
                               std::span<const LogicalType> types) {
  PivotValues result;
  result.reserve(column.entries.size());
  value_set_t seen;
  for (const auto& entry : column.entries) {
    auto& pivot_value = result.emplace_back();
    pivot_value.name = NameOfPivot(context, entry);
    auto& values = pivot_value.values;
    values.reserve(types.size());
    for (idx_t i = 0; i < types.size(); i++) {
      if (auto value = ValueOfType(context, entry.values[i], types[i])) {
        values.push_back(std::move(*value));
      }
    }
    if (values.size() != types.size()) {
      continue;
    }
    const auto value =
      values.size() == 1 ? values.front() : Value::TUPLE(values);
    if (!seen.insert(value).second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("The value \"", TextOf(context, value),
                "\" was specified multiple times in the IN clause"),
        CURSOR_POS(ref));
    }
  }
  return result;
}

void Binder::NoteNames(std::span<const Identifier> names) {
  for (const auto& name : names) {
    for (const auto& binding : bind_context.GetMatchingBindings(name)) {
      NoteRead(binding, binding.get().GetBindingIndex(name));
    }
  }
}

namespace {

using PivotExpressions =
  std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>>;

struct PivotRows {
  BoundStatement statement;
  std::vector<Identifier> names;
  std::shared_ptr<Binder> table;
};

}  // namespace

static bool HasStar(const std::unique_ptr<ParsedExpression>& aggregate) {
  bool found = false;
  ParsedExpressionIterator::VisitExpressionClass(
    *aggregate, ExpressionClass::STAR,
    [&](const ParsedExpression&) { found = true; });
  return found;
}

static PivotRows BindPivotRows(Binder& binder, PivotRef& ref,
                               std::span<const Identifier> star,
                               const identifier_set_t& aggregated,
                               std::vector<Identifier>& groups,
                               const PivotExpressions& computed) {
  SelectNode select;
  select.from_table = std::move(ref.source);
  identifier_map_t<idx_t> positions;
  const auto add = [&](const Identifier& name) {
    const auto [known, is_new] = positions.try_emplace(name, positions.size());
    if (is_new) {
      select.select_list.push_back(std::make_unique<ColumnRefExpression>(name));
    }
    return known->second;
  };
  if (absl::c_any_of(ref.aggregates, HasStar)) {
    absl::c_for_each(star, add);
  }
  absl::c_for_each(aggregated, add);
  std::vector<idx_t> group_positions;
  group_positions.reserve(groups.size());
  absl::c_transform(groups, std::back_inserter(group_positions), add);
  for (idx_t i = 0; i < computed.size(); i++) {
    auto& expression = computed[i].get();
    expression->SetAlias(
      Identifier(absl::StrCat(kHiddenColumn, PIVOT_VALUE, i + 1)));
    select.select_list.push_back(std::move(expression));
  }

  const auto query = Binder::CreateBinder(binder.context, &binder);
  PivotRows rows{.statement = query->Bind(static_cast<QueryNode&>(select)),
                 .table = Binder::CreateBinder(binder.context, &binder)};
  RequireUncorrelated(*query);
  auto& binding = rows.table->bind_context.AddSubquery(
    rows.statement.plan->GetRootIndex(), Identifier(PIVOT_ROWS), {},
    rows.statement);
  rows.names = binding.GetColumnNames();
  for (idx_t i = 0; i < groups.size(); i++) {
    groups[i] = rows.names[group_positions[i]];
  }
  for (idx_t i = 0; i < computed.size(); i++) {
    computed[i].get() =
      std::make_unique<ColumnRefExpression>(rows.names[positions.size() + i]);
  }
  return rows;
}

std::unique_ptr<SelectNode> Binder::BindPivot(
  std::shared_ptr<Binder> source, PivotRef& ref,
  std::vector<std::unique_ptr<ParsedExpression>> all_columns) {
  auto& tables = source->bind_context;
  std::vector<std::reference_wrapper<FunctionExpression>> pivot_aggregates;
  // parse the aggregate, and extract the referenced columns from the aggregate
  for (auto& aggr : ref.aggregates) {
    if (aggr->HasSubquery()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Pivot expression cannot contain subqueries"),
                      CURSOR_POS(*aggr));
    }
    if (aggr->IsWindow()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("Pivot expression cannot contain window functions"),
        CURSOR_POS(*aggr));
    }
    idx_t aggregate_count = pivot_aggregates.size();
    ExtractPivotAggregateExpression(*this, aggr, pivot_aggregates);
    if (pivot_aggregates.size() != aggregate_count + 1) {
      if (pivot_aggregates.size() == aggregate_count) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("Pivot expression must contain exactly one "
                                "aggregate, but no aggregates were found"),
                        CURSOR_POS(*aggr));
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("Pivot expression must contain exactly one aggregate, but ",
                pivot_aggregates.size() - aggregate_count, " were found"),
        CURSOR_POS(*aggr));
    }
  }
  // process the in-lists
  for (idx_t pivot_idx = 0; pivot_idx < ref.pivots.size(); pivot_idx++) {
    auto& pivot_column = ref.pivots[pivot_idx];
    D_ASSERT(pivot_column.unpivot_names.empty());
    if (!pivot_column.pivot_enum.empty()) {
      pivot_column.entries = ValuesOfEnum(ref, pivot_idx);
    } else if (pivot_column.subquery) {
      pivot_column.entries = ValuesOfQuery(*pivot_column.subquery);
    }
    for (auto& pivot_entry : pivot_column.entries) {
      // bind the expressions in the IN list
      if (pivot_entry.values.empty()) {
        if (!pivot_entry.expr) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
            ERR_MSG("PIVOT IN list - expected an expression or value"),
            CURSOR_POS(ref));
        }
        BindPivotInList(pivot_entry.expr, pivot_entry.values, *this);
        // clear the expression after binding, we only need the values from now
        pivot_entry.expr = nullptr;
      }
      const auto expected_size = pivot_column.pivot_expressions.size();
      const auto values_size = pivot_entry.values.size();
      if (values_size != expected_size) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG("PIVOT IN list - inconsistent amount of rows - expected ",
                  expected_size, " but got ", values_size),
          CURSOR_POS(ref));
      }
    }
  }

  identifier_set_t handled_columns;
  for (FunctionExpression& aggregate : pivot_aggregates) {
    ExtractPivotExpressions(tables, aggregate, handled_columns, macro_binding);
  }
  const auto aggregated = handled_columns;
  PivotExpressions computed;
  std::vector<LogicalType> types;
  for (auto& pivot_column : ref.pivots) {
    for (auto& expression : pivot_column.pivot_expressions) {
      ExtractPivotExpressions(tables, *expression, handled_columns,
                              macro_binding);
      auto copy = expression->Copy();
      WhereBinder where{*source, context};
      where.target_type = LogicalType::INVALID;
      where.Bind(copy, &types.emplace_back());
      computed.emplace_back(expression);
    }
  }
  // any columns which are not pivoted/aggregated on are added to the GROUP BY
  // clause
  const auto star = ColumnsIn(all_columns);
  auto groups = ref.groups;
  if (groups.empty()) {
    absl::c_copy_if(star, std::back_inserter(groups),
                    [&](const Identifier& column) {
                      return !handled_columns.contains(column);
                    });
  }

  const auto takes_values = [](const PivotColumn& column) {
    return column.pivot_enum.empty() && !column.subquery &&
           column.entries.empty();
  };
  std::optional<PivotRows> rows;
  if (absl::c_any_of(ref.pivots, takes_values)) {
    if (ref.aggregates.size() > 1) {
      for (auto& aggregate : ref.aggregates) {
        aggregate->SetAlias(LabelOf(*aggregate));
      }
    }
    for (FunctionExpression& aggregate : pivot_aggregates) {
      const auto counted =
        source->TryRewriteQualifiedCountStar(aggregate, nullptr);
      if (!counted) {
        continue;
      }
      aggregate.GetArgumentsMutable() =
        std::move(downCast<FunctionExpression>(*counted).GetArgumentsMutable());
      for (auto& argument : aggregate.GetArgumentsMutable()) {
        computed.emplace_back(argument.GetExpressionMutable());
      }
    }
    rows = BindPivotRows(*this, ref, star, aggregated, groups, computed);
  }
  std::vector<PivotValues> column_values;
  column_values.reserve(ref.pivots.size());
  std::span<const LogicalType> remaining_types{types};
  idx_t total_pivots = 1;
  for (auto& pivot_column : ref.pivots) {
    const auto column_types =
      remaining_types.first(pivot_column.pivot_expressions.size());
    remaining_types = remaining_types.subspan(column_types.size());
    if (takes_values(pivot_column)) {
      pivot_column.entries = ValuesInRows(
        rows->statement, rows->names, *pivot_column.pivot_expressions.front());
    }
    total_pivots *= pivot_column.entries.size();
    column_values.push_back(
      NamedValues(context, ref, pivot_column, column_types));
  }
  if (rows) {
    ref.source = std::make_unique<BoundRefWrapper>(std::move(rows->statement),
                                                   std::move(rows->table));
  }
  auto pivot_limit = Settings::Get<PivotLimitSetting>(context);
  if (total_pivots >= pivot_limit) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Pivot column limit of ", pivot_limit,
              " exceeded. Use SET pivot_limit=X to increase the limit."),
      CURSOR_POS(ref));
  }

  // construct the required pivot values recursively
  PivotValues pivot_values;
  pivot_values.reserve(total_pivots);
  CombinePivots(column_values, {}, pivot_values);

  std::unique_ptr<SelectNode> pivot_node;
  // pivots have three components
  // - the pivots (i.e. future column names)
  // - the groups (i.e. the future row names
  // - the aggregates (i.e. the values of the pivot columns)

  // we have two ways of executing a pivot statement
  // (1) the straightforward manner of filtered aggregates SUM(..) FILTER
  // (pivot_value=X) (2) computing the aggregates once, then using LIST to group
  // the aggregates together with the PIVOT operator
  // -> filtered aggregates are faster when there are FEW pivot values
  // -> LIST is faster when there are MANY pivot values
  // we switch dynamically based on the number of pivots to compute
  auto pivot_filter_threshold =
    Settings::Get<PivotFilterThresholdSetting>(context);
  if (pivot_values.size() <= pivot_filter_threshold) {
    // use a set of filtered aggregates
    pivot_node =
      PivotFilteredAggregate(*this, ref, groups, pivot_values, types.size());
  } else {
    // executing a pivot statement happens in three stages
    // 1) execute the query "SELECT {groups}, {pivots}, {aggregates} FROM
    // {from_clause} GROUP BY {groups}, {pivots} this computes all values that
    // are required in the final result, but not yet in the correct orientation
    // 2) execute the query "SELECT {groups}, LIST({pivots}), LIST({aggregates})
    // FROM [Q1] GROUP BY {groups} this pushes all pivots and aggregates that
    // belong to a specific group together in an aligned manner 3) push a PIVOT
    // operator, that performs the actual pivoting of the values into the
    // different columns

    PivotBindState bind_state;
    // Pivot Stage 1
    // SELECT {groups}, {pivots}, {aggregates} FROM {from_clause} GROUP BY
    // {groups}, {pivots}
    auto subquery_stage1 =
      PivotInitialAggregate(*this, bind_state, ref, groups);

    // Pivot stage 2
    // SELECT {groups}, LIST({position}), LIST({aggregates}) FROM [Q1] LEFT JOIN
    // {pivots} GROUP BY {groups}
    auto subquery_stage2 =
      PivotListAggregate(bind_state, ref, std::move(subquery_stage1),
                         PivotTable(types, pivot_values));

    // Pivot stage 3
    // construct the final pivot operator
    pivot_node = PivotFinalOperator(bind_state, ref, std::move(subquery_stage2),
                                    std::move(pivot_values));
  }
  return pivot_node;
}

struct UnpivotEntry {
  Identifier alias;
  std::vector<Identifier> column_names;
  std::vector<std::unique_ptr<ParsedExpression>> expressions;
};

void Binder::ExtractUnpivotEntries(Binder& child_binder,
                                   PivotColumnEntry& entry,
                                   std::vector<UnpivotEntry>& unpivot_entries) {
  SDB_ASSERT(entry.expr && entry.values.empty());
  std::vector<std::unique_ptr<ParsedExpression>> columns;
  if (TryExtractUnpivotList(*entry.expr, columns)) {
    unpivot_entries.push_back(
      {.alias = entry.alias, .expressions = std::move(columns)});
    return;
  }

  // expand star expressions (if any)
  std::vector<std::unique_ptr<ParsedExpression>> star_columns;
  child_binder.ExpandStarExpression(std::move(entry.expr), star_columns);

  for (auto& expr : star_columns) {
    // create one pivot entry per result column
    UnpivotEntry unpivot_entry;
    if (!expr->GetAlias().empty()) {
      unpivot_entry.alias = Identifier(expr->GetAlias().GetIdentifierName());
    }
    unpivot_entry.expressions.push_back(std::move(expr));
    unpivot_entries.push_back(std::move(unpivot_entry));
  }
}

static void ExtractUnpivotColumns(
  const ParsedExpression& expr,
  std::vector<std::reference_wrapper<const ColumnRefExpression>>& columns) {
  if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
    columns.push_back(downCast<ColumnRefExpression>(expr));
    return;
  }
  if (expr.GetExpressionType() == ExpressionType::SUBQUERY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("UNPIVOT list cannot contain subqueries"),
                    CURSOR_POS(expr));
  }
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](const ParsedExpression& child) {
      ExtractUnpivotColumns(child, columns);
    });
}

std::unique_ptr<SelectNode> Binder::BindUnpivot(
  Binder& child_binder, PivotRef& ref,
  std::vector<std::unique_ptr<ParsedExpression>> all_columns) {
  D_ASSERT(ref.groups.empty());
  D_ASSERT(ref.pivots.size() == 1);

  auto select_node = std::make_unique<SelectNode>();
  select_node->from_table = std::move(ref.source);

  // handle the pivot
  auto& unpivot = ref.pivots[0];

  // handle star expressions in any entries
  std::vector<UnpivotEntry> unpivot_entries;
  for (auto& entry : unpivot.entries) {
    ExtractUnpivotEntries(child_binder, entry, unpivot_entries);
  }
  if (unpivot_entries.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("UNPIVOT clause must unpivot on at least one "
                            "column - zero were provided"),
                    CURSOR_POS(ref));
  }

  identifier_set_t handled_columns;
  for (auto& entry : unpivot_entries) {
    for (auto& unpivot_expr : entry.expressions) {
      std::vector<std::reference_wrapper<const ColumnRefExpression>> columns;
      ExtractUnpivotColumns(*unpivot_expr, columns);
      if (columns.empty()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG(
            "UNPIVOT clause must contain exactly one column - expression \"",
            unpivot_expr->ToString(), "\" does not contain any"),
          CURSOR_POS(*unpivot_expr));
      }
      if (columns.size() > 1) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG(
            "UNPIVOT clause must contain exactly one column - expression \"",
            unpivot_expr->ToString(), "\" contains multiple (",
            absl::StrJoin(
              columns, ", ",
              [](std::string* out, const ColumnRefExpression& column) {
                absl::StrAppend(out, column.GetColumnName());
              }),
            ")"),
          CURSOR_POS(*unpivot_expr));
      }
      const auto& name = entry.column_names.emplace_back(
        NameInSource(child_binder.bind_context, columns.front()));
      child_binder.NoteNames({&name, 1});
      handled_columns.insert(name);
    }
  }

  std::vector<Identifier> select_names;
  for (auto& col_expr : all_columns) {
    if (col_expr->GetExpressionType() != ExpressionType::COLUMN_REF) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unexpected child of pivot source - not a ColumnRef"));
    }
    if (handled_columns.erase(
          downCast<ColumnRefExpression>(*col_expr).GetColumnName()) == 0) {
      // not handled - add to the set of regularly selected columns
      select_names.push_back(col_expr->GetName());
      select_node->select_list.push_back(std::move(col_expr));
    }
  }
  if (!handled_columns.empty()) {
    for (auto& entry : handled_columns) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Column ", SQLQuotedIdentifier::ToString(entry),
                              " referenced in UNPIVOT but no matching entry "
                              "was found in the table"),
                      CURSOR_POS(ref));
    }
  }
  std::vector<Value> unpivot_names;
  for (auto& entry : unpivot_entries) {
    SDB_ASSERT(entry.expressions.size() == entry.column_names.size());
    unpivot_names.emplace_back(
      !entry.alias.empty()
        ? entry.alias
        : Identifier(absl::StrJoin(entry.column_names, "_")));
  }
  std::vector<std::vector<std::unique_ptr<ParsedExpression>>>
    unpivot_expressions;
  for (idx_t v_idx = 1; v_idx < unpivot_entries.size(); v_idx++) {
    if (unpivot_entries[v_idx].expressions.size() !=
        unpivot_entries[0].expressions.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("UNPIVOT value count mismatch - entry has ",
                              unpivot_entries[v_idx].expressions.size(),
                              " values, but expected all entries to have ",
                              unpivot_entries[0].expressions.size(), " values"),
                      CURSOR_POS(ref));
    }
  }

  for (idx_t v_idx = 0; v_idx < unpivot_entries[0].expressions.size();
       v_idx++) {
    std::vector<std::unique_ptr<ParsedExpression>> expressions;
    expressions.reserve(unpivot_entries.size());
    for (auto& entry : unpivot_entries) {
      expressions.push_back(std::move(entry.expressions[v_idx]));
    }
    unpivot_expressions.push_back(std::move(expressions));
  }

  idx_t column_count = select_names.size();
  // add the names for the generated unpivot lists
  select_names.push_back("unpivot_names");
  for (idx_t i = 0; i < unpivot_expressions.size(); i++) {
    if (i > 0) {
      select_names.push_back(Identifier(absl::StrCat("unpivot_list_", i + 1)));
    } else {
      select_names.push_back(Identifier("unpivot_list"));
    }
  }

  // now de-duplicate the names
  QueryResult::DeduplicateColumns(select_names);

  // construct the UNNEST expression for the set of names (constant)
  auto unpivot_list =
    Value::LIST(LogicalType::VARCHAR, std::move(unpivot_names));
  auto unpivot_name_expr = ConstantExpression::FromValue(unpivot_list);
  unpivot_name_expr->SetAlias(select_names[column_count]);
  select_node->select_list.push_back(std::move(unpivot_name_expr));

  // construct the unpivot lists for the set of unpivoted columns
  if (ref.unpivot_names.size() != unpivot_expressions.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("UNPIVOT name count mismatch - got ", ref.unpivot_names.size(),
              " names but ", unpivot_expressions.size(), " expressions"),
      CURSOR_POS(ref));
  }
  for (idx_t i = 0; i < unpivot_expressions.size(); i++) {
    auto list_expr = FunctionExpression::Builtin(
      "unpivot_list", std::move(unpivot_expressions[i]));
    list_expr->SetAlias(select_names[column_count + 1 + i]);
    select_node->select_list.push_back(std::move(list_expr));
  }

  // move the unpivot lists into a subquery
  auto result_node = std::make_unique<SelectNode>();
  auto sub_select = std::make_unique<SelectStatement>();
  sub_select->node = std::move(select_node);
  auto subquery = std::make_unique<SubqueryRef>(std::move(sub_select));
  subquery->alias = "unpivot";

  result_node->from_table = std::move(subquery);

  // construct the final UNNEST calls which generate the final unpivot result
  const auto lists = std::span(select_names).subspan(column_count);
  auto other_columns = std::make_unique<StarExpression>();
  for (const auto& list : lists) {
    other_columns->ExcludeListMutable().insert(QualifiedColumnName(list));
  }
  result_node->select_list.push_back(std::move(other_columns));

  auto shown_columns = std::make_unique<StarExpression>();
  std::unique_ptr<ParsedExpression> filter;
  for (idx_t i = 0; i < lists.size(); i++) {
    const auto& name = i == 0 ? unpivot.unpivot_names[0]
                       : i <= ref.column_name_alias.size()
                         ? ref.column_name_alias[i - 1]
                         : ref.unpivot_names[i - 1];
    std::vector<std::unique_ptr<ParsedExpression>> unnest_children;
    unnest_children.push_back(std::make_unique<ColumnRefExpression>(lists[i]));
    auto unnest = std::make_unique<FunctionExpression>(
      "unnest", std::move(unnest_children));
    unnest->SetAlias(ref.include_nulls ? name : lists[i]);
    result_node->select_list.push_back(std::move(unnest));

    shown_columns->RenameListMutable().emplace(QualifiedColumnName(lists[i]),
                                               name);
    if (i > 0) {
      filter = ConjunctionExpression::Conjoin(
        std::move(filter), std::make_unique<OperatorExpression>(
                             ExpressionType::OPERATOR_IS_NOT_NULL,
                             std::make_unique<ColumnRefExpression>(lists[i])));
    }
  }
  if (ref.include_nulls) {
    return result_node;
  }

  auto unnest_select = std::make_unique<SelectStatement>();
  unnest_select->node = std::move(result_node);
  auto unnest_subquery =
    std::make_unique<SubqueryRef>(std::move(unnest_select));
  unnest_subquery->alias = "unpivot_unnested";

  auto filter_node = std::make_unique<SelectNode>();
  filter_node->from_table = std::move(unnest_subquery);
  filter_node->select_list.push_back(std::move(shown_columns));
  filter_node->where_clause = std::move(filter);
  return filter_node;
}

BoundStatement Binder::Bind(PivotRef& ref) {
  if (!ref.source) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Pivot without a source!?"));
  }
  if (!ref.bound_pivot_values.empty() || !ref.bound_group_names.empty() ||
      !ref.bound_aggregate_names.empty()) {
    // bound pivot
    return BindBoundPivot(ref);
  }

  // bind the source of the pivot
  const auto source = Binder::CreateBinder(context, this);
  auto rows = source->Bind(*ref.source);
  ref.source = std::make_unique<BoundRefWrapper>(std::move(rows), source);

  // figure out the set of column names that are in the source of the pivot
  std::vector<std::unique_ptr<ParsedExpression>> all_columns;
  for (auto& column : source->bind_context.ColumnsOfStar(StarExpression())) {
    all_columns.push_back(std::move(column.expression));
  }
  for (const auto& binding : source->bind_context.GetBindingsList()) {
    NoteStar(*binding);
  }
  for (auto& group : ref.groups) {
    auto name = NameInSource(source->bind_context, group, ref.query_location);
    if (auto recorder = GetRecorder(); recorder && ref.node != 0) {
      recorder->NameInList(ref.node, QualifiedColumnName(group), name);
    }
    group = std::move(name);
  }
  source->NoteNames(ref.groups);

  std::unique_ptr<SelectNode> select_node;
  if (!ref.aggregates.empty()) {
    select_node = BindPivot(source, ref, std::move(all_columns));
  } else {
    select_node = BindUnpivot(*source, ref, std::move(all_columns));
  }
  auto child_binder = Binder::CreateBinder(context, this);
  auto result = child_binder->BindNode(*select_node);
  auto root_index = result.plan->GetRootIndex();

  MoveCorrelatedExpressions(*child_binder);
  Identifier subquery_alias =
    ref.alias.empty() ? Identifier("__unnamed_pivot") : ref.alias;
  bind_context.AddSubquery(root_index, subquery_alias, ref.column_name_alias,
                           result);
  return result;
}

}  // namespace duckdb
