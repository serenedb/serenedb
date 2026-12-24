////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/optimizer/rule/invoke_inlining.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder/lateral_binder.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/planner/tableref/bound_joinref.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

struct SideColumn {
  optional_ptr<UsingColumnSet> merged;
  UsingColumnSet::Column column;
  Identifier name;
};

struct JoinColumn {
  Identifier name;
  Identifier written;
  SideColumn left;
  SideColumn right;
};

[[noreturn]] void ThrowRepeated(std::string_view column,
                                std::string_view side) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN),
                  ERR_MSG("common column name \"", column,
                          "\" appears more than once in ", side, " table"));
}

SideColumn FindSide(BindContext& scope, const Identifier& name,
                    std::string_view side) {
  if (const auto merged = scope.GetUsingBinding(name)) {
    return {
      .merged = merged,
      .column = merged->primary,
      .name = absl::EqualsIgnoreCase(merged->name, name) ? merged->name : name,
    };
  }
  const auto tables = scope.GetMatchingBindings(name);
  if (tables.empty()) {
    if (const auto other = scope.OtherSpelling(
          {.name = name, .name_case = CaseOf(name)}, {});
        !other.empty()) {
      return FindSide(scope, other, side);
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("Column \"", name.GetIdentifierName(),
                            "\" does not exist on ", side, " side of join!"));
  }
  if (tables.size() > 1) {
    ThrowRepeated(name.GetIdentifierName(), side);
  }
  return {
    .column = {tables.front().get().GetBindingAlias(), name},
    .name = name,
  };
}

std::vector<JoinColumn> UsingColumns(const JoinRef& ref, BindContext& left,
                                     BindContext& right) {
  std::vector<JoinColumn> columns;
  columns.reserve(ref.using_columns.size());
  identifier_set_t known;
  for (const auto& written : ref.using_columns) {
    auto left_side = FindSide(left, written, "left");
    if (!known.insert(left_side.name).second) {
      continue;
    }
    auto right_side = FindSide(right, written, "right");
    columns.push_back({
      .name = left_side.name,
      .written = left_side.name == right_side.name ? left_side.name : written,
      .left = std::move(left_side),
      .right = std::move(right_side),
    });
  }
  return columns;
}

class NaturalSide final {
 public:
  struct Column {
    std::string_view name;
    std::string_view key;
    const Binding* table;
    idx_t position;
    optional_ptr<UsingColumnSet> merged;
    bool is_ambiguous = false;
  };

  explicit NaturalSide(BindContext& scope) {
    for (const auto& table : scope.GetBindingsList()) {
      for (idx_t i = 0; i < table->GetColumnCount(); ++i) {
        if (!table->ShownByStar(i)) {
          continue;
        }
        const auto& bound = table->GetColumnNames()[i];
        const auto merged =
          scope.GetUsingBinding(bound, table->GetBindingAlias());
        const auto& name =
          merged ? merged->name : table->GetColumnDisplayNames()[i];
        Add({name, table->IsRepeated(i) ? bound : name, table.get(), i,
             merged});
      }
    }
  }

  const std::vector<Column>& Columns() const noexcept { return _columns; }
  const Column* Find(std::string_view key) const {
    const auto entry = _positions.find(key);
    return entry == _positions.end() ? nullptr : &_columns[entry->second];
  }

 private:
  void Add(Column column) {
    const auto [entry, is_new] =
      _positions.try_emplace(column.key, _columns.size());
    if (is_new) {
      _columns.push_back(column);
      return;
    }
    auto& known = _columns[entry->second];
    if (known.merged || known.table == column.table) {
      return;
    }
    if (column.merged) {
      known = column;
    } else {
      known.is_ambiguous = true;
    }
  }

  std::vector<Column> _columns;
  irs::containers::FlatHashMap<std::string_view, size_t> _positions;
};

SideColumn SideOf(const NaturalSide::Column& column, std::string_view side) {
  if (column.merged) {
    return {.merged = column.merged, .column = column.merged->primary};
  }
  if (column.is_ambiguous) {
    ThrowRepeated(column.name, side);
  }
  return {.column = {column.table->GetBindingAlias(),
                     column.table->GetColumnNames()[column.position]}};
}

std::vector<JoinColumn> NaturalColumns(BindContext& left, BindContext& right) {
  const NaturalSide left_side{left};
  const NaturalSide right_side{right};
  std::vector<JoinColumn> columns;
  for (const auto& column : left_side.Columns()) {
    if (const auto* other = right_side.Find(column.key)) {
      columns.push_back({
        .name = Identifier{column.name},
        .written = Identifier{column.name},
        .left = SideOf(column, "left"),
        .right = SideOf(*other, "right"),
      });
    }
  }
  return columns;
}

std::unique_ptr<Expression> BindSide(Binder& binder, const SideColumn& side) {
  std::unique_ptr<ParsedExpression> column =
    side.merged ? MergedColumn(*side.merged)
                : std::make_unique<ColumnRefExpression>(side.column.name,
                                                        side.column.table);
  ExpressionBinder expression_binder{binder, binder.context};
  return expression_binder.Bind(column);
}

std::unique_ptr<Expression> CompareSides(Binder& left, Binder& right,
                                         const JoinColumn& column,
                                         ExpressionType type) {
  ExpressionBinder expression_binder{left, left.context};
  auto left_side = BindSide(left, column.left);
  auto right_side = BindSide(right, column.right);
  ErrorData error;
  auto condition = expression_binder.CreateBoundComparison(
    type, std::move(left_side), std::move(right_side), error);
  if (!condition) {
    error.Throw();
  }
  return condition;
}

std::unique_ptr<UsingColumnSet> Merge(JoinType type, JoinColumn column) {
  auto set = std::make_unique<UsingColumnSet>();
  set->name = std::move(column.name);
  auto& columns = set->columns;
  for (const auto* side : {&column.left, &column.right}) {
    if (side->merged) {
      absl::c_copy(side->merged->columns, std::back_inserter(columns));
    } else {
      columns.push_back(side->column);
    }
  }
  set->has_name = absl::c_all_of(columns, [&](const auto& merged) {
    return absl::EqualsIgnoreCase(merged.name, columns.front().name);
  });
  switch (type) {
    case JoinType::LEFT:
    case JoinType::INNER:
    case JoinType::SEMI:
    case JoinType::ANTI:
      set->primary = std::move(column.left.column);
      break;
    case JoinType::RIGHT:
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      set->primary = std::move(column.right.column);
      break;
    default:
      break;
  }
  return set;
}

Identifier NameOfTarget(const TableRef& target) {
  if (!target.alias.empty()) {
    return target.alias;
  }
  if (target.type == TableReferenceType::BASE_TABLE) {
    return target.Cast<BaseTableRef>().Table();
  }
  return {};
}

}  // namespace

BoundStatement Binder::BindJoin(Binder& parent, TableRef& ref) {
  unnamed_subquery_index = parent.unnamed_subquery_index;
  auto result = Bind(ref);
  parent.unnamed_subquery_index = unnamed_subquery_index;
  return result;
}

BoundStatement Binder::BindNearestJoin(JoinRef& ref) {
  auto target_name = NameOfTarget(*ref.right);
  auto select = SelectNode::AllOf(std::move(ref.right));
  select->where_clause = std::make_unique<OperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, ref.ranking_expression->Copy());

  auto order = std::make_unique<OrderModifier>();
  order->orders.emplace_back(ref.nearest_order_type,
                             OrderByNullType::ORDER_DEFAULT,
                             std::move(ref.ranking_expression));
  select->modifiers.push_back(std::move(order));

  auto limit = std::make_unique<LimitModifier>();
  limit->limit =
    ConstantExpression::Integer(NumericCast<int64_t>(ref.nearest_count));
  select->modifiers.push_back(std::move(limit));

  auto nearest = std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(select)),
    std::move(target_name));
  nearest->lateral = true;

  JoinRef join{JoinRefType::REGULAR};
  join.type = ref.type;
  join.left = std::move(ref.left);
  join.right = std::move(nearest);
  join.condition = ConstantExpression::Boolean(true);
  join.query_location = ref.query_location;
  return Bind(join);
}

BoundStatement Binder::Bind(JoinRef& ref) {
  if (ref.ref_type == JoinRefType::NEAREST) {
    return BindNearestJoin(ref);
  }
  BoundJoinRef join{ref.ref_type};
  join.left_binder = CreateBinder(context, this);
  join.right_binder = CreateBinder(context, this);
  auto& left_binder = *join.left_binder;
  auto& right_binder = *join.right_binder;
  right_binder.allow_procedure_call = allow_procedure_call;

  join.type = ref.type;
  join.delim_flipped = ref.delim_flipped;
  join.left_per_outer_row = ref.left_per_outer_row;
  join.left = left_binder.BindJoin(*this, *ref.left);
  {
    LateralBinder lateral_binder{left_binder, context};
    right_binder.BeginSubqueryBind(left_binder, lateral_binder);
    join.right = right_binder.BindJoin(*this, *ref.right);
    if (!ref.duplicate_eliminated_columns.empty()) {
      ExpressionBinder expression_binder{
        ref.delim_flipped ? right_binder : left_binder, context};
      for (auto& column : ref.duplicate_eliminated_columns) {
        join.duplicate_eliminated_columns.push_back(
          expression_binder.Bind(column));
      }
    }
    right_binder.FinishSubqueryBind();
    join.correlated_columns = right_binder.correlated_columns;
    join.lateral =
      absl::c_any_of(join.correlated_columns,
                     [](const auto& column) { return column.depth == 1; });
    if (join.lateral && join.type != JoinType::INNER &&
        join.type != JoinType::LEFT) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
        ERR_MSG("The combining JOIN type must be INNER or LEFT for a LATERAL "
                "reference"));
    }
  }

  auto& left_scope = left_binder.bind_context;
  auto& right_scope = right_binder.bind_context;
  auto columns = ref.ref_type == JoinRefType::NATURAL
                   ? NaturalColumns(left_scope, right_scope)
                   : UsingColumns(ref, left_scope, right_scope);
  if (auto recorder = GetRecorder(); recorder && ref.node != 0) {
    std::vector<Identifier> names;
    names.reserve(columns.size());
    for (const auto& column : columns) {
      names.push_back(column.written);
    }
    recorder->JoinColumns(ref.node, std::move(names));
  }

  std::vector<std::unique_ptr<Expression>> conditions;
  conditions.reserve(columns.size() + 1);
  if (ref.condition) {
    conditions.emplace_back();
  }
  std::vector<std::reference_wrapper<UsingColumnSet>> merged_columns;
  merged_columns.reserve(columns.size());
  for (auto& column : columns) {
    const bool is_nearest_match =
      ref.ref_type == JoinRefType::ASOF && &column == &columns.back();
    conditions.push_back(CompareSides(
      left_binder, right_binder, column,
      is_nearest_match ? ExpressionType::COMPARE_GREATERTHANOREQUALTO
                       : ExpressionType::COMPARE_EQUAL));
    if (column.left.merged) {
      left_scope.RemoveUsingBinding(*column.left.merged);
    }
    if (column.right.merged) {
      right_scope.RemoveUsingBinding(*column.right.merged);
    }
    auto set = Merge(join.type, std::move(column));
    bind_context.AddUsingBinding(*set);
    merged_columns.push_back(*set);
    AddUsingBindingSet(std::move(set));
  }

  const bool pads_both =
    join.type == JoinType::OUTER || ref.ref_type == JoinRefType::POSITIONAL;
  std::vector<std::reference_wrapper<Binding>> padded;
  const auto pad = [&](const BindContext& side) {
    for (const auto& table : side.GetBindingsList()) {
      padded.emplace_back(*table);
    }
  };
  if (join.type == JoinType::LEFT || pads_both) {
    pad(right_scope);
  }
  if (join.type == JoinType::RIGHT || pads_both) {
    pad(left_scope);
  }

  const auto hidden_tables = [&] -> std::vector<QualifiedName> {
    switch (join.type) {
      case JoinType::SEMI:
      case JoinType::ANTI:
      case JoinType::MARK:
        return right_scope.GetBindingAliases();
      case JoinType::RIGHT_SEMI:
      case JoinType::RIGHT_ANTI:
        return left_scope.GetBindingAliases();
      default:
        return {};
    }
  }();
  bind_context.AddContext(std::move(left_scope));
  if (ref.is_implicit) {
    bind_context.BeginFromItem();
  }
  bind_context.AddContext(std::move(right_scope));
  for (const auto& set : merged_columns) {
    bind_context.NoteRead(set);
  }

  if (ref.condition) {
    WhereBinder condition_binder{*this, context};
    conditions.front() = condition_binder.Bind(ref.condition);
    InvokeInliningRule::InlinePredicate(conditions.front());
  }
  for (Binding& table : padded) {
    table.SetNullExtended();
  }
  join.condition =
    conditions.empty()
      ? std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true))
      : BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                           std::move(conditions));

  for (const auto& column : left_binder.correlated_columns) {
    if (column.depth >= 1) {
      AddCorrelatedColumn(column);
    }
  }
  for (auto column : right_binder.correlated_columns) {
    if (column.depth > 1) {
      --column.depth;
      AddCorrelatedColumn(column);
    }
  }

  bind_context.RemoveContext(hidden_tables);
  if (join.type == JoinType::MARK) {
    join.mark_index = GenerateTableIndex();
    bind_context.AddGenericBinding(
      join.mark_index,
      Identifier{
        absl::StrCat("__internal_mark_join_ref", join.mark_index.index)},
      {"__mark_join_marker"}, {LogicalType::BOOLEAN});
  }

  BoundStatement result{
    .types = std::move(join.left.types),
    .names = std::move(join.left.names),
  };
  absl::c_move(join.right.types, std::back_inserter(result.types));
  absl::c_move(join.right.names, std::back_inserter(result.names));
  result.plan = CreatePlan(join);
  return result;
}

}  // namespace duckdb
