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
#include <absl/functional/function_ref.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/remote_plan.h"
#include "connector/relation_plan.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/collate_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/default_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_data/write_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/bound_ref_wrapper.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::AclMode;
using sdb::catalog::RemoteRelation;
using sdb::connector::RelationColumn;
using sdb::connector::RelationKey;

constexpr auto kOmitted = DConstants::INVALID_INDEX;
constexpr std::string_view kExcluded = "excluded";
constexpr std::string_view kUpserted = "0_upserted";

uint32_t ColumnOf(const WriteTarget& target, std::string_view name) {
  const auto column = target.Find(name);
  if (!column) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("Table \"", target.name,
                            "\" does not have a column with name \"", name,
                            "\"\n", target.ColumnsLike(name)));
  }
  return *column;
}

std::vector<RelationKey> ArbitersOf(const OnConflictInfo& conflict,
                                    const WriteTarget& target) {
  auto keys = sdb::connector::KeysOf(target.relation);
  if (conflict.indexed_columns.empty()) {
    if (absl::c_any_of(keys,
                       [](const RelationKey& key) { return key.deferred; })) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ERR_MSG("DEFERRED PRIMARY KEY or UNIQUE constraints cannot be ON "
                "CONFLICT targets, specify the ON CONFLICT columns of a "
                "constraint that is not DEFERRED"));
    }
    return keys;
  }
  std::vector<uint32_t> named;
  named.reserve(conflict.indexed_columns.size());
  for (const auto& name : conflict.indexed_columns) {
    const auto column = ColumnOf(target, name);
    if (target.IsGenerated(column)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Cannot specify a generated column as ON CONFLICT target"));
    }
    named.push_back(column);
  }
  absl::c_sort(named);
  named.erase(std::unique(named.begin(), named.end()), named.end());
  bool is_deferred = false;
  for (auto& key : keys) {
    auto columns = key.columns;
    absl::c_sort(columns);
    if (columns != named) {
      continue;
    }
    if (key.deferred) {
      is_deferred = true;
      continue;
    }
    if (conflict.condition) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("ON CONFLICT WHERE clause is only supported in DO UPDATE SET "
                "... WHERE ...\nThe WHERE clause after the conflict columns is "
                "used for partial indexes which are not supported."));
    }
    std::vector<RelationKey> arbiter;
    arbiter.push_back(std::move(key));
    return arbiter;
  }
  if (is_deferred) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG("DEFERRED PRIMARY KEY or UNIQUE constraints cannot "
                            "be ON CONFLICT targets"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
    ERR_MSG("The specified columns as conflict target are not referenced by a "
            "UNIQUE/PRIMARY KEY CONSTRAINT or INDEX"));
}

std::vector<bool> InKeys(const WriteTarget& target,
                         std::span<const RelationKey> keys) {
  std::vector<bool> result(target.columns.size());
  for (const auto& key : keys) {
    for (const auto column : key.columns) {
      result[column] = true;
    }
  }
  return result;
}

std::unique_ptr<UpdateSetInfo> ReplaceAll(
  const WriteTarget& target, std::span<const uint32_t> columns,
  const std::vector<bool>& in_keys) {
  auto set = std::make_unique<UpdateSetInfo>();
  for (const auto column : columns) {
    if (!in_keys[column] && !target.IsGenerated(column)) {
      const auto& name = target.names.bound[column];
      set->columns.push_back(name);
      set->expressions.push_back(std::make_unique<ColumnRefExpression>(
        name, QualifiedName{kExcluded}));
    }
  }
  return set;
}

struct ReplacedColumns {
  std::vector<PhysicalIndex> columns;
  bool whole_row = true;
  bool generated = false;
};

ReplacedColumns ReplacedBy(const WriteTarget& target,
                           std::span<const uint32_t> listed,
                           const RelationKey& key) {
  std::vector<bool> is_listed(target.columns.size());
  for (const auto column : listed) {
    is_listed[column] = true;
  }
  const auto in_key = InKeys(target, {&key, 1});
  ReplacedColumns result;
  for (const auto column : target.rows) {
    if (in_key[column]) {
      continue;
    }
    const bool generated = target.IsGenerated(column);
    result.generated |= generated;
    if (generated || is_listed[column]) {
      result.columns.emplace_back(target.columns[column].in_row);
    } else {
      result.whole_row = false;
    }
  }
  return result;
}

bool ReadsOnly(const ParsedExpression& expression, const WriteTarget& target,
               const std::vector<bool>& known) {
  const bool everything = absl::c_all_of(
    target.rows, [&](uint32_t column) { return known[column]; });
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::STAR:
    case ExpressionClass::SUBQUERY:
      return everything;
    case ExpressionClass::COLUMN_REF: {
      const auto column =
        target.Find(expression.Cast<ColumnRefExpression>().GetColumnName());
      return column && (target.IsGenerated(*column) ? everything
                                                    : known[*column]);
    }
    default:
      break;
  }
  bool only = true;
  ParsedExpressionIterator::EnumerateChildren(
    expression, [&](const ParsedExpression& child) {
      only = only && ReadsOnly(child, target, known);
    });
  return only;
}

std::unique_ptr<ParsedExpression> ProposedValue(const WriteTarget& target,
                                                uint32_t column, bool as_key) {
  std::unique_ptr<ParsedExpression> value =
    std::make_unique<ColumnRefExpression>(target.names.bound[column],
                                          QualifiedName{kExcluded});
  const auto& type = *target.columns[column].type;
  if (!TypeExpression::CanRepresent(type)) {
    return value;
  }
  value = std::make_unique<CastExpression>(type, std::move(value));
  if (type.id() != LogicalTypeId::VARCHAR || (type.IsNamed() && !as_key)) {
    return value;
  }
  const std::string_view collation = StringType::GetCollation(type);
  return std::make_unique<CollateExpression>(
    std::string{as_key && collation.empty() ? "binary" : collation},
    std::move(value));
}

class ConflictExpressions final {
 public:
  using ExcludedValue =
    absl::FunctionRef<std::unique_ptr<ParsedExpression>(std::string_view)>;

  ConflictExpressions(const Identifier& table, ExcludedValue excluded)
    : _table{table}, _excluded{excluded} {}

  void Rewrite(std::unique_ptr<ParsedExpression>& expression) {
    switch (expression->GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        return Rewrite(expression, expression->Cast<ColumnRefExpression>());
      case ExpressionClass::SUBQUERY:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("DO UPDATE SET clause cannot contain a subquery"));
      case ExpressionClass::FUNCTION:
        if (auto& call = expression->Cast<FunctionExpression>();
            call.IsLambdaFunction()) {
          return RewriteLambdas(call);
        }
        break;
      default:
        break;
    }
    RewriteChildren(*expression);
  }

 private:
  void Rewrite(std::unique_ptr<ParsedExpression>& expression,
               ColumnRefExpression& column) {
    auto& parts = column.ColumnNamesMutable();
    if (LambdaExpression::IsLambdaParameter(_lambda_parameters,
                                            parts.front())) {
      return;
    }
    if (parts.size() == 1) {
      parts.insert(parts.begin(), _table);
      return;
    }
    if (parts.front() != kExcluded) {
      return;
    }
    auto value = _excluded(parts[1]);
    if (!value) {
      return;
    }
    for (size_t i = 2; i < parts.size(); ++i) {
      value = StructField(std::move(value), parts[i]);
    }
    value->SetAlias(column.GetAlias());
    expression = std::move(value);
  }

  void RewriteChildren(ParsedExpression& expression) {
    ParsedExpressionIterator::EnumerateChildren(
      expression,
      [&](std::unique_ptr<ParsedExpression>& child) { Rewrite(child); });
  }

  void RewriteLambdas(FunctionExpression& call) {
    for (auto& argument : call.GetArgumentsMutable()) {
      auto& expression = argument.GetExpressionMutable();
      if (expression->GetExpressionClass() != ExpressionClass::LAMBDA) {
        Rewrite(expression);
        continue;
      }
      auto& lambda = expression->Cast<LambdaExpression>();
      std::string error;
      const auto parameters = lambda.ExtractColumnRefExpressions(error);
      if (!error.empty()) {
        Rewrite(lambda.LeftMutable());
        Rewrite(lambda.RightMutable());
        continue;
      }
      auto& names = _lambda_parameters.emplace_back();
      for (const auto& parameter : parameters) {
        names.insert(parameter.get().Cast<ColumnRefExpression>().GetName());
      }
      Rewrite(lambda.RightMutable());
      _lambda_parameters.pop_back();
    }
  }

  const Identifier& _table;
  ExcludedValue _excluded;
  std::vector<identifier_set_t> _lambda_parameters;
};

std::unique_ptr<TableRef> ExcludedRows(std::unique_ptr<SelectNode> rows) {
  auto statement = std::make_unique<SelectStatement>();
  statement->node = std::move(rows);
  return std::make_unique<SubqueryRef>(std::move(statement),
                                       Identifier{kExcluded});
}

std::unique_ptr<SelectNode> AllOf(std::unique_ptr<TableRef> rows) {
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(std::make_unique<StarExpression>());
  select->from_table = std::move(rows);
  return select;
}

bool ReadsOnlyColumns(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_PROJECTION &&
         absl::c_all_of(op.expressions, [](const auto& expression) {
           return expression->GetExpressionType() ==
                  ExpressionType::BOUND_COLUMN_REF;
         });
}

}  // namespace

void Binder::CheckInsertCount(const WriteTarget& target, size_t expected,
                              size_t given, bool columns_provided) {
  if (given != expected) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(columns_provided ? "Column name/value mismatch for insert on \""
                               : "table \"",
              target.name, columns_provided ? "\": expected " : "\" has ",
              expected, " columns but ", given, " values were supplied"));
  }
}

std::vector<uint32_t> Binder::BindInsertColumns(
  const WriteTarget& target, std::span<const Identifier> names,
  bool default_values, RowIndexes& indexes) {
  std::vector<uint32_t> columns;
  if (names.empty() && !default_values) {
    if (auto recorder = GetRecorder()) {
      recorder->Star(target.node);
    }
    columns = target.listed;
    if (columns == target.rows) {
      return columns;
    }
  }
  columns.reserve(names.size());
  std::vector<bool> is_named(target.columns.size());
  for (const auto& name : names) {
    const auto column = ColumnOf(target, name);
    if (is_named[column]) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG("Duplicate column name \"", name, "\" in INSERT"));
    }
    is_named[column] = true;
    columns.push_back(column);
  }
  NoteWritten(target, columns);
  for (size_t i = 0; i < target.rows.size(); ++i) {
    indexes.push_back(kOmitted);
  }
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto in_row = target.columns[columns[i]].in_row;
    if (in_row != RelationColumn::kNotInRow) {
      indexes[PhysicalIndex{in_row}] = i;
    }
  }
  return columns;
}

void Binder::OmitServerDefaults(
  const WriteTarget& target, std::span<const uint32_t> columns,
  std::span<const std::vector<std::unique_ptr<ParsedExpression>>> rows,
  RowIndexes& indexes) {
  if (!target.ServerFills()) {
    return;
  }
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto defaults =
      static_cast<size_t>(absl::c_count_if(rows, [&](const auto& row) {
        return row[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT;
      }));
    if (defaults == rows.size()) {
      for (auto next = indexes.size(); next < target.rows.size(); ++next) {
        indexes.push_back(next);
      }
      indexes[PhysicalIndex{target.columns[columns[i]].in_row}] = kOmitted;
    } else if (defaults != 0 && target.HasUnknownDefault(columns[i])) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("DEFAULT for column \"", target.columns[columns[i]].name,
                "\" of the attached table \"", target.name,
                "\" must be in every row of the VALUES list or in none"));
    }
  }
}

void Binder::BindValuesList(ExpressionListRef& values,
                            const WriteTarget& target,
                            std::span<const uint32_t> columns,
                            bool columns_provided, RowIndexes& indexes) {
  SDB_ASSERT(!values.values.empty());
  CheckInsertCount(target, columns.size(), values.values.front().size(),
                   columns_provided);
  OmitServerDefaults(target, columns, values.values, indexes);
  values.expected_types.resize(columns.size());
  values.expected_names.resize(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto column = columns[i];
    const auto& name = target.columns[column].name;
    if (!target.KeepsGivenType(column)) {
      values.expected_types[i] = *target.columns[column].type;
    }
    values.expected_names[i] = Identifier{name};
    std::unique_ptr<ParsedExpression> default_value;
    for (auto& row : values.values) {
      auto& value = row[i];
      if (value->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
        if (target.IsGenerated(column)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_GENERATED_ALWAYS),
                          ERR_MSG("Cannot insert a non-DEFAULT value into "
                                  "generated column \"",
                                  name, "\""));
        }
        continue;
      }
      if (!default_value) {
        default_value = DefaultOf(target, column);
      }
      value = default_value->Copy();
    }
  }
}

std::vector<std::unique_ptr<Expression>> Binder::BindInsertedRow(
  const WriteTarget& target, const RowIndexes& indexes,
  absl::FunctionRef<std::unique_ptr<Expression>(idx_t)> given,
  std::vector<PhysicalIndex>& columns) {
  std::vector<std::unique_ptr<Expression>> row;
  row.reserve(target.rows.size());
  for (idx_t i = 0; i < target.rows.size(); ++i) {
    const auto column = target.rows[i];
    if (target.IsStoredGenerated(column)) {
      row.emplace_back();
      continue;
    }
    const auto index = indexes.empty() ? i : indexes[PhysicalIndex{i}];
    if (target.ServerFills()) {
      if (index == kOmitted) {
        continue;
      }
      columns.emplace_back(i);
    }
    auto value = index == kOmitted ? nullptr : given(index);
    const auto location = value ? value->GetQueryLocation() : QueryLocation{};
    value = BindValue(target, column, std::move(value));
    if (!value->HasQueryLocation()) {
      value->SetQueryLocation(location);
    }
    row.push_back(std::move(value));
  }
  return row;
}

std::unique_ptr<LogicalOperator> Binder::BindInsertedRows(
  const WriteTarget& target, const RowIndexes& indexes,
  std::unique_ptr<LogicalOperator> source,
  std::span<const LogicalType> source_types,
  std::vector<PhysicalIndex>& columns) {
  const auto bindings = source->GetColumnBindings();
  const auto index = GenerateTableIndex();
  auto row = BindInsertedRow(
    target, indexes,
    [&](idx_t position) {
      auto value = std::make_unique<BoundColumnRefExpression>(
        source_types[position], bindings[position]);
      if (source->type == LogicalOperatorType::LOGICAL_PROJECTION) {
        value->SetQueryLocation(
          source->expressions[position]->GetQueryLocation());
      }
      return value;
    },
    columns);
  if (row.empty()) {
    return source;
  }
  BindGeneratedColumns(target, index, row);
  if (ReadsOnlyColumns(*source)) {
    const auto passed = source->Cast<LogicalProjection>().table_index;
    for (auto& value : row) {
      ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
        value, [&](BoundColumnRefExpression& reference,
                   std::unique_ptr<Expression>& used) {
          if (reference.Binding().table_index == passed) {
            used =
              source->expressions[reference.Binding().column_index]->Copy();
          }
        });
    }
    source = std::move(source->children[0]);
  }
  auto projection = std::make_unique<LogicalProjection>(index, std::move(row));
  projection->AddChild(std::move(source));
  EvaluateOnce(*projection);
  return projection;
}

std::unique_ptr<MergeQueryNode> Binder::MergeOf(
  InsertQueryNode& node, const WriteTarget& target,
  std::vector<RelationKey> arbiters, std::span<const uint32_t> columns,
  const RowIndexes& indexes, std::unique_ptr<TableRef> source) {
  auto& conflict = *node.on_conflict_info;
  const bool per_row = !target.source;
  const bool by_name = node.column_order == InsertColumnOrder::INSERT_BY_NAME;
  const bool is_excluded = target.alias.name == kExcluded;
  const auto name =
    is_excluded ? Identifier{kUpserted} : target.alias.name;
  const auto is_omitted = [&](uint32_t column) {
    return target.ServerFills() && !indexes.empty() &&
           indexes[PhysicalIndex{target.columns[column].in_row}] == kOmitted;
  };
  if (conflict.indexed_columns.empty()) {
    if (arbiters.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
        ERR_MSG("There are no UNIQUE/PRIMARY KEY constraints that refer to "
                "this table, specify ON CONFLICT columns manually"));
    }
    if (arbiters.size() != 1 &&
        conflict.action_type != OnConflictAction::NOTHING) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Conflict target has to be provided for a DO UPDATE operation "
                "when the table has multiple UNIQUE/PRIMARY KEY constraints"));
    }
  }
  std::erase_if(arbiters, [&](const RelationKey& key) {
    return absl::c_any_of(key.columns, [&](uint32_t column) {
      if (!is_omitted(column)) {
        return false;
      }
      if (target.HasUnknownDefault(column)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("ON CONFLICT cannot check the key column \"",
                  target.columns[column].name,
                  "\": the INSERT leaves it to the default of an attached "
                  "table"));
      }
      return true;
    });
  });

  auto merge = std::make_unique<MergeQueryNode>();
  BaseTableRef written{node.qualified_name};
  written.alias = is_excluded ? name : node.alias;
  written.reference = node.reference;
  written.seen = node.seen;
  written.node = node.node;
  const auto binder = CreateBinder(context, this);
  auto scan = binder->BindTable(written, target.relation,
                                TableRefUse::DML_TARGET, AclMode::NoRights,
                                nullptr);
  merge->target = std::make_unique<BoundRefWrapper>(std::move(scan), binder);
  merge->target->alias = is_excluded ? target.alias.name : node.alias;

  std::vector<std::unique_ptr<ParsedExpression>> conditions;
  for (const auto& key : arbiters) {
    std::vector<std::unique_ptr<ParsedExpression>> parts;
    parts.reserve(key.columns.size());
    for (const auto column : key.columns) {
      const auto& type = *target.columns[column].type;
      std::unique_ptr<ParsedExpression> known =
        std::make_unique<ColumnRefExpression>(target.names.bound[column],
                                              QualifiedName{name});
      if (type.id() == LogicalTypeId::VARCHAR &&
          StringType::GetCollation(type).empty()) {
        known = std::make_unique<CollateExpression>("binary", std::move(known));
      }
      parts.push_back(std::make_unique<ComparisonExpression>(
        ExpressionType::COMPARE_EQUAL, std::move(known),
        ProposedValue(target, column, true)));
    }
    conditions.push_back(ConjunctionExpression::Conjoin(std::move(parts)));
  }
  merge->join_condition = [&] -> std::unique_ptr<ParsedExpression> {
    if (conditions.empty()) {
      return ConstantExpression::Boolean(false);
    }
    if (conditions.size() == 1) {
      return std::move(conditions.front());
    }
    return std::make_unique<ConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR, std::move(conditions));
  }();

  source = source ? ExcludedRows(AllOf(std::move(source)))
                  : std::make_unique<EmptyTableRef>();
  if (!by_name) {
    if (!indexes.empty()) {
      for (const auto column : columns) {
        source->column_name_alias.push_back(target.names.bound[column]);
      }
      auto rows = std::make_unique<SelectNode>();
      rows->select_list.reserve(target.rows.size());
      for (idx_t i = 0; i < target.rows.size(); ++i) {
        const auto column = target.rows[i];
        rows->select_list.push_back(
          indexes[PhysicalIndex{i}] == kOmitted
            ? DefaultOf(target, column)
            : std::make_unique<ColumnRefExpression>(
                target.names.bound[column]));
      }
      rows->from_table = std::move(source);
      source = ExcludedRows(std::move(rows));
    }
    for (const auto column : target.rows) {
      source->column_name_alias.push_back(target.names.bound[column]);
    }
  }
  if (!per_row) {
    for (const auto& key : arbiters) {
      auto distinct = std::make_unique<DistinctModifier>();
      for (const auto column : key.columns) {
        distinct->distinct_on_targets.push_back(
          ProposedValue(target, column, true));
      }
      auto rows = AllOf(std::move(source));
      rows->modifiers.push_back(std::move(distinct));
      source = ExcludedRows(std::move(rows));
    }
  }
  merge->source = std::move(source);

  auto insert = std::make_unique<MergeIntoAction>();
  insert->action_type = MergeActionType::MERGE_INSERT;
  insert->column_order = node.column_order;
  insert->on_conflict_update = per_row;
  if (target.ServerFills() && !by_name) {
    for (const auto column : target.rows) {
      if (is_omitted(column)) {
        insert->expressions.push_back(std::make_unique<DefaultExpression>());
      } else {
        insert->expressions.push_back(std::make_unique<ColumnRefExpression>(
          target.names.bound[column], QualifiedName{kExcluded}));
      }
    }
  }
  merge->actions[MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET].push_back(
    std::move(insert));
  merge->returning_list = std::move(node.returning_list);
  if (conflict.action_type == OnConflictAction::NOTHING) {
    return merge;
  }

  const auto in_keys =
    InKeys(target, sdb::connector::KeysOf(target.relation));
  auto update = std::make_unique<MergeIntoAction>();
  update->action_type = MergeActionType::MERGE_UPDATE;
  update->column_order = node.column_order;
  update->on_conflict_update = per_row;
  for (const auto column : target.rows) {
    if (in_keys[column]) {
      update->exclude_columns.insert(target.names.bound[column]);
    }
  }
  const bool is_written = conflict.set_info != nullptr;
  if (!is_written && !by_name) {
    conflict.set_info = ReplaceAll(target, columns, in_keys);
  }
  if (auto& set = conflict.set_info) {
    const auto excluded =
      [&](std::string_view written) -> std::unique_ptr<ParsedExpression> {
      if (is_excluded) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_AMBIGUOUS_ALIAS),
          ERR_MSG("Ambiguous reference to table \"", kExcluded,
                  "\" (duplicate alias \"", kExcluded,
                  "\", explicitly alias one of the tables using \"AS "
                  "my_alias\")"));
      }
      const auto column = target.Find(written);
      if (!column) {
        return nullptr;
      }
      NoteWritten(target, {&*column, 1});
      RequireColumns(target, AclMode::Select, {&*column, 1});
      if (is_omitted(*column) && target.HasUnknownDefault(*column)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Cannot read excluded.\"", target.columns[*column].name,
                  "\": the INSERT leaves the column to the default of an "
                  "attached table"));
      }
      return ProposedValue(target, *column, false);
    };
    ConflictExpressions expressions{name, excluded};
    for (size_t i = 0; i < set->columns.size(); ++i) {
      auto& value = set->expressions[i];
      const auto column = target.Find(set->columns[i]);
      if (column && is_omitted(*column) &&
          value->Equals(ColumnRefExpression{set->columns[i],
                                            QualifiedName{kExcluded}})) {
        value = std::make_unique<DefaultExpression>();
      } else if (is_written) {
        expressions.Rewrite(value);
      }
    }
    if (set->condition) {
      expressions.Rewrite(set->condition);
      update->condition = std::move(set->condition);
    }
    update->update_info = std::move(set);
  }
  merge->actions[MergeActionCondition::WHEN_MATCHED].push_back(
    std::move(update));
  return merge;
}

bool Binder::BindConflict(InsertQueryNode& node, const WriteTarget& target,
                          std::span<const uint32_t> columns,
                          std::vector<RelationKey>& arbiters,
                          LogicalInsert& insert) {
  const auto& conflict = *node.on_conflict_info;
  if (const auto* remote = std::get_if<RemoteRelation>(&target.relation)) {
    auto clause = conflict.Copy();
    const bool updates = clause->action_type != OnConflictAction::NOTHING;
    if (updates && clause->indexed_columns.empty()) {
      arbiters = ArbitersOf(conflict, target);
      if (arbiters.size() == 1) {
        for (const auto column : arbiters.front().columns) {
          clause->indexed_columns.push_back(target.names.bound[column]);
        }
      }
    }
    if (clause->action_type == OnConflictAction::REPLACE) {
      clause->set_info = ReplaceAll(
        target, columns,
        InKeys(target, sdb::connector::KeysOf(target.relation)));
      clause->action_type = OnConflictAction::UPDATE;
    }
    if ((!updates || !clause->indexed_columns.empty()) &&
        sdb::catalog::SendsConflict(*remote, *clause)) {
      insert.on_conflict = std::move(clause);
      return true;
    }
  }

  arbiters = ArbitersOf(conflict, target);
  if (target.source || conflict.action_type == OnConflictAction::UPDATE) {
    return false;
  }
  const auto conflicts_on = [&](const RelationKey& key) {
    for (const auto column : key.columns) {
      insert.on_conflict_filter.insert(target.columns[column].in_row);
    }
  };
  if (conflict.action_type == OnConflictAction::NOTHING) {
    if (!arbiters.empty()) {
      insert.action_type = OnConflictAction::NOTHING;
    }
    if (!conflict.indexed_columns.empty()) {
      RequireColumns(target, AclMode::Select, arbiters.front().columns);
      conflicts_on(arbiters.front());
    }
    return true;
  }
  if (arbiters.size() != 1) {
    return false;
  }
  const auto& key = arbiters.front();
  conflicts_on(key);
  auto replaced = ReplacedBy(target, columns, key);
  const auto [in_place, exact_key] = sdb::connector::ReplaceOnConflict(
    context, target.relation, insert.on_conflict_filter, replaced.columns);
  auto known = exact_key ? InKeys(target, {&key, 1})
                         : std::vector<bool>(target.columns.size());
  for (const auto column : replaced.columns) {
    known[target.rows[column.index]] = true;
  }
  if ((!replaced.whole_row && replaced.generated) ||
      !(in_place || (replaced.whole_row && exact_key)) ||
      !absl::c_all_of(node.returning_list, [&](const auto& expression) {
        return ReadsOnly(*expression, target, known);
      })) {
    insert.on_conflict_filter.clear();
    return false;
  }
  RequireColumns(target, AclMode::Select, key.columns);
  std::vector<uint32_t> updated;
  updated.reserve(replaced.columns.size());
  for (const auto column : replaced.columns) {
    if (!target.IsGenerated(target.rows[column.index])) {
      updated.push_back(target.rows[column.index]);
    }
  }
  RequireColumns(target, AclMode::Update, updated);
  insert.action_type = OnConflictAction::REPLACE;
  insert.set_columns = std::move(replaced.columns);
  insert.replace_in_place = in_place;
  return true;
}

BoundStatement Binder::Bind(InsertStatement& statement) {
  return Bind(*statement.node);
}

BoundStatement Binder::BindNode(InsertQueryNode& node) {
  return BindInsert(node, BindInsertTarget(node));
}

BoundStatement Binder::BindInsert(InsertQueryNode& node, WriteTarget target) {
  if (node.default_values && target.rows.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot insert into table \"", target.name,
                            "\" with no columns"));
  }
  if (auto expanded =
        TryExpandTriggers(node, target, TriggerEventType::INSERT_EVENT)) {
    return std::move(*expanded);
  }

  auto values = node.GetValuesList();
  std::shared_ptr<Binder> source_binder;
  BoundStatement source;
  const auto bind_source = [&] {
    source_binder = CreateBinder(context, this);
    source = source_binder->Bind(*node.select_statement);
  };
  if (node.column_order == InsertColumnOrder::INSERT_BY_NAME) {
    const auto refuse = [](std::string_view why) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(why));
    };
    if (values) {
      refuse(
        "INSERT BY NAME can only be used when inserting from a SELECT "
        "statement");
    }
    if (node.default_values) {
      refuse("INSERT BY NAME cannot be combined with with DEFAULT VALUES");
    }
    if (!node.columns.empty()) {
      refuse("INSERT BY NAME cannot be combined with an explicit column list");
    }
    bind_source();
    node.columns = source.names;
  }

  RowIndexes indexes;
  const bool columns_provided = !node.columns.empty();
  const auto columns =
    BindInsertColumns(target, node.columns, node.default_values, indexes);
  if (values) {
    BindValuesList(*values, target, columns, columns_provided, indexes);
  } else if (node.select_statement) {
    for (const auto column : columns) {
      if (target.IsGenerated(column)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_GENERATED_ALWAYS),
                        ERR_MSG("Cannot insert into a generated column \"",
                                target.columns[column].name, "\""));
      }
    }
  }
  if (node.select_statement) {
    if (!source_binder) {
      bind_source();
    }
    CheckInsertCount(target, columns.size(), source.types.size(),
                     columns_provided);
  }
  RequireColumns(target, AclMode::Insert, columns);

  auto insert =
    std::make_unique<LogicalInsert>(target.relation, GenerateTableIndex());
  if (node.on_conflict_info) {
    std::vector<RelationKey> arbiters;
    if (!BindConflict(node, target, columns, arbiters, *insert)) {
      std::unique_ptr<TableRef> rows;
      if (source_binder) {
        const auto index = source.plan->GetRootIndex();
        const auto excluded = CreateBinder(context, this);
        excluded->bind_context.AddSubquery(index, Identifier{kExcluded}, {},
                                           source);
        MoveCorrelatedExpressions(*source_binder);
        rows = std::make_unique<BoundRefWrapper>(std::move(source), excluded);
      }
      const auto merge = MergeOf(node, target, std::move(arbiters), columns,
                                 indexes, std::move(rows));
      auto& bases = global_binder_state->trigger_bases;
      if (bases.contains(&node)) {
        bases.try_emplace(merge.get());
      }
      auto result = BindNode(*merge, true);
      bases.erase(merge.get());
      return result;
    }
  }
  if (source_binder) {
    MoveCorrelatedExpressions(*source_binder);
  }
  RequireCalls(target, nullptr);

  insert->AddChild(BindInsertedRows(
    target, indexes,
    node.select_statement ? std::move(source.plan)
                          : std::make_unique<LogicalDummyScan>(
                              GenerateTableIndex()),
    source.types, insert->columns));
  if (node.returning_list.empty()) {
    return CountOf(std::move(insert));
  }
  insert->return_chunk = true;
  auto returned = target.RowColumns();
  auto result = BindReturning(
    std::move(node.returning_list),
    WrittenRows(node, target, insert->table_index, returned, {}));
  result.plan->AddChild(std::move(insert));
  return result;
}

}  // namespace duckdb
