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

#include "server/parser/query_node/insert.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <memory>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/copy_of.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/collate.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/default.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/info/write.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/expression_list.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/index/expression.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/operator/insert.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/table_binding.hpp"
#include "server/remote/plan.hpp"

namespace duckdb {
namespace {

using sdb::catalog::AclMode;
using sdb::catalog::CatalogView;
using sdb::catalog::LocalRelation;
using sdb::catalog::Oid;
using sdb::catalog::RemoteRelation;
using sdb::connector::RelationColumn;
using sdb::connector::RelationKey;

constexpr auto kOmitted = DConstants::INVALID_INDEX;
constexpr std::string_view kExcluded = "excluded";
constexpr std::string_view kUpserted = "0_upserted";

std::vector<uint32_t> SetOf(std::vector<uint32_t> columns) {
  irs::containers::SortUnique(columns);
  return columns;
}

[[noreturn]] void ThrowDeferrable() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
    ERR_MSG("ON CONFLICT does not support deferrable unique "
            "constraints/exclusion constraints as arbiters"),
    ERR_HINT("Name the columns of a constraint that is not deferrable."));
}

std::vector<RelationKey> ArbitersOf(const CatalogView& view,
                                    const OnConflictInfo& conflict,
                                    const WriteTarget& target,
                                    const BoundConflictTarget& named) {
  auto keys = sdb::connector::KeysOf(target.relation);
  const auto* local = std::get_if<LocalRelation>(&target.relation);
  if (conflict.target.empty()) {
    if (absl::c_any_of(keys,
                       [](const RelationKey& key) { return key.deferrable; })) {
      ThrowDeferrable();
    }
    return local && conflict.action_type == OnConflictAction::NOTHING
             ? sdb::connector::ArbitersOf(view, *local->object, named.form)
             : std::move(keys);
  }
  if (named.columns.size() != conflict.target.size()) {
    keys.clear();
  }
  const auto wanted = SetOf(named.columns);
  std::erase_if(
    keys, [&](const RelationKey& key) { return SetOf(key.columns) != wanted; });
  const auto deferrable =
    std::erase_if(keys, [](const RelationKey& key) { return key.deferrable; });
  auto arbiters =
    local ? sdb::connector::ArbitersOf(view, *local->object, named.form)
          : std::move(keys);
  if (const auto whole = absl::c_find_if(
        arbiters, [](const RelationKey& key) { return !key.predicate; });
      whole != arbiters.end()) {
    std::swap(arbiters.front(), *whole);
    arbiters.resize(1);
  }
  if (!arbiters.empty()) {
    return arbiters;
  }
  if (deferrable != 0) {
    ThrowDeferrable();
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
    ERR_MSG("The specified columns as conflict target are not referenced by a "
            "UNIQUE/PRIMARY KEY CONSTRAINT or INDEX"));
}

RelationKey KeyNamed(const WriteTarget& target, std::string_view constraint) {
  const auto* local = std::get_if<LocalRelation>(&target.relation);
  if (!local) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ON CONFLICT ON CONSTRAINT is not supported for a table of "
              "another server, specify the ON CONFLICT columns"));
  }
  const auto oid =
    sdb::catalog::RequireConstraint(*local->object, constraint, "for table")
      .oid;
  auto keys = sdb::connector::KeysOf(target.relation);
  auto* key = irs::FindBy(keys, &RelationKey::constraint, oid);
  if (!key) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("constraint in ON CONFLICT clause has no associated index"));
  }
  if (key->deferrable) {
    ThrowDeferrable();
  }
  return std::move(*key);
}

void SpellClause(const WriteTarget& target, OnConflictInfo& clause) {
  const auto spell = [&](Identifier& name) {
    if (const auto column = target.Find(name)) {
      name = target.names.bound[*column];
    }
  };
  const auto spell_in = [&](std::unique_ptr<ParsedExpression>& expression) {
    if (!expression) {
      return;
    }
    ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
      *expression, [&](ColumnRefExpression& column) {
        spell(column.ColumnNamesMutable().back());
      });
  };
  absl::c_for_each(clause.target, spell_in);
  spell_in(clause.condition);
  if (auto& set = clause.set_info) {
    absl::c_for_each(set->columns, spell);
    absl::c_for_each(set->expressions, spell_in);
    spell_in(set->condition);
  }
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

std::unique_ptr<UpdateSetInfo> ReplaceAll(const WriteTarget& target,
                                          std::span<const uint32_t> columns,
                                          const std::vector<bool>& in_keys) {
  auto set = std::make_unique<UpdateSetInfo>();
  for (const auto column : columns) {
    if (!in_keys[column] && !target.IsGenerated(column)) {
      const auto& name = target.names.bound[column];
      set->columns.push_back(name);
      set->expressions.push_back(
        std::make_unique<ColumnRefExpression>(name, QualifiedName{kExcluded}));
    }
  }
  return set;
}

std::span<const uint32_t> WrittenColumns(const InsertQueryNode& node,
                                         const WriteTarget& target,
                                         std::span<const uint32_t> listed) {
  return node.default_values ? std::span<const uint32_t>{target.rows} : listed;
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
  const auto everything = [&] {
    return absl::c_all_of(target.rows,
                          [&](uint32_t column) { return known[column]; });
  };
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::STAR:
    case ExpressionClass::SUBQUERY:
      return everything();
    case ExpressionClass::COLUMN_REF: {
      const auto& names =
        downCast<ColumnRefExpression>(expression).ColumnNames();
      bool is_column = false;
      for (const auto& name : names) {
        const auto column = target.Find(name);
        if (!column) {
          continue;
        }
        if (!(target.IsGenerated(*column) ? everything() : known[*column])) {
          return false;
        }
        is_column = true;
      }
      return is_column;
    }
    default:
      break;
  }
  return ParsedExpressionIterator::AllChild(
    expression, [&](const ParsedExpression& child) {
      return ReadsOnly(child, target, known);
    });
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

std::unique_ptr<TableBinding> RowsNamed(QualifiedName name, Binder& binder,
                                        const WriteTarget& target,
                                        std::vector<ColumnIndex>& read) {
  return std::make_unique<TableBinding>(
    std::move(name), TypesOf(target.columns), target.names,
    binder.GenerateTableIndex(), read, target.relation, target.columns,
    virtual_column_map_t{}, std::vector<column_t>{});
}

std::unique_ptr<ParsedExpression> ProposedColumn(Binder& binder,
                                                 const WriteTarget& target,
                                                 uint32_t column) {
  if (!target.IsGenerated(column) || target.IsStoredGenerated(column)) {
    return ProposedValue(target, column, false);
  }
  std::vector<ColumnIndex> read;
  return RowsNamed(QualifiedName{kExcluded}, binder, target, read)
    ->ExpandGeneratedColumn(column);
}

class KeyComparison final {
 public:
  KeyComparison(Binder& binder, const WriteTarget& target,
                const Identifier& known)
    : _binder{binder}, _target{target}, _known{known} {}

  std::unique_ptr<ParsedExpression> Of(const RelationKey& key) const {
    std::vector<std::unique_ptr<ParsedExpression>> parts;
    parts.reserve(key.columns.size() + key.computed.size() + 2);
    for (const auto column : key.columns) {
      parts.push_back(
        Equal(InBinary(*_target.columns[column].type,
                       std::make_unique<ColumnRefExpression>(
                         _target.names.bound[column], QualifiedName{_known})),
              ProposedValue(_target, column, true)));
    }
    const auto known = [&](const ParsedExpression& stored) {
      return OverKnown(stored);
    };
    const auto proposed = [&](const ParsedExpression& stored) {
      return OverProposed(stored);
    };
    for (const auto& part : key.computed) {
      parts.push_back(
        Equal(ValueOf(key, part, known), ValueOf(key, part, proposed)));
    }
    if (key.predicate) {
      parts.push_back(known(*key.predicate));
      parts.push_back(proposed(*key.predicate));
    }
    return ConjunctionExpression::Conjoin(std::move(parts));
  }

 private:
  static std::unique_ptr<ParsedExpression> ValueOf(
    const RelationKey& key, const RelationKey::Computed& part, auto&& over) {
    auto value = over(*part.expression);
    if (key.predicate) {
      value = std::make_unique<CaseExpression>(
        over(*key.predicate), std::move(value), ConstantExpression::Null());
    }
    return InBinary(*part.type, std::move(value));
  }

  static std::unique_ptr<ParsedExpression> Equal(
    std::unique_ptr<ParsedExpression> known,
    std::unique_ptr<ParsedExpression> proposed) {
    return std::make_unique<ComparisonExpression>(
      ExpressionType::COMPARE_EQUAL, std::move(known), std::move(proposed));
  }

  static std::unique_ptr<ParsedExpression> InBinary(
    const LogicalType& type, std::unique_ptr<ParsedExpression> value) {
    if (type.id() == LogicalTypeId::VARCHAR &&
        StringType::GetCollation(type).empty()) {
      return std::make_unique<CollateExpression>("binary", std::move(value));
    }
    return value;
  }

  std::unique_ptr<ParsedExpression> OverKnown(
    const ParsedExpression& stored) const {
    auto value = stored.Copy();
    std::vector<ColumnIndex> read;
    RowsNamed(QualifiedName{_known}, _binder, _target, read)
      ->PointToColumns(value);
    return value;
  }

  std::unique_ptr<ParsedExpression> OverProposed(
    const ParsedExpression& stored) const {
    auto value = stored.Copy();
    ReplaceColumns(value, [&](Oid oid) {
      return ProposedColumn(
        _binder, _target,
        sdb::connector::PositionOf(*_target.Definition(), oid));
    });
    return value;
  }

  Binder& _binder;
  const WriteTarget& _target;
  const Identifier& _known;
};

class ConflictExpressions final {
 public:
  using ExcludedValue = absl::FunctionRef<std::unique_ptr<ParsedExpression>(
    const ColumnRefExpression&)>;

  ConflictExpressions(const Identifier& table, ExcludedValue excluded)
    : _table{table}, _excluded{excluded} {}

  void Rewrite(std::unique_ptr<ParsedExpression>& expression) {
    switch (expression->GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        return Rewrite(expression, downCast<ColumnRefExpression>(*expression));
      case ExpressionClass::SUBQUERY:
        Rewrite(
          *downCast<SubqueryExpression>(*expression).SubqueryMutable()->node);
        break;
      case ExpressionClass::FUNCTION:
        if (auto& call = downCast<FunctionExpression>(*expression);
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
    RewriteExcluded(expression, column);
  }

  void Rewrite(QueryNode& subquery) {
    const auto pass = [](const auto&) {};
    bool has_own = false;
    const auto relation = [&](const TableRef& relation) {
      const auto* table = relation.type == TableReferenceType::BASE_TABLE
                            ? &downCast<BaseTableRef>(relation)
                            : nullptr;
      has_own |= relation.alias.empty() && table ? table->Table() == kExcluded
                                                 : relation.alias == kExcluded;
    };
    sdb::catalog::VisitTree(std::as_const(subquery),
                            sdb::catalog::TreeReader{pass, relation, pass});
    if (has_own) {
      return;
    }
    const auto replace = [&](std::unique_ptr<ParsedExpression>& expression) {
      if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
        RewriteExcluded(expression, downCast<ColumnRefExpression>(*expression));
      }
    };
    sdb::catalog::VisitTree(subquery, sdb::catalog::ReplacingTreeVisitor{
                                        {pass, pass, pass}, replace});
  }

  void RewriteExcluded(std::unique_ptr<ParsedExpression>& expression,
                       ColumnRefExpression& column) {
    const auto& parts = column.ColumnNames();
    if (parts.size() == 1 || parts.front() != kExcluded) {
      return;
    }
    auto value = _excluded(column);
    if (!value) {
      return;
    }
    for (size_t i = 2; i < parts.size(); ++i) {
      value = StructField(std::move(value), column, i);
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
      auto& lambda = downCast<LambdaExpression>(*expression);
      _lambda_parameters.push_back(lambda.ParameterNames());
      Rewrite(lambda.RightMutable());
      _lambda_parameters.pop_back();
    }
  }

  const Identifier& _table;
  ExcludedValue _excluded;
  std::vector<identifier_set_t> _lambda_parameters;
};

std::unique_ptr<TableRef> ExcludedRows(std::unique_ptr<SelectNode> rows) {
  return std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(rows)), Identifier{kExcluded});
}

QueryLocation ValueLocation(
  std::span<const std::unique_ptr<ParsedExpression>> row, size_t value) {
  return value < row.size() ? row[value]->GetQueryLocation() : QueryLocation{};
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
                              size_t given) {
  if (given != expected) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Column name/value mismatch for insert on \"",
                            target.name, "\": expected ", expected,
                            " columns but ", given, " values were supplied"));
  }
}

std::vector<uint32_t> Binder::ColumnsOfValues(
  const WriteTarget& target, size_t values,
  absl::FunctionRef<bool(size_t value)> is_default) {
  const auto& listed = target.listed;
  if (values > listed.size()) {
    target.RefuseValues(listed.size(), values);
  }
  std::vector<uint32_t> columns{listed.begin(), listed.begin() + values};
  const auto takes = [&](size_t value) {
    return !target.columns[columns[value]].generated || is_default(value);
  };
  if (!absl::c_all_of(std::views::iota(size_t{0}, values), takes)) {
    auto writable = target.Writable();
    if (values <= writable.size()) {
      writable.resize(values);
      columns = std::move(writable);
    }
  }
  if (values != listed.size()) {
    NoteWritten(target, columns);
  } else if (auto recorder = GetRecorder()) {
    recorder->Star(target.node);
  }
  return columns;
}

RowIndexes Binder::IndexesOf(const WriteTarget& target,
                             std::span<const uint32_t> columns) {
  RowIndexes indexes;
  if (absl::c_equal(columns, target.rows)) {
    return indexes;
  }
  for (size_t i = 0; i < target.rows.size(); ++i) {
    indexes.push_back(kOmitted);
  }
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto in_row = target.columns[columns[i]].in_row;
    if (in_row != RelationColumn::kNotInRow) {
      indexes[PhysicalIndex{in_row}] = i;
    }
  }
  return indexes;
}

std::vector<uint32_t> Binder::BindInsertColumns(
  const WriteTarget& target, std::span<const Identifier> names) {
  std::vector<uint32_t> columns;
  columns.reserve(names.size());
  std::vector<bool> is_named(target.columns.size());
  for (const auto& name : names) {
    const auto column = target.Get(name);
    if (is_named[column]) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                      ERR_MSG("column \"", name.GetIdentifierName(),
                              "\" specified more than once"));
    }
    is_named[column] = true;
    columns.push_back(column);
  }
  NoteWritten(target, columns, names);
  return columns;
}

void Binder::Omit(const WriteTarget& target, uint32_t column,
                  RowIndexes& indexes) {
  for (auto next = indexes.size(); next < target.rows.size(); ++next) {
    indexes.push_back(next);
  }
  indexes[PhysicalIndex{target.columns[column].in_row}] = kOmitted;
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
      Omit(target, columns[i], indexes);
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
                            InsertOverriding overriding,
                            std::span<const uint32_t> columns,
                            RowIndexes& indexes) {
  SDB_ASSERT(!values.values.empty());
  const auto& first = values.values.front();
  WithLocation(ValueLocation(first, columns.size()),
               [&] { CheckInsertCount(target, columns.size(), first.size()); });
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
          target.RefuseInsert(column);
        }
        if (!target.KeepsOwnValue(column, overriding)) {
          continue;
        }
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

void Binder::TypeBareParameters(BoundStatement& query,
                                absl::FunctionRef<LogicalType(idx_t)> type_of) {
  if (query.plan->type != LogicalOperatorType::LOGICAL_PROJECTION) {
    return;
  }
  auto& outputs = query.plan->expressions;
  for (idx_t i = 0; i < query.types.size(); ++i) {
    BoundParameterExpression::TakeKnownType(*outputs[i]);
  }
  for (idx_t i = 0; i < query.types.size(); ++i) {
    auto& output = outputs[i];
    if (BoundParameterExpression::IsUntyped(*output)) {
      if (const auto type = type_of(i); !type.IsUnknown()) {
        output =
          BoundCastExpression::AddCastToType(*this, std::move(output), type);
      }
    }
    if (query.types[i].IsUnknown()) {
      query.types[i] = output->GetReturnType();
    }
  }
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
    const auto passed = downCast<LogicalProjection>(*source).table_index;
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
  const auto name = is_excluded ? Identifier{kUpserted} : target.alias.name;
  const auto is_omitted = [&](uint32_t column) {
    return target.ServerFills() && !indexes.empty() &&
           indexes[PhysicalIndex{target.columns[column].in_row}] == kOmitted;
  };
  if (conflict.target.empty()) {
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
      if (target.HasUnknownDefault(column) && !target.source->on_conflict) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("ON CONFLICT cannot check the key column \"",
                  target.columns[column].name,
                  "\": the INSERT leaves it to the default of an attached "
                  "table"));
      }
      const auto& remote = std::get<RemoteRelation>(target.relation);
      return remote.object->columns[column].default_text.empty();
    });
  });

  auto merge = std::make_unique<MergeQueryNode>();
  BaseTableRef written{node.qualified_name};
  written.alias = is_excluded ? name : node.alias;
  written.reference = node.reference;
  written.seen = node.seen;
  written.node = node.node;
  const auto binder = CreateBinder(context, this);
  auto scan =
    binder->BindTable(written, target.relation, TableRefUse::DML_TARGET,
                      AclMode::NoRights, nullptr);
  merge->target = std::make_unique<BoundRefWrapper>(std::move(scan), binder);
  merge->target->alias = is_excluded ? target.alias.name : node.alias;

  const KeyComparison comparison{*this, target, name};
  std::vector<std::unique_ptr<ParsedExpression>> conditions;
  conditions.reserve(arbiters.size());
  for (const auto& key : arbiters) {
    conditions.push_back(comparison.Of(key));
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

  source = source ? ExcludedRows(SelectNode::AllOf(std::move(source)))
                  : std::make_unique<EmptyTableRef>();
  if (!per_row && !by_name) {
    if (!indexes.empty()) {
      for (const auto column : columns) {
        source->column_name_alias.push_back(target.names.bound[column]);
      }
      auto rows = std::make_unique<SelectNode>();
      rows->select_list.reserve(target.rows.size());
      for (idx_t i = 0; i < target.rows.size(); ++i) {
        const auto column = target.rows[i];
        rows->select_list.push_back(indexes[PhysicalIndex{i}] == kOmitted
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
      auto rows = SelectNode::AllOf(std::move(source));
      rows->modifiers.push_back(std::move(distinct));
      source = ExcludedRows(std::move(rows));
    }
  }
  merge->source = std::move(source);

  auto insert = std::make_unique<MergeIntoAction>();
  insert->action_type = MergeActionType::MERGE_INSERT;
  insert->column_order =
    per_row ? InsertColumnOrder::INSERT_BY_POSITION : node.column_order;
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
  merge->SetReturning(node.TakeReturning());
  if (conflict.action_type == OnConflictAction::NOTHING) {
    return merge;
  }

  const auto in_keys = InKeys(target, sdb::connector::KeysOf(target.relation));
  auto update = std::make_unique<MergeIntoAction>();
  update->action_type = MergeActionType::MERGE_UPDATE;
  update->column_order = node.column_order;
  update->on_conflict_update = per_row;
  for (const auto column : target.rows) {
    if (in_keys[column]) {
      update->exclude_columns.insert(target.names.bound[column]);
    }
  }
  const bool is_written = !!conflict.set_info;
  if (!is_written && (per_row || !by_name)) {
    conflict.set_info =
      ReplaceAll(target, WrittenColumns(node, target, columns), in_keys);
  }
  if (auto& set = conflict.set_info) {
    const auto excluded = [&](const ColumnRefExpression& written)
      -> std::unique_ptr<ParsedExpression> {
      if (is_excluded) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_AMBIGUOUS_ALIAS),
          ERR_MSG("Ambiguous reference to table \"", kExcluded,
                  "\" (duplicate alias \"", kExcluded,
                  "\", explicitly alias one of the tables using \"AS "
                  "my_alias\")"));
      }
      const auto& parts = written.ColumnNames();
      const auto column = target.Find(parts[1]);
      if (!column) {
        return nullptr;
      }
      NoteColumn(target, written, *column,
                 static_cast<uint32_t>(parts.size() - 2));
      RequireColumns(target, AclMode::Select, {&*column, 1});
      if (is_omitted(*column) && target.HasUnknownDefault(*column)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Cannot read excluded.\"", target.columns[*column].name,
                  "\": the INSERT leaves the column to the default of an "
                  "attached table"));
      }
      return ProposedColumn(*this, target, *column);
    };
    ConflictExpressions expressions{name, excluded};
    for (size_t i = 0; i < set->columns.size(); ++i) {
      auto& value = set->expressions[i];
      const auto column = target.Find(set->columns[i]);
      if (column && is_omitted(*column) &&
          value->Equals(
            ColumnRefExpression{set->columns[i], QualifiedName{kExcluded}})) {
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

void Binder::NoteColumn(const WriteTarget& target,
                        const ColumnRefExpression& written, uint32_t column,
                        uint32_t parts_after) {
  if (auto recorder = GetRecorder(); recorder && written.node != 0) {
    recorder->Column(written.node, target.columns[column].oid, parts_after);
    recorder->Name(written.node, parts_after, target.names.bound[column]);
  }
  NoteWritten(target, {&column, 1});
}

BoundConflictTarget Binder::BindConflictTarget(const InsertQueryNode& node,
                                               const WriteTarget& target) {
  const auto& conflict = *node.on_conflict_info;
  BoundConflictTarget result;
  const auto add_column = [&](uint32_t column) {
    result.columns.push_back(column);
    result.form.columns.push_back(target.columns[column].storage);
  };
  std::vector<ColumnIndex> read;
  std::shared_ptr<Binder> rows;
  const auto over_columns = [&](const ParsedExpression& written) {
    if (!rows) {
      auto known = RowsNamed(target.alias, *this, target, read);
      known->node = target.node;
      rows = CreateBinder(context, this);
      rows->bind_context.AddBinding(std::move(known));
    }
    auto expression = written.Copy();
    return sdb::connector::OverColumns(
      RowBinder{*rows, context, RowBinder::kIndex}.BindOverRow(expression));
  };
  std::vector<sdb::connector::ColumnId> numbers;
  numbers.reserve(target.rows.size());
  for (const auto column : target.rows) {
    numbers.push_back(target.columns[column].storage);
  }
  for (const auto& part : conflict.target) {
    if (part->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
      const auto& written = downCast<ColumnRefExpression>(*part);
      if (const auto& names = written.ColumnNames(); names.size() == 1) {
        const auto column = target.Get(names.front());
        NoteColumn(target, written, column, 0);
        add_column(column);
        continue;
      }
    }
    if (target.source) {
      continue;
    }
    const auto bound = over_columns(*part);
    if (bound->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      const auto column = target.rows[downCast<BoundColumnRefExpression>(*bound)
                                        .Binding()
                                        .column_index.GetIndex()];
      if (bound->GetReturnType().EqualsIncludingCollation(
            *target.columns[column].type)) {
        add_column(column);
        continue;
      }
    }
    result.form.expressions.push_back(
      sdb::connector::NormalizedExpression(*bound, numbers, context));
  }
  if (conflict.condition && !target.source) {
    result.form.predicate = sdb::connector::NormalizedConjuncts(
      over_columns(*conflict.condition), numbers, context);
  }
  auto used = result.columns;
  for (const auto& column : read) {
    used.push_back(static_cast<uint32_t>(column.GetPrimaryIndex()));
  }
  RequireColumns(target, AclMode::Select, used);
  return result;
}

bool Binder::BindConflict(InsertQueryNode& node, const WriteTarget& target,
                          std::span<const uint32_t> columns,
                          std::vector<RelationKey>& arbiters,
                          LogicalInsert& insert) {
  auto& conflict = *node.on_conflict_info;
  if (!conflict.constraint.empty()) {
    const auto key = KeyNamed(target, conflict.constraint);
    for (const auto column : key.columns) {
      conflict.target.push_back(
        std::make_unique<ColumnRefExpression>(target.names.bound[column]));
    }
    if (auto recorder = GetRecorder(); recorder && target.node != 0) {
      for (const auto& column : conflict.target) {
        column->node = recorder->NextNode();
      }
      recorder->ConflictTarget(target.node,
                               irs::utils::CopyOf(conflict.target));
    }
    conflict.constraint = {};
  }
  const auto written = WrittenColumns(node, target, columns);
  auto named = BindConflictTarget(node, target);
  if (const auto* remote = std::get_if<RemoteRelation>(&target.relation)) {
    auto clause = conflict.Copy();
    SpellClause(target, *clause);
    const bool updates = clause->action_type != OnConflictAction::NOTHING;
    if (updates && clause->target.empty()) {
      arbiters = ArbitersOf(View(), conflict, target, named);
      if (arbiters.size() == 1) {
        for (const auto column : arbiters.front().columns) {
          clause->target.push_back(
            std::make_unique<ColumnRefExpression>(target.names.bound[column]));
        }
      }
    }
    if (clause->action_type == OnConflictAction::REPLACE) {
      clause->set_info =
        ReplaceAll(target, written,
                   InKeys(target, sdb::connector::KeysOf(target.relation)));
      clause->action_type = OnConflictAction::UPDATE;
    }
    if ((!updates || !clause->target.empty()) &&
        sdb::catalog::SendsConflict(*remote, *clause)) {
      insert.on_conflict = std::move(clause);
      return true;
    }
  }

  arbiters = ArbitersOf(View(), conflict, target, named);
  insert.conflict_target = std::move(named.form);
  if (target.source || conflict.action_type == OnConflictAction::UPDATE) {
    return false;
  }
  if (conflict.action_type == OnConflictAction::NOTHING) {
    if (!arbiters.empty()) {
      insert.action_type = OnConflictAction::NOTHING;
    }
    return true;
  }
  if (arbiters.size() != 1) {
    return false;
  }
  const auto& key = arbiters.front();
  auto replaced = ReplacedBy(target, written, key);
  const auto [in_place, exact_key] = sdb::connector::ReplaceOnConflict(
    context, target.relation, key.columns, replaced.columns);
  auto known = exact_key ? InKeys(target, {&key, 1})
                         : std::vector<bool>(target.columns.size());
  for (const auto column : replaced.columns) {
    known[target.rows[column.index]] = true;
  }
  const auto old_row = node.returning_names.OldRow();
  if ((!replaced.whole_row && replaced.generated) ||
      !(in_place || (replaced.whole_row && exact_key)) ||
      !absl::c_all_of(node.returning_list, [&](const auto& expression) {
        return ReadsOnly(*expression, target, known) &&
               !ReturningClause::MayRead(*expression, old_row);
      })) {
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
  insert.conflict_target = {};
  for (const auto column : key.columns) {
    insert.conflict_target.columns.push_back(target.columns[column].storage);
  }
  insert.set_columns = std::move(replaced.columns);
  insert.replace_in_place = in_place;
  return true;
}

BoundStatement Binder::Bind(InsertStatement& statement) {
  return Bind(*statement.node);
}

BoundStatement Binder::BindInsert(InsertQueryNode& node, WriteTarget target) {
  target.RequireStoredColumn();
  if (auto expanded = TryExpandTriggers(node, target)) {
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
      refuse("INSERT BY NAME cannot be combined with DEFAULT VALUES");
    }
    if (!node.columns.empty()) {
      refuse("INSERT BY NAME cannot be combined with an explicit column list");
    }
    bind_source();
    source.names = SpellLike(target.names.bound, std::move(source.names));
    node.columns = source.names;
  }

  const auto columns = [&] -> std::vector<uint32_t> {
    if (!node.columns.empty()) {
      return BindInsertColumns(target, node.columns);
    }
    if (values) {
      const auto& rows = values->values;
      const auto extra = ValueLocation(rows.front(), target.listed.size());
      return WithLocation(extra, [&] {
        return ColumnsOfValues(target, rows.front().size(), [&](size_t value) {
          return absl::c_all_of(rows, [&](const auto& row) {
            return row[value]->GetExpressionType() ==
                   ExpressionType::VALUE_DEFAULT;
          });
        });
      });
    }
    if (node.select_statement) {
      bind_source();
      return WithLocation(
        OutputLocation(*source.plan, target.listed.size()), [&] {
          return ColumnsOfValues(target, source.types.size(),
                                 [](size_t) { return false; });
        });
    }
    return {};
  }();
  const bool finds_columns =
    node.column_order == InsertColumnOrder::INSERT_BY_NAME ||
    (node.columns.empty() && !node.default_values &&
     columns.size() != target.listed.size());
  if (auto recorder = GetRecorder();
      finds_columns && recorder && target.node != 0) {
    std::vector<Identifier> names;
    names.reserve(columns.size());
    for (const auto column : columns) {
      names.push_back(target.names.bound[column]);
    }
    recorder->InsertColumns(target.node, std::move(names));
  }
  auto indexes = IndexesOf(target, columns);
  if (values) {
    BindValuesList(*values, target, node.overriding, columns, indexes);
  } else if (node.select_statement) {
    for (const auto column : columns) {
      if (target.IsGenerated(column)) {
        target.RefuseInsert(column);
      }
      if (target.KeepsOwnValue(column, node.overriding)) {
        Omit(target, column, indexes);
      }
    }
  }
  if (node.select_statement) {
    if (!source_binder) {
      bind_source();
    }
    WithLocation(OutputLocation(*source.plan, columns.size()), [&] {
      CheckInsertCount(target, columns.size(), source.types.size());
    });
    TypeBareParameters(source, [&](idx_t i) {
      return target.KeepsGivenType(columns[i])
               ? LogicalType{LogicalTypeId::UNKNOWN}
               : *target.columns[columns[i]].type;
    });
  }
  RequireColumns(target, AclMode::Insert, columns);

  auto insert = std::make_unique<LogicalInsert>(target.relation, GetRunScope(),
                                                GenerateTableIndex());
  const auto bind_rows = [&] {
    if (source_binder) {
      MoveCorrelatedExpressions(*source_binder);
    }
    return BindInsertedRows(
      target, indexes,
      node.select_statement
        ? std::move(source.plan)
        : std::make_unique<LogicalDummyScan>(GenerateTableIndex()),
      source.types, insert->columns);
  };
  if (node.on_conflict_info) {
    std::vector<RelationKey> arbiters;
    if (!BindConflict(node, target, columns, arbiters, *insert)) {
      if (!target.source) {
        BoundStatement proposed;
        proposed.plan = bind_rows();
        proposed.names.reserve(target.rows.size());
        proposed.types.reserve(target.rows.size());
        for (const auto column : target.rows) {
          proposed.names.push_back(target.names.bound[column]);
          proposed.types.push_back(*target.columns[column].type);
        }
        source = std::move(proposed);
      } else if (source_binder) {
        MoveCorrelatedExpressions(*source_binder);
      }
      std::unique_ptr<TableRef> rows;
      if (source.plan) {
        const auto excluded = CreateBinder(context, this);
        excluded->bind_context.AddSubquery(source.plan->GetRootIndex(),
                                           Identifier{kExcluded}, {}, source);
        rows = std::make_unique<BoundRefWrapper>(std::move(source), excluded);
      }
      const auto merge = MergeOf(node, target, std::move(arbiters), columns,
                                 indexes, std::move(rows));
      auto& bases = global_binder_state->trigger_bases;
      if (bases.contains(&node)) {
        bases.try_emplace(merge.get());
      }
      auto result = BindNode(*merge, &insert->conflict_target);
      bases.erase(merge.get());
      return result;
    }
  }
  scope->writes.push_back(insert->table_index);
  RequireIndexCalls(target, nullptr);

  insert->AddChild(bind_rows());
  if (node.returning_list.empty()) {
    return CountOf(std::move(insert));
  }
  insert->return_chunk = true;
  auto returned = target.RowColumns();
  auto result =
    BindReturning(node.TakeReturning(), {.node = node,
                                         .target = target,
                                         .index = insert->table_index,
                                         .columns = returned});
  ReturnFrom(std::move(insert), result);
  return result;
}

}  // namespace duckdb
