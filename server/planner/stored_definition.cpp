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

#include "server/planner/stored_definition.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/parameter.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/keyword_reference.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/show.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/routine.hpp"
#include "server/planner/routine_body.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {
namespace {

using sdb::catalog::Builtins;
using sdb::catalog::CatalogView;
using sdb::catalog::FunctionDefinition;
using sdb::catalog::Kind;
using sdb::catalog::LocalRelation;
using sdb::catalog::Object;
using sdb::catalog::TreeReader;
using sdb::catalog::TypeDefinition;
using sdb::catalog::ViewDefinition;
using sdb::catalog::VisitTree;
using sdb::connector::RelationColumn;
using FunctionBody = decltype(FunctionDefinition::body);

bool IsPartOf(const Object& holder, sdb::catalog::Oid used) {
  return used == holder.header.oid ||
         absl::c_linear_search(sdb::catalog::PartsOf(holder), used);
}

bool RunsAsOwner(const Object& holder) {
  if (sdb::catalog::IsSession(holder.header.oid)) {
    return false;
  }
  if (const auto* view = holder.If<ViewDefinition>()) {
    return !view->security_invoker;
  }
  const auto* function = holder.If<FunctionDefinition>();
  return !function || function->security_definer;
}

template<typename Tree>
void CheckStorable(const Tree& tree, bool has_positions) {
  const auto refuse = [](std::string_view statement) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(statement, " is not allowed in a stored definition"));
  };
  const auto expression = [&](const ParsedExpression& node) {
    if (!has_positions &&
        node.GetExpressionClass() == ExpressionClass::PARAMETER) {
      ThrowNoParameter(downCast<ParameterExpression>(node));
    }
  };
  const auto relation = [&](const TableRef& node) {
    if (node.type == TableReferenceType::SHOW_REF &&
        !downCast<ShowRef>(node).query) {
      refuse("SHOW");
    }
  };
  const auto query = [&](const QueryNode& node) {
    if (node.type == QueryNodeType::COPY_QUERY_NODE) {
      refuse("COPY");
    }
  };
  VisitTree(tree, TreeReader{expression, relation, query});
}

RoutineBody PlainBody(const FunctionDefinition& function, FunctionBody body) {
  FunctionDefinition plain;
  plain.type = function.type;
  plain.parameters = function.parameters;
  plain.integer_division = function.integer_division;
  plain.body = std::move(body);
  return RoutineBody{plain};
}

std::optional<BoundStatement> BindIfTyped(Binder& binder,
                                          const Object& function,
                                          RoutineBody body) {
  try {
    return binder.BindBody(function, std::move(body));
  } catch (const irs::ParameterNotResolved&) {
    return std::nullopt;
  }
}

const Expression& InconsistentPart(const Expression& expression) {
  const Expression* part = nullptr;
  ExpressionIterator::EnumerateChildren(expression,
                                        [&](const Expression& child) {
                                          if (!part && !child.IsConsistent()) {
                                            part = &InconsistentPart(child);
                                          }
                                        });
  if (part) {
    return *part;
  }
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    const auto& call = downCast<BoundFunctionExpression>(expression);
    if (call.Function().HasBindLambdaCallback()) {
      const auto lambda =
        downCast<LambdaFunctionData>(*call.BindInfo()).GetLambdaExpression();
      if (lambda && !lambda->IsConsistent()) {
        return InconsistentPart(*lambda);
      }
    }
  }
  return expression;
}

enum class Gives : uint8_t {
  Value,
  Rows,
  Fields,
};

Gives WhatGives(const FunctionDefinition& function, const RoutineBody& body) {
  if (!body.query) {
    return Gives::Value;
  }
  return GivesFields(function, *body.query) ? Gives::Fields : Gives::Rows;
}

bool Fits(ClientContext& context, const LogicalType& type,
          const LogicalType& wanted) {
  return type.id() == LogicalTypeId::UNKNOWN ||
         !ResultNeedsCast(type, wanted) ||
         CastFunctionSet::Get().HasCast(context, type, wanted);
}

bool TakesTimeZone(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& part) {
    return part.id() == LogicalTypeId::TIMESTAMP_TZ ||
           part.id() == LogicalTypeId::TIMESTAMP_TZ_NS ||
           part.id() == LogicalTypeId::TIME_TZ;
  });
}

bool IsLiteral(const ParsedExpression& tree) {
  return tree.GetExpressionClass() == ExpressionClass::CAST
           ? IsLiteral(downCast<CastExpression>(tree).Child())
           : tree.GetExpressionClass() == ExpressionClass::CONSTANT;
}

bool IsWrittenText(const ParsedExpression& tree) {
  const auto& value = tree.GetExpressionClass() == ExpressionClass::CAST
                        ? downCast<CastExpression>(tree).Child()
                        : tree;
  return value.GetExpressionClass() == ExpressionClass::CONSTANT &&
         downCast<ConstantExpression>(value).GetLiteral().kind ==
           LiteralKind::STRING;
}

template<typename Pointer>
void ReplaceKeywords(Pointer& tree) {
  const auto replace = [](std::unique_ptr<ParsedExpression>& child) {
    ReplaceKeywords(child);
  };
  if constexpr (std::is_same_v<typename Pointer::element_type, QueryNode>) {
    ParsedExpressionIterator::EnumerateQueryNodeChildren(*tree, replace);
  } else {
    switch (tree->GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        if (auto function =
              KeywordFunction(downCast<ColumnRefExpression>(*tree))) {
          tree = std::move(function);
        }
        return;
      case ExpressionClass::SUBQUERY:
        ReplaceKeywords(
          downCast<SubqueryExpression>(*tree).SubqueryMutable()->node);
        break;
      default:
        break;
    }
    ParsedExpressionIterator::EnumerateChildren(*tree, replace);
  }
}

void CheckResult(ClientContext& context, const FunctionDefinition& function,
                 std::span<const LogicalType> types, Gives gives) {
  const auto& declared = function.result;
  if (declared.empty() || types.empty() ||
      (declared.size() == 1 && IsVoid(declared.front().type))) {
    return;
  }
  const auto name_of = [](const LogicalType& type) {
    return absl::AsciiStrToLower(type.ToString());
  };
  const auto refuse = [](std::string_view type, std::string_view detail) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
      ERR_MSG("return type mismatch in function declared to return ", type),
      ERR_DETAIL(detail));
  };
  const auto wanted = ResultTypeOf(function);
  if (gives == Gives::Value || (gives == Gives::Rows && declared.size() == 1)) {
    if (!Fits(context, types.front(), wanted)) {
      refuse(name_of(wanted), absl::StrCat("Actual return type is ",
                                           name_of(types.front()), "."));
    }
    if (types.size() != 1) {
      refuse(name_of(wanted),
             "Final statement must return exactly one column.");
    }
    return;
  }
  const auto name = gives == Gives::Fields ? name_of(wanted) : "record";
  const auto& columns = StructType::GetChildTypes(wanted);
  for (size_t i = 0; i != std::min(types.size(), columns.size()); ++i) {
    if (const auto& column = columns[i].second;
        !Fits(context, types[i], column)) {
      refuse(name, absl::StrCat("Final statement returns ", name_of(types[i]),
                                " instead of ", name_of(column), " at column ",
                                i + 1, "."));
    }
  }
  if (types.size() != columns.size()) {
    refuse(name, absl::StrCat("Final statement returns too ",
                              types.size() > columns.size() ? "many" : "few",
                              " columns."));
  }
}

class Creation final {
 public:
  Creation(Binder& caller, const StoredIn& in)
    : in{in},
      caller{caller},
      callers{caller.View()},
      view{in.view ? *in.view : callers},
      rows{recorder.NextNode()},
      binder{NewBinder()} {
    binder->Record(recorder);
  }
  Creation(const Creation&) = delete;

  template<typename Tree>
  void Number(Tree& tree) {
    recorder.Number(tree);
    const auto note = [&](const ParsedExpression& node) {
      if (node.GetExpressionClass() != ExpressionClass::CONSTANT ||
          !node.GetQueryLocation().IsValid()) {
        return;
      }
      const auto& literal = downCast<ConstantExpression>(node).GetLiteral();
      if (literal.kind == LiteralKind::STRING) {
        _texts.try_emplace(node.GetQueryLocation().Start(), literal.text,
                           node.node);
      }
    };
    VisitTree(std::as_const(tree), TreeReader{note, [](const TableRef&) {},
                                              [](const QueryNode&) {}});
  }

  template<typename Tree>
  void BindBody(const std::shared_ptr<Tree>& tree) {
    const auto bound = binder->BindBody(
      in.holder, PlainBody(in.holder.As<FunctionDefinition>(), BodyOf(tree)));
    MarkLabels(*bound.plan);
  }

  void BindQuery(const std::shared_ptr<QueryNode>& tree, StoredResult& result) {
    if (in.place == StoredPlace::FunctionBody) {
      BindBody(tree);
      return;
    }
    const auto copy = tree->Copy();
    if (in.place == StoredPlace::ViewQuery) {
      binder->AddBoundView(in.holder);
      auto bound = binder->Bind(*copy);
      MarkLabels(*bound.plan);
      TakeColumns(std::move(bound), result);
      return;
    }
    const auto& table = view.Get(in.holder.header.parent);
    const LocalRelation relation{
      .version = &view.VersionOf(table.header.oid),
      .object = &table,
    };
    const auto bound = binder->BindTrigger(
      in.holder, *copy,
      List(relation, sdb::connector::ColumnsOf(binder->context, relation)),
      rows);
    MarkLabels(*bound.plan);
  }

  LogicalType BindValue(const ParsedExpression& tree) {
    auto copy = tree.Copy();
    switch (in.place) {
      case StoredPlace::ColumnDefault:
      case StoredPlace::DomainDefault: {
        ConstantBinder constant{*binder, binder->context, "DEFAULT value",
                                ERRCODE_FEATURE_NOT_SUPPORTED};
        const auto bound = Bind(constant, copy);
        if (in.place == StoredPlace::DomainDefault && bound->IsFoldable()) {
          ExpressionExecutor::EvaluateScalar(binder->context, *bound);
        }
        return bound->GetReturnType();
      }
      case StoredPlace::ParameterDefault:
        return BindDefault(tree, copy);
      case StoredPlace::DomainCheck: {
        binder->bind_context.AddGenericBinding(
          binder->GenerateTableIndex(), Identifier{"domain"},
          {Identifier{"value"}}, {in.holder.As<TypeDefinition>().type.Base()});
        RowBinder row{*binder, binder->context, RowBinder::kCheck};
        return RequireCondition(*Bind(row, copy));
      }
      case StoredPlace::StoredColumn:
        return BindOwnRow(RowBinder::kGenerated, copy)->GetReturnType();
      case StoredPlace::VirtualColumn: {
        const auto bound = BindOwnRow(RowBinder::kGenerated, copy);
        RequireComputedByReaders(*bound);
        return bound->GetReturnType();
      }
      case StoredPlace::TableCheck:
        return RequireCondition(*BindOwnRow(RowBinder::kCheck, copy));
      default: {
        const auto bound = BindRow(*RowSource(), RowBinder::kIndex, copy);
        RequireImmutableKey(*bound);
        return ExpressionBinder::GetExpressionReturnType(*bound);
      }
    }
  }

  const Object* RowSource() const {
    switch (in.place) {
      case StoredPlace::StoredColumn:
      case StoredPlace::VirtualColumn:
      case StoredPlace::TableCheck:
        return &in.holder;
      case StoredPlace::IndexKey:
      case StoredPlace::IndexPredicate:
        return &view.Get(in.holder.header.parent);
      default:
        return nullptr;
    }
  }

  void Finish(StoredResult& result) const {
    result.used = recorder.Used();
    result.seen = recorder.SeenOf(rows);
    const auto used = recorder.SessionObject();
    result.session_object = callers.Holding(used);
    if (used != 0 && !view.Holding(used) && !IsPartOf(in.holder, used)) {
      ThrowOfAnotherInstance();
    }
  }

  const StoredIn& in;
  Binder& caller;
  const CatalogView& callers;
  const CatalogView view;
  DefinitionRecorder recorder;
  const uint32_t rows;
  const std::shared_ptr<Binder> binder;

 private:
  std::shared_ptr<Binder> NewBinder() const {
    auto created = Binder::CreateBinder(caller.context, view);
    auto names = caller.GetLookup().Scope();
    const auto* function = in.holder.If<FunctionDefinition>();
    if (function && function->search_path) {
      names.path = std::make_shared<const sdb::catalog::SearchPath>(
        sdb::catalog::ParseSearchPath(*function->search_path));
      if (const auto place = view.PlaceOf(in.holder)) {
        names.place = place;
      }
    }
    auto& scope = created->NewScope(
      {caller.context, view, std::move(names), caller.GetLookup().ActsAs()});
    scope.unchecked = true;
    if (RunsAsOwner(in.holder)) {
      scope.secrets = sdb::catalog::SecretsOf::InstanceOnly;
    }
    created->Enter(scope);
    created->Create(in.holder);
    return created;
  }

  static FunctionBody BodyOf(sdb::catalog::StoredExpression tree) {
    return tree;
  }
  static FunctionBody BodyOf(sdb::catalog::StoredQuery tree) {
    return std::vector{std::move(tree)};
  }

  void MarkLabels(const LogicalOperator& plan) {
    LogicalOperatorVisitor::EnumerateExpressions(
      plan, [&](const std::unique_ptr<Expression>* expression) {
        MarkLabels(**expression);
      });
    for (const auto& child : plan.children) {
      MarkLabels(*child);
    }
  }

  void MarkLabels(const Expression& bound) {
    if (bound.GetExpressionType() == ExpressionType::OPERATOR_CAST) {
      const auto& cast = downCast<BoundFunctionExpression>(bound);
      const auto& value = BoundCastExpression::Child(cast);
      if (value.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
        MarkLabel(downCast<BoundConstantExpression>(value),
                  cast.GetReturnType().Base());
      }
    }
    ExpressionIterator::EnumerateChildren(
      bound, [&](const Expression& child) { MarkLabels(child); });
  }

  void MarkLabel(const BoundConstantExpression& constant,
                 const LogicalType& type) {
    const auto& value = constant.GetValue();
    const auto it = _texts.find(constant.GetQueryLocation().Start());
    if (it == _texts.end() || value.IsNull() ||
        value.type().id() != LogicalTypeId::VARCHAR) {
      return;
    }
    const auto& [text, node] = it->second;
    if (TakesTimeZone(type)) {
      FixTimeZone(value, type, node);
    }
    if (type.id() != LogicalTypeId::ENUM) {
      return;
    }
    const auto& object = view.Holding(type.Oid());
    if (object && text == StringValue::Get(value) &&
        EnumType::GetPos(type, string_t{text}) >= 0) {
      recorder.Label(node, *object);
    }
  }

  // Without an offset, each session would read the text in its own time zone
  void FixTimeZone(const Value& text, const LogicalType& type, uint32_t node) {
    if (in.place == StoredPlace::FunctionBody) {
      return;
    }
    if (const auto value = text.TryCastAs(binder->context, type)) {
      recorder.Text(node, StringValue::Get(value->CastAs(
                            binder->context, LogicalType::VARCHAR)));
    }
  }

  static void TakeColumns(BoundStatement bound, StoredResult& result) {
    result.names = std::move(bound.names);
    result.types.reserve(bound.types.size());
    for (const auto& type : bound.types) {
      result.types.push_back(WithoutRemoteName(type));
    }
  }

  SeenRelation List(const LocalRelation& relation,
                    std::span<const RelationColumn> columns) {
    auto seen = FullNameOf(view, relation);
    Binder::ListColumns(seen, columns);
    recorder.Found(rows, {}, seen);
    return seen;
  }

  void RequireValue(const Expression& literal) {
    ExpressionExecutor::EvaluateScalar(
      binder->context, *BoundCastExpression::AddCastToType(
                         *binder, literal.Copy(), in.target.Base()));
  }

  std::unique_ptr<Expression> Bind(ExpressionBinder& expression,
                                   std::unique_ptr<ParsedExpression>& tree) {
    const bool is_text = IsWrittenText(*tree);
    auto bound = expression.Bind(tree);
    if (in.target.id() == LogicalTypeId::ANY) {
      MarkLabels(*bound);
      return bound;
    }
    const auto& type = bound->GetReturnType();
    if (!Fits(binder->context, type, in.target)) {
      const auto& lookup = binder->GetLookup();
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("column \"", in.name, "\" is of type ",
                sdb::catalog::TypeName(lookup, in.target),
                " but default expression is of type ",
                sdb::catalog::TypeName(lookup, type)),
        ERR_HINT("You will need to rewrite or cast the expression."));
    }
    if (is_text) {
      RequireValue(*bound);
    }
    bound =
      BoundCastExpression::AddCastToType(*binder, std::move(bound), in.target);
    MarkLabels(*bound);
    return bound;
  }

  LogicalType BindDefault(const ParsedExpression& tree,
                          std::unique_ptr<ParsedExpression>& copy) {
    ConstantBinder constant{
      *binder, binder->context,
      absl::StrCat("Default value for parameter \"", in.name, "\"")};
    auto bound = constant.Bind(copy);
    auto type = bound->GetReturnType();
    if (in.target.id() == LogicalTypeId::ANY) {
      return type;
    }
    if (!Fits(binder->context, type, in.target)) {
      const auto& lookup = binder->GetLookup();
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("argument of DEFAULT must be type ",
                sdb::catalog::TypeName(lookup, in.target), ", not type ",
                sdb::catalog::TypeName(lookup, type)));
    }
    if (IsLiteral(tree)) {
      RequireValue(*bound);
    }
    MarkLabels(*BoundCastExpression::AddCastToType(*binder, std::move(bound),
                                                   in.target));
    return type;
  }

  std::unique_ptr<Expression> BindRow(const Object& relation,
                                      RowBinder::Clause clause,
                                      std::unique_ptr<ParsedExpression>& tree) {
    std::vector<ColumnIndex> read;
    auto& table = binder->AddRows(relation, read);
    table.node = rows;
    table.alias =
      AliasOf({}, List(std::get<LocalRelation>(*table.relation), table.columns),
              sdb::catalog::IsSession(relation.header.oid));
    recorder.ReadsRowsOf(relation.header.oid);
    ExpressionBinder::QualifyColumnNames(*binder, tree);
    RowBinder row{*binder, binder->context, clause};
    return Bind(row, tree);
  }

  std::unique_ptr<Expression> BindOwnRow(
    RowBinder::Clause clause, std::unique_ptr<ParsedExpression>& tree) {
    auto bound = BindRow(in.holder, clause, tree);
    for (const auto& column : recorder.SeenOf(rows).columns) {
      if (column.is_virtual) {
        RowBinder::ThrowSystemColumn(column.name, clause);
      }
    }
    return bound;
  }

  LogicalType RequireCondition(const Expression& bound) const {
    const auto& type = bound.GetReturnType();
    if (type.id() != LogicalTypeId::BOOLEAN && !bound.IsFoldable()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("argument of CHECK must be type boolean, not type ",
                sdb::catalog::TypeName(binder->GetLookup(), type)));
    }
    return type;
  }

  bool DependsOnSession() const {
    return binder->GetStatementProperties().always_require_rebind;
  }

  void RequireComputedByReaders(const Expression& bound) const {
    if (!bound.IsConsistent() || DependsOnSession()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG("generation expression is not immutable"));
    }
    if (absl::c_any_of(recorder.Used(), [&](sdb::catalog::Oid used) {
          const auto& object = view.Find(used);
          return object && object->header.kind == Kind::Function;
        })) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("generation expression uses user-defined function"),
        ERR_DETAIL("Virtual generated columns that make use of user-defined "
                   "functions are not yet supported."));
    }
  }

  void RequireImmutableKey(const Expression& bound) const {
    constexpr std::string_view kRefusal =
      "Index keys cannot contain expressions with side effects.";
    if (!bound.IsConsistent()) {
      const auto& part =
        downCast<BoundFunctionExpression>(InconsistentPart(bound));
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG(kRefusal, " Function \"", part.Function().GetName(),
                "\" is not immutable."));
    }
    if (DependsOnSession()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG(kRefusal));
    }
  }

  struct Text {
    std::string_view text;
    uint32_t node = 0;
  };

  irs::containers::FlatHashMap<uint32_t, Text> _texts;
};

std::string_view ColumnAt(const Object& relation, idx_t position) {
  const auto name_in = [&](const auto& columns) {
    return position != 0 && position <= columns.size()
             ? std::string_view{columns[position - 1].name}
             : std::string_view{};
  };
  const auto* table = relation.If<sdb::catalog::TableDefinition>();
  return table ? name_in(table->columns)
               : name_in(relation.As<sdb::catalog::ViewDefinition>().columns);
}

void NamePositions(const Object& relation,
                   std::unique_ptr<ParsedExpression>& tree) {
  switch (tree->GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return;
    case ExpressionClass::POSITIONAL_REFERENCE: {
      const auto name = ColumnAt(
        relation, downCast<PositionalReferenceExpression>(*tree).Index());
      if (name.empty()) {
        return;
      }
      auto column = std::make_unique<ColumnRefExpression>(
        Identifier{name}, Identifier{relation.header.name});
      column->SetAlias(tree->GetAlias());
      column->SetQueryLocation(tree->GetQueryLocation());
      tree = std::move(column);
      return;
    }
    default:
      ParsedExpressionIterator::EnumerateChildren(
        *tree, [&](std::unique_ptr<ParsedExpression>& child) {
          NamePositions(relation, child);
        });
  }
}

template<typename Result, typename Tree>
Result Written(Creation& creation, std::shared_ptr<Tree> tree, Result result) {
  creation.recorder.Write(*tree);
  creation.Finish(result);
  ReplaceKeywords(tree);
  result.tree = std::move(tree);
  return result;
}

}  // namespace

StoredQueryTree Store(Binder& binder, const StoredIn& in,
                      const QueryNode& parsed) {
  CheckStorable(parsed, in.place == StoredPlace::FunctionBody);
  const auto store = [&](bool leaves_text_bodies) {
    Creation creation{binder, in};
    if (leaves_text_bodies) {
      creation.binder->LeaveTextBodies();
    }
    std::shared_ptr<QueryNode> tree{parsed.Copy()};
    creation.Number(*tree);
    StoredQueryTree result;
    creation.BindQuery(tree, result);
    return Written(creation, std::move(tree), std::move(result));
  };
  if (in.place == StoredPlace::ViewQuery) {
    try {
      return store(true);
    } catch (const irs::ParameterNotResolved&) {
      return store(false);
    }
  }
  return store(false);
}

StoredExpressionTree Store(Binder& binder, const StoredIn& in,
                           const ParsedExpression& parsed) {
  CheckStorable(parsed, in.place == StoredPlace::FunctionBody);
  Creation creation{binder, in};
  auto tree = parsed.Copy();
  if (const auto* relation = creation.RowSource()) {
    NamePositions(*relation, tree);
  }
  creation.Number(*tree);
  StoredExpressionTree result;
  if (in.place == StoredPlace::FunctionBody) {
    std::shared_ptr<ParsedExpression> body{std::move(tree)};
    creation.BindBody(body);
    return Written(creation, std::move(body), std::move(result));
  }
  result.types.push_back(WithoutRemoteName(creation.BindValue(*tree)));
  creation.recorder.TakeColumnsOfRow(tree);
  return Written(creation, std::shared_ptr<ParsedExpression>{std::move(tree)},
                 std::move(result));
}

void CheckBody(Binder& binder, const CatalogView& view,
               const Object& function) {
  const auto& definition = function.As<FunctionDefinition>();
  const auto own = Binder::CreateBinder(binder.context, view);
  own->Enter(own->NewScope({binder.context, view, binder.GetLookup().Scope(),
                            binder.GetLookup().ActsAs()}));
  own->Scope().unchecked = true;
  own->Enter(own->ScopeOf(function));
  own->Create(function);
  auto body = PlainBody(definition, definition.body);
  const auto gives = WhatGives(definition, body);
  const auto bound = InBody(
    function, [&] { return BindIfTyped(*own, function, std::move(body)); });
  if (bound) {
    CheckResult(binder.context, definition, bound->types, gives);
  }
}

std::vector<LogicalType> BindAgain(ClientContext& context,
                                   const Object& object) {
  const auto binder = Binder::CreateBinder(context);
  binder->Scope().unchecked = true;
  binder->FollowTypes();
  if (object.header.kind == Kind::View) {
    auto types = binder->TypesOfView(object);
    absl::c_transform(types, types.begin(), WithoutRemoteName);
    return types;
  }
  if (const auto* trigger = object.If<sdb::catalog::TriggerDefinition>()) {
    const auto body = trigger->body->Copy();
    binder->BindTrigger(object, *body, trigger->seen, 0);
    return {};
  }
  const auto& function = object.As<FunctionDefinition>();
  if (std::holds_alternative<std::string>(function.body)) {
    return {};
  }
  binder->Enter(binder->ScopeOf(object));
  auto body = PlainBody(function, function.body);
  const auto gives = WhatGives(function, body);
  const auto bound =
    InBody(object, [&] { return binder->BindBody(object, std::move(body)); });
  CheckResult(context, function, bound.types, gives);
  return {};
}

const Object* FindBuiltinCall(const FunctionExpression& call) {
  const auto& name = call.GetQualifiedName();
  if (call.IsBuiltin()) {
    return Builtins::Get().Find(call.reference.builtin, name.name);
  }
  if (name.IsQualified() &&
      (name.temporary || !name.place.empty() ||
       name.schema != irs::StaticStrings::kPgCatalogSchema)) {
    return nullptr;
  }
  for (const auto kind :
       {Kind::ScalarFunction, Kind::Function, Kind::Aggregate}) {
    if (const auto* builtin = Builtins::Get().Find(kind, name.name)) {
      return builtin;
    }
  }
  return nullptr;
}

void ReferToTypes(Binder& binder, ParsedExpression& tree) {
  const auto refer = [&](ParsedExpression& node) {
    if (node.GetExpressionClass() != ExpressionClass::TYPE) {
      return;
    }
    auto& type = downCast<TypeExpression>(node);
    if (type.GetBoundType().id() != LogicalTypeId::INVALID) {
      return;
    }
    const auto found = binder.GetType(type.GetQualifiedName(), type.reference,
                                      type.GetQueryLocation());
    type.reference = ReferenceTo(found);
    if (auto recorder = binder.GetRecorder()) {
      recorder->Found(type.node, *found.object, type.reference);
    }
  };
  VisitTree(tree, {
                    .expression = refer,
                    .relation = [](std::unique_ptr<TableRef>&) {},
                    .query = [](QueryNode&) {},
                  });
}

void EnterUnchecked(Binder& binder) {
  const auto& names = binder.GetLookup();
  auto acting = names.ActsAs();
  acting.lookups = &sdb::catalog::RoleAccess::System();
  auto& scope =
    binder.NewBodyScope({binder.context, binder.View(), names.Scope(), acting});
  scope.unchecked = true;
  binder.Enter(scope);
}

LogicalType WithoutRemoteName(const LogicalType& type) {
  return TypeVisitor::VisitReplace(type, [](const LogicalType& part) {
    return part.IsNamed() && part.Oid() == 0 ? part.WithoutName() : part;
  });
}

void ThrowOfAnotherInstance() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("a definition cannot use types, functions or text "
                          "search dictionaries of another instance"));
}

}  // namespace duckdb
