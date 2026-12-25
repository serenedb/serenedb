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

#include "iresearch/planner/stored_definition.hpp"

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

#include "catalog/references.h"
#include "catalog/search_path.h"
#include "catalog/statement/describe.h"
#include "catalog/tree.h"
#include "catalog/view.h"
#include "connector/relation_plan.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/keyword_reference.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/body_error.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/expression_binder/row_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/name_finder.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/routine_body.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::CatalogView;
using sdb::catalog::FunctionDefinition;
using sdb::catalog::Kind;
using sdb::catalog::LocalRelation;
using sdb::catalog::Object;
using sdb::catalog::TreeReader;
using sdb::catalog::TypeDefinition;
using sdb::catalog::ViewDefinition;
using sdb::connector::RelationColumn;
using FunctionBody = decltype(FunctionDefinition::body);
using Stars = DefinitionRecorder::Stars;

bool HasPositions(const Object& holder) {
  const auto* function = holder.If<FunctionDefinition>();
  return function && !IsMacro(*function);
}

bool HasOpenTypes(const FunctionDefinition& function) {
  return absl::c_any_of(function.parameters, [](const auto& parameter) {
    return parameter.IsInput() && !parameter.type;
  });
}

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

Stars StarsOf(const Object& holder) {
  return HasPositions(holder) || holder.header.kind == Kind::Trigger
           ? Stars::OfToday
           : Stars::Now;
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
      ThrowNoParameter(node.Cast<ParameterExpression>());
    }
  };
  const auto relation = [&](const TableRef& node) {
    if (node.type == TableReferenceType::SHOW_REF &&
        !node.Cast<ShowRef>().query) {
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
  } catch (const Exception& error) {
    if (ErrorData{error}.Type() != ExceptionType::PARAMETER_NOT_RESOLVED) {
      throw;
    }
  }
  return std::nullopt;
}

const Expression& InconsistentPart(const Expression& expression) {
  const Expression* part = nullptr;
  ExpressionIterator::EnumerateChildren(
    expression, [&](const Expression& child) {
      if (!part && !child.IsConsistent()) {
        part = &InconsistentPart(child);
      }
    });
  if (part) {
    return *part;
  }
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    const auto& call = expression.Cast<BoundFunctionExpression>();
    if (call.Function().HasBindLambdaCallback()) {
      const auto lambda =
        call.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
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
  GetCastFunctionInput input{context};
  return type.id() == LogicalTypeId::UNKNOWN ||
         !ResultNeedsCast(type, wanted) ||
         !CastFunctionSet::Get()
            .GetCastFunction(type, wanted, input)
            .IsNullCast();
}

bool IsLiteral(const ParsedExpression& tree) {
  return tree.GetExpressionClass() == ExpressionClass::CAST
           ? IsLiteral(tree.Cast<CastExpression>().Child())
           : tree.GetExpressionClass() == ExpressionClass::CONSTANT;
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
              KeywordFunction(tree->template Cast<ColumnRefExpression>())) {
          tree = std::move(function);
        }
        return;
      case ExpressionClass::SUBQUERY:
        ReplaceKeywords(
          tree->template Cast<SubqueryExpression>().SubqueryMutable()->node);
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
  if (gives == Gives::Value ||
      (gives == Gives::Rows && declared.size() == 1)) {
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
      recorder{StarsOf(in.holder)},
      rows{recorder.NextNode()},
      binder{NewBinder()} {
    binder->Record(recorder);
  }
  Creation(const Creation&) = delete;

  template<typename Tree>
  void BindBody(const std::shared_ptr<Tree>& tree, StoredResult& result) {
    const auto& function = in.holder.As<FunctionDefinition>();
    const bool is_open = HasOpenTypes(function);
    const auto checker = is_open ? NewBinder() : binder;
    auto bound =
      BindIfTyped(*checker, in.holder, PlainBody(function, BodyOf(tree)));
    if (bound && !is_open) {
      TakeColumns(*std::move(bound), result);
      return;
    }
    FindNames(*binder, in.holder, *tree);
  }

  void BindQuery(const std::shared_ptr<QueryNode>& tree, StoredResult& result) {
    if (in.place == StoredPlace::FunctionBody) {
      BindBody(tree, result);
      return;
    }
    const auto copy = tree->Copy();
    if (in.place == StoredPlace::ViewQuery) {
      binder->AddBoundView(in.holder);
      TakeColumns(binder->Bind(*copy), result);
      return;
    }
    const auto& table = view.Get(in.holder.header.parent);
    const LocalRelation relation{
      .version = &view.VersionOf(table.header.oid),
      .object = &table,
    };
    binder->BindTrigger(
      in.holder, *copy,
      List(relation, sdb::connector::ColumnsOf(binder->context, relation)),
      rows);
  }

  LogicalType BindValue(const ParsedExpression& tree) {
    auto copy = tree.Copy();
    switch (in.place) {
      case StoredPlace::ColumnDefault:
      case StoredPlace::DomainDefault: {
        ConstantBinder constant{*binder, binder->context, "DEFAULT value"};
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
          {Identifier{"value"}},
          {in.holder.As<TypeDefinition>().type.Base()});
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
        const auto bound = BindRow(view.Get(in.holder.header.parent),
                                   RowBinder::kIndex, copy);
        RequireImmutableKey(*bound);
        return ExpressionBinder::GetExpressionReturnType(*bound);
      }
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
    result.has_star = recorder.HasStar();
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
    auto& scope =
      created->NewScope({caller.context, view, std::move(names),
                         caller.GetLookup().ActsAs()});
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

  static void TakeColumns(BoundStatement bound, StoredResult& result) {
    result.names = std::move(bound.names);
    result.types.reserve(bound.types.size());
    for (const auto& type : bound.types) {
      result.types.push_back(WithoutRemoteName(type));
    }
    result.sources.reserve(result.names.size());
    for (size_t i = 0; i != result.names.size(); ++i) {
      result.sources.push_back(
        i < bound.sources.size() ? bound.sources[i].column : 0);
    }
  }

  SeenRelation List(const LocalRelation& relation,
                    std::span<const RelationColumn> columns) {
    auto seen = FullNameOf(view, relation);
    Binder::ListColumns(seen, columns);
    recorder.Found(rows, {}, seen);
    return seen;
  }

  std::unique_ptr<Expression> Bind(ExpressionBinder& expression,
                                   std::unique_ptr<ParsedExpression>& tree) {
    if (in.target.id() != LogicalTypeId::ANY) {
      expression.target_type = in.target;
    }
    return expression.Bind(tree);
  }

  LogicalType BindDefault(const ParsedExpression& tree,
                          std::unique_ptr<ParsedExpression>& copy) {
    ConstantBinder constant{
      *binder, binder->context,
      absl::StrCat("Default value for parameter \"", in.parameter, "\"")};
    auto bound = constant.Bind(copy);
    auto type = bound->GetReturnType();
    if (in.target.id() == LogicalTypeId::ANY) {
      return type;
    }
    if (!Fits(binder->context, type, in.target)) {
      const auto& lookup = binder->GetLookup();
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("argument of DEFAULT must be type ",
                              sdb::catalog::TypeName(lookup, in.target),
                              ", not type ",
                              sdb::catalog::TypeName(lookup, type)));
    }
    if (IsLiteral(tree)) {
      ExpressionExecutor::EvaluateScalar(
        binder->context, *BoundCastExpression::AddCastToType(
                           *binder, std::move(bound), in.target));
    }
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
      if (column.column == 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                        ERR_MSG("cannot use system column \"", column.name,
                                "\" in ", clause.one));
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
      const auto& part = InconsistentPart(bound).Cast<BoundFunctionExpression>();
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG(kRefusal, " Function \"",
                              part.Function().GetName(),
                              "\" is not immutable."));
    }
    if (DependsOnSession()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG(kRefusal));
    }
  }
};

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
  CheckStorable(parsed, HasPositions(in.holder));
  Creation creation{binder, in};
  std::shared_ptr<QueryNode> tree{parsed.Copy()};
  creation.recorder.Number(*tree);
  StoredQueryTree result;
  creation.BindQuery(tree, result);
  return Written(creation, std::move(tree), std::move(result));
}

StoredExpressionTree Store(Binder& binder, const StoredIn& in,
                           const ParsedExpression& parsed) {
  CheckStorable(parsed, in.place == StoredPlace::FunctionBody &&
                          HasPositions(in.holder));
  Creation creation{binder, in};
  auto tree = parsed.Copy();
  creation.recorder.Number(*tree);
  StoredExpressionTree result;
  if (in.place == StoredPlace::FunctionBody) {
    std::shared_ptr<ParsedExpression> body{std::move(tree)};
    creation.BindBody(body, result);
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
  const auto bound = InBody(function, [&] {
    return BindIfTyped(*own, function, std::move(body));
  });
  if (bound) {
    CheckResult(binder.context, definition, bound->types, gives);
  }
}

void BindAgain(ClientContext& context, const Object& object) {
  const auto binder = Binder::CreateBinder(context);
  binder->Scope().unchecked = true;
  if (object.header.kind == Kind::View) {
    BaseTableRef view{QualifiedName{object.header.name}};
    view.reference.oid = object.header.oid;
    view.seen.name = object.header.name;
    TableRef& relation = view;
    binder->Bind(relation);
    return;
  }
  if (const auto* trigger = object.If<sdb::catalog::TriggerDefinition>()) {
    const auto body = trigger->body->Copy();
    binder->BindTrigger(object, *body, trigger->seen, 0);
    return;
  }
  const auto& function = object.As<FunctionDefinition>();
  if (std::holds_alternative<std::string>(function.body) ||
      HasOpenTypes(function)) {
    return;
  }
  binder->Enter(binder->ScopeOf(object));
  auto body = PlainBody(function, function.body);
  const auto gives = WhatGives(function, body);
  const auto bound = InBody(
    object, [&] { return binder->BindBody(object, std::move(body)); });
  CheckResult(context, function, bound.types, gives);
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
