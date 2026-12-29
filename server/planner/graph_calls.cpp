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

#include "server/planner/graph_calls.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iterator>
#include <span>
#include <string>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/routine.hpp"

namespace duckdb {
namespace {

using sdb::catalog::Builtins;
using sdb::catalog::GraphElement;
using sdb::catalog::GraphElementLabel;
using sdb::catalog::GraphLabel;
using sdb::catalog::GraphLabelProperty;
using sdb::catalog::GraphProperty;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::PropertyGraphDefinition;

constexpr std::string_view kList = "list_value";

bool IsNull(const ParsedExpression& expression) {
  return expression.GetExpressionClass() == ExpressionClass::CONSTANT &&
         downCast<ConstantExpression>(expression).GetLiteral().IsNull();
}

std::vector<const ColumnRefExpression*> NamesIn(
  Binder& binder, const ParsedExpression& argument,
  std::string_view parameter) {
  std::vector<const ColumnRefExpression*> names;
  const auto add = [&](const ParsedExpression& name) {
    if (name.GetExpressionClass() != ExpressionClass::COLUMN_REF ||
        downCast<ColumnRefExpression>(name).IsQualified()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(parameter, " must be a name or a list of names"),
                      ERR_HINT("Names are written without quotes: ", parameter,
                               " := a or ", parameter, " := [a, b]."),
                      CURSOR_POS(name.GetQueryLocation().CursorPosition()));
    }
    names.push_back(&downCast<ColumnRefExpression>(name));
  };
  if (argument.GetExpressionClass() != ExpressionClass::FUNCTION ||
      downCast<FunctionExpression>(argument).FunctionName() != kList) {
    add(argument);
    return names;
  }
  const auto& list = downCast<FunctionExpression>(argument);
  for (const auto& each : list.GetArguments()) {
    add(each.GetExpression());
  }
  if (auto recorder = binder.GetRecorder()) {
    recorder->Found(list.node,
                    *Builtins::Get().Find(Kind::ScalarFunction, kList));
  }
  return names;
}

bool HasLabel(const GraphElement& element, Oid label) {
  return absl::c_any_of(element.labels, [&](const GraphElementLabel& each) {
    return each.label == label;
  });
}

bool HasProperty(const GraphElementLabel& label, Oid property) {
  return absl::c_any_of(label.properties, [&](const GraphLabelProperty& each) {
    return each.property == property;
  });
}

std::string_view ElementName(bool edge) { return edge ? "edge" : "vertex"; }

void RefuseNull(std::unique_ptr<ParsedExpression>& argument,
                std::string_view parameter, std::string_view function) {
  const auto* value = argument.get();
  while (value->GetExpressionClass() == ExpressionClass::CAST) {
    value = &downCast<CastExpression>(*value).Child();
  }
  const auto message =
    absl::StrCat("argument ", parameter, " of ", function, " cannot be NULL");
  if (value->GetExpressionClass() != ExpressionClass::CONSTANT) {
    auto error = FunctionExpression::Builtin(Identifier{"error"}, [&] {
      std::vector<std::unique_ptr<ParsedExpression>> text;
      text.push_back(ConstantExpression::String(message));
      return text;
    }());
    argument = std::make_unique<OperatorExpression>(
      ExpressionType::OPERATOR_COALESCE, std::move(argument), std::move(error));
  } else if (IsNull(*value)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG(message));
  }
}

std::unique_ptr<ParsedExpression> When(
  std::unique_ptr<ParsedExpression> condition,
  std::unique_ptr<ParsedExpression> value,
  std::unique_ptr<ParsedExpression> otherwise) {
  auto choice = std::make_unique<CaseExpression>();
  auto& check = choice->CaseChecksMutable().emplace_back();
  check.when_expr = std::move(condition);
  check.then_expr = std::move(value);
  choice->ElseMutable() = std::move(otherwise);
  return choice;
}

}  // namespace

void CheckPlainExpression(Binder& binder, const ParsedExpression& expression,
                          std::string_view place) {
  ExpressionBinder probe{binder, binder.context};
  if (probe.HasAggregate(expression)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_GROUPING_ERROR),
                    ERR_MSG("aggregate functions are not allowed in ", place));
  }
  if (probe.HasWindowFunction(expression)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR),
                    ERR_MSG("window functions are not allowed in ", place));
  }
  if (probe.HasSetReturningFunction(expression)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("set-returning functions are not allowed in ", place));
  }
}

std::string HintToCall(const GraphFunction& function) {
  return function.GivesProperties()
           ? absl::StrCat(
               "Read the properties that it gives with a pattern: "
               "GRAPH_TABLE (",
               function.name, "(...) MATCH ... COLUMNS (...)).")
           : absl::StrCat("Call it in FROM: SELECT * FROM ", function.name,
                          "(...).");
}

class GraphCalls::Resolver {
 public:
  Resolver(GraphCalls& calls, const GraphCall& call, bool edge,
           std::string_view parameter)
    : _calls{calls},
      _call{call},
      _graph{*call.graph},
      _edge{edge},
      _parameter{parameter} {}

  void Resolve(std::unique_ptr<ParsedExpression>& expression) {
    switch (expression->GetExpressionClass()) {
      case ExpressionClass::SUBQUERY:
        ThrowNotSupported(*expression, "a subquery");
      case ExpressionClass::STAR:
        ThrowNotSupported(*expression, "\"*\"");
      case ExpressionClass::POSITIONAL_REFERENCE:
        ThrowNotSupported(*expression, "a positional reference");
      case ExpressionClass::COLUMN_REF:
        ResolveName(expression);
        return;
      case ExpressionClass::LAMBDA: {
        auto& lambda = downCast<LambdaExpression>(*expression);
        _lambda_parameters.push_back(lambda.ParameterNames());
        Resolve(lambda.RightMutable());
        _lambda_parameters.pop_back();
        return;
      }
      default:
        break;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression,
      [&](std::unique_ptr<ParsedExpression>& child) { Resolve(child); });
  }

  const GraphProperty* PropertyNamed(std::string_view name) const {
    const auto match =
      FindListed(_graph.properties, name, &GraphProperty::name);
    const auto* property = match ? &_graph.properties[match.position] : nullptr;
    return property && IsRead(nullptr, property->oid) ? property : nullptr;
  }

  std::unique_ptr<ParsedExpression> ValueOf(
    const GraphProperty& property) const {
    if (!_calls.FindResult(property.oid)) {
      _calls._parts.push_back(property.oid);
    }
    return ColumnRefExpression::Resolved(Identifier{property.name}, Variable());
  }

 private:
  Identifier Variable() const { return GraphColumn(_edge ? "e" : "v"); }

  [[noreturn]] void ThrowNotSupported(const ParsedExpression& expression,
                                      std::string_view what) const {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("the argument ", _parameter, " of ",
                            _call.Function().name, " cannot contain ", what),
                    CURSOR_POS(expression.GetQueryLocation().CursorPosition()));
  }

  bool IsRead(const GraphLabel* label, Oid property) const {
    for (size_t i = 0; i != _graph.elements.size(); ++i) {
      const auto& element = _graph.elements[i];
      if (_call.takes_part[i] && element.edge == _edge &&
          absl::c_any_of(element.labels, [&](const GraphElementLabel& each) {
            return (!label || each.label == label->oid) &&
                   HasProperty(each, property);
          })) {
        return true;
      }
    }
    return false;
  }

  bool IsOther(const ColumnRefExpression& column,
               const NameMatch& match) const {
    const auto& written = column.ColumnNames().front();
    const auto* parameter =
      LambdaExpression::FindParameter(_lambda_parameters, written);
    return match.name == written
             ? parameter && *parameter == written
             : parameter || _calls._binder.KnowsFurtherOut(column);
  }

  const GraphProperty* StoredProperty(const ColumnRefExpression& column) const {
    const auto& written = column.ColumnNames().front();
    const auto* parameter =
      LambdaExpression::FindParameter(_lambda_parameters, written);
    if (parameter && *parameter == written) {
      return nullptr;
    }
    const auto found =
      absl::c_find_if(_graph.properties, [&](const GraphProperty& property) {
        return column.column != 0 ? property.oid == column.column
                                  : _calls.FindResult(property.oid) &&
                                      property.name == column.GetColumnName();
      });
    return found == _graph.properties.end() ? nullptr : &*found;
  }

  void ResolveName(std::unique_ptr<ParsedExpression>& expression) {
    const auto& column = downCast<ColumnRefExpression>(*expression);
    const auto& names = column.ColumnNames();
    const auto* stored = _calls._is_stored ? StoredProperty(column) : nullptr;
    if (names.size() > 2 || (_calls._is_stored && !stored)) {
      return;
    }
    const GraphLabel* label = nullptr;
    if (names.size() == 2) {
      const auto match =
        FindName(_graph.labels, names.front(), &GraphLabel::name);
      if (IsOther(column, match)) {
        return;
      }
      CheckAmbiguous(column, match);
      if (!match) {
        return;
      }
      label = &_graph.labels[match.position];
    }
    const auto* property = stored ? stored : FindProperty(column, label);
    if (!property) {
      return;
    }
    if (auto recorder = _calls._binder.GetRecorder()) {
      if (!_calls.FindResult(property->oid)) {
        recorder->Column(column.node, property->oid, 0);
      }
      recorder->Name(column.node, 0, Identifier{property->name});
      if (label) {
        recorder->Name(column.node, 1, Identifier{label->name});
      }
    }
    auto value = ValueOf(*property);
    if (label) {
      _calls._parts.push_back(label->oid);
      value = When(ColumnRefExpression::Resolved(
                     GraphColumn("labeled", label->oid), Variable()),
                   std::move(value), ConstantExpression::Null());
    }
    value->SetQueryLocation(column.GetQueryLocation());
    expression = std::move(value);
  }

  static void CheckAmbiguous(const ColumnRefExpression& column,
                             const NameMatch& match) {
    if (match.is_ambiguous) {
      ThrowAmbiguousName(column.ColumnNames().front(),
                         column.GetQueryLocation());
    }
  }

  const GraphProperty* FindProperty(const ColumnRefExpression& column,
                                    const GraphLabel* label) const {
    const auto& written = column.GetColumnName();
    const auto match =
      FindName(_graph.properties, written, &GraphProperty::name);
    if (!label && IsOther(column, match)) {
      return nullptr;
    }
    CheckAmbiguous(column, match);
    const auto* property = match ? &_graph.properties[match.position] : nullptr;
    if (property && IsRead(label, property->oid)) {
      return property;
    }
    if (_calls._binder.KnowsFurtherOut(column)) {
      return nullptr;
    }
    const auto position = column.GetQueryLocation().CursorPosition();
    if (!property) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("property \"", written, "\" does not exist"),
                      CURSOR_POS(position));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("no ", ElementName(_edge), " that ", _call.Function().name,
              " reads has ", label ? "label \"" : "", label ? label->name : "",
              label ? "\" with " : "", "property \"", property->name, "\""),
      CURSOR_POS(position));
  }

  GraphCalls& _calls;
  const GraphCall& _call;
  const PropertyGraphDefinition& _graph;
  bool _edge;
  std::string_view _parameter;
  std::vector<identifier_set_t> _lambda_parameters;
};

GraphCalls::GraphCalls(Binder& binder, std::string_view graph_name,
                       const PropertyGraphDefinition& graph,
                       const GraphTableRef& ref, bool only_names)
  : _binder{binder},
    _graph_name{graph_name},
    _is_stored{static_cast<bool>(ref.reference)},
    _graph{&graph} {
  _calls.reserve(ref.functions.size());
  for (const auto& function : ref.functions) {
    Add(downCast<FunctionExpression>(*function),
        ref.IsCall() && &function == &ref.functions.back(), only_names);
  }
}

void GraphCalls::Add(const FunctionExpression& written, bool returns_rows,
                     bool only_names) {
  const auto location = written.GetQueryLocation();
  const auto& object =
    _binder.GetObject(NameSet::GraphFunctions, written.GetQualifiedName(),
                      written.reference, location);
  auto& call = _calls.emplace_back();
  call.definition = &object.As<sdb::catalog::GraphFunctionDefinition>();
  call.graph = _graph;
  const auto& function = call.Function();
  if (returns_rows && function.GivesProperties()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG(function.name, " gives properties to the ",
              function.kind == GraphFunctionKind::EDGE ? "edges" : "vertices",
              " of a graph and returns no rows"),
      ERR_HINT(HintToCall(function)), CURSOR_POS(location.CursorPosition()));
  }
  if (!returns_rows && !function.GivesProperties()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(function.name,
                            " returns rows and gives no properties to a graph"),
                    ERR_HINT(HintToCall(function)),
                    CURSOR_POS(location.CursorPosition()));
  }
  if (auto recorder = _binder.GetRecorder()) {
    recorder->Found(written.node, object);
  }

  const auto copy = written.Copy();
  auto& match = downCast<FunctionExpression>(*copy);
  auto& arguments = match.GetArgumentsMutable();
  arguments.insert(arguments.begin(),
                   FunctionArgument{ConstantExpression::Null()});
  const Object* signature = call.definition->signature.get();
  const auto& parameters =
    signature->As<sdb::catalog::FunctionDefinition>().parameters;
  const auto first_scalar = 1 + function.inputs.size();
  auto next = first_scalar + function.parameters.size();
  std::vector<std::unique_ptr<ParsedExpression>> taken(parameters.size());
  if (const auto places = sdb::catalog::PlacesOf(
        signature->As<sdb::catalog::FunctionDefinition>(),
        WrittenArguments{arguments})) {
    for (size_t i = 1; i != parameters.size(); ++i) {
      const auto place = (*places)[i];
      const bool is_scalar = i >= first_scalar && i < next;
      if (!is_scalar && place != sdb::catalog::kOmittedArgument) {
        taken[i] = std::exchange(arguments[place].GetExpressionMutable(),
                                 ConstantExpression::Null());
      }
    }
  }
  if (!only_names) {
    auto chosen = ChooseRoutine(_binder, {&signature, 1}, match, 0);
    for (size_t i = first_scalar; i != next; ++i) {
      auto& argument =
        call.arguments.emplace_back(std::move(chosen.arguments[i]));
      const auto& usual = parameters[i].default_value;
      if (!usual || !IsNull(*usual)) {
        RefuseNull(argument, parameters[i].name, function.name);
      }
    }
  }
  const auto take = [&] {
    auto argument = std::move(taken[next++]);
    return argument && !IsNull(*argument) ? std::move(argument) : nullptr;
  };
  const auto vertex_labels = take();
  const auto edge_labels = take();
  ChooseElements(call, vertex_labels.get(), edge_labels.get());
  if (auto weight = function.weighted ? take() : nullptr) {
    Resolver{*this, call, true, kWeightArgument}.Resolve(weight);
    CheckPlainExpression(_binder, *weight, kWeightArgument);
    call.weight =
      std::make_unique<CastExpression>(LogicalType::DOUBLE, std::move(weight));
  }
  if (function.asks_if_weighted) {
    call.arguments.push_back(
      ConstantExpression::Boolean(static_cast<bool>(call.weight)));
  }
  for (idx_t i = 0; i != function.inputs.size(); ++i) {
    call.inputs.push_back(TakeInput(call, i, std::move(taken[1 + i])));
  }
  if (function.GivesProperties()) {
    const auto names = take();
    AddResults(call, names.get(), location.CursorPosition());
  }
}

std::vector<Oid> GraphCalls::LabelsIn(const ParsedExpression& argument,
                                      std::string_view parameter, bool edge) {
  std::vector<Oid> labels;
  for (const auto* name : NamesIn(_binder, argument, parameter)) {
    const auto& written = name->GetColumnName();
    const auto match = FindName(_graph->labels, written, &GraphLabel::name);
    if (match.is_ambiguous) {
      ThrowAmbiguousName(written, name->GetQueryLocation());
    }
    const auto* label = match ? &_graph->labels[match.position] : nullptr;
    if (!label ||
        absl::c_none_of(_graph->elements, [&](const GraphElement& element) {
          return element.edge == edge && HasLabel(element, label->oid);
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("no ", ElementName(edge), " of property graph \"",
                              _graph_name, "\" has label \"", written, "\""),
                      CURSOR_POS(name->GetQueryLocation().CursorPosition()));
    }
    if (auto recorder = _binder.GetRecorder()) {
      recorder->Name(name->node, 0, Identifier{label->name});
    }
    _parts.push_back(label->oid);
    labels.push_back(label->oid);
  }
  return labels;
}

void GraphCalls::ChooseElements(GraphCall& call,
                                const ParsedExpression* vertex_labels,
                                const ParsedExpression* edge_labels) {
  const auto labels_in = [&](const ParsedExpression* argument,
                             std::string_view parameter, bool edge) {
    return argument ? LabelsIn(*argument, parameter, edge) : std::vector<Oid>{};
  };
  const auto vertices =
    labels_in(vertex_labels, kVertexLabelsArgument, /*edge=*/false);
  const auto edges = labels_in(edge_labels, kEdgeLabelsArgument, /*edge=*/true);
  const auto& elements = _graph->elements;
  auto& takes_part = call.takes_part;
  takes_part.reserve(elements.size());
  for (const auto& element : elements) {
    const auto& chosen = element.edge ? edges : vertices;
    const bool by_label = element.edge ? edge_labels : vertex_labels;
    takes_part.push_back(
      by_label ? absl::c_any_of(
                   chosen, [&](Oid label) { return HasLabel(element, label); })
               : element.edge || !edge_labels);
  }
  const auto end = [&](Oid oid) {
    return absl::c_find_if(
             elements,
             [&](const GraphElement& element) { return element.oid == oid; }) -
           elements.begin();
  };
  for (size_t i = 0; i != elements.size(); ++i) {
    if (!elements[i].edge || !takes_part[i]) {
      continue;
    }
    const auto source = end(elements[i].source.element);
    const auto destination = end(elements[i].destination.element);
    if (edge_labels && !vertex_labels) {
      takes_part[source] = true;
      takes_part[destination] = true;
    }
    takes_part[i] = takes_part[source] && takes_part[destination];
  }
}

std::unique_ptr<ParsedExpression> GraphCalls::TakeInput(
  const GraphCall& call, idx_t number,
  std::unique_ptr<ParsedExpression> argument) {
  const auto& input = call.Function().inputs.begin()[number];
  const bool is_property = input.kind == GraphInputKind::PROPERTY;
  Resolver resolver{*this, call, false, input.name};
  if (argument && (!IsNull(*argument) ||
                   input.kind == GraphInputKind::REQUIRED_CONDITION)) {
    resolver.Resolve(argument);
    CheckPlainExpression(_binder, *argument, input.name);
  } else if (is_property) {
    const auto* property = resolver.PropertyNamed(input.name);
    if (!property) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(call.Function().name, " needs the ", input.name,
                " of the vertices"),
        ERR_DETAIL("No vertex that it reads has a property \"", input.name,
                   "\"."),
        ERR_HINT("Say what it is with the argument ", input.name, "."));
    }
    argument = resolver.ValueOf(*property);
  } else {
    return nullptr;
  }
  if (!is_property) {
    return argument;
  }
  const auto& type =
    call.definition->signature->As<sdb::catalog::FunctionDefinition>()
      .parameters[1 + number]
      .type;
  return type ? std::make_unique<CastExpression>(*type, std::move(argument))
              : std::move(argument);
}

void GraphCalls::AddResults(const GraphCall& call,
                            const ParsedExpression* names, int position) {
  const auto& function = call.Function();
  const auto& results =
    call.definition->signature->As<sdb::catalog::FunctionDefinition>().result;
  const auto written = names ? NamesIn(_binder, *names, kResultArgument)
                             : std::vector<const ColumnRefExpression*>{};
  if (names && written.size() != results.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("result needs ", results.size(),
              results.size() == 1 ? " name" : " names", ", but has ",
              written.size()),
      ERR_DETAIL(function.name, " gives the ",
                 results.size() == 1 ? "property " : "properties ",
                 absl::StrJoin(results, ", ",
                               [](std::string* out, const auto& result) {
                                 absl::StrAppend(out, result.name);
                               }),
                 "."),
      CURSOR_POS(names->GetQueryLocation().CursorPosition()));
  }
  auto& graph = _graphs.emplace_back(*_graph);
  _graph = &graph;
  const auto has = [&](std::string_view name) {
    return absl::c_any_of(graph.properties, [&](const GraphProperty& property) {
      return property.name == name;
    });
  };
  const auto other_names = [&] {
    const auto list =
      absl::StrJoin(results, ", ", [&](std::string* out, const auto& result) {
        absl::StrAppend(out, has(result.name) ? function.name : "",
                        has(result.name) ? "_" : "", result.name);
      });
    return absl::StrCat(
      "Give the result", results.size() == 1 ? "" : "s", " of ", function.name,
      " other names: ", kResultArgument,
      " := ", results.size() == 1 ? list : absl::StrCat("[", list, "]"), ".");
  };
  const auto number = static_cast<idx_t>(&call - _calls.data());
  for (size_t i = 0; i != results.size(); ++i) {
    std::string name{names ? written[i]->GetColumnName().GetIdentifierName()
                           : results[i].name};
    if (has(name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG("property graph \"", _graph_name,
                "\" already has a property \"", name, "\""),
        ERR_HINT(names ? std::string{} : other_names()),
        CURSOR_POS(names ? written[i]->GetQueryLocation().CursorPosition()
                         : position));
    }
    const auto oid = kLastResult - static_cast<Oid>(_results.size());
    _results.push_back({.call = number, .column = i});
    graph.properties.push_back(
      {.oid = oid, .name = std::move(name), .type = results[i].type});
    for (size_t e = 0; e != graph.elements.size(); ++e) {
      auto& element = graph.elements[e];
      if (!call.takes_part[e] || !call.GivesTo(element.edge)) {
        continue;
      }
      for (auto& label : element.labels) {
        label.properties.push_back({.property = oid});
      }
    }
  }
}

}  // namespace duckdb
