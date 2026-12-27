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

#include "server/parser/tableref/graph_table_ref.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/copy_of.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/marked_name.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/graph_table_resolution.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {
namespace {

using sdb::catalog::GraphElement;
using sdb::catalog::GraphElementLabel;
using sdb::catalog::GraphEndpoint;
using sdb::catalog::GraphLabelProperty;
using sdb::catalog::GraphProperty;
using sdb::catalog::Oid;
using sdb::catalog::PropertyGraphDefinition;

constexpr idx_t kEnumerateInterruptInterval = 1024;

class GraphTablePlanner {
 public:
  GraphTablePlanner(Binder& binder, Binder& tables, std::string_view graph_name,
                    const PropertyGraphDefinition& graph, GraphTableRef& ref)
    : _binder{binder},
      _tables{tables},
      _context{binder.context},
      _graph_name{graph_name},
      _graph{graph},
      _elements{graph.elements},
      _ref{ref} {
    _property_names.Reserve(graph.properties.size());
    for (size_t i = 0; i != graph.properties.size(); ++i) {
      _property_names.Add(Identifier{graph.properties[i].name}, i);
    }
  }

  std::unique_ptr<QueryNode> Plan() {
    Prepare();
    CheckColumnFunctions();
    std::vector<std::unique_ptr<QueryNode>> paths;
    Walk([&](const std::vector<idx_t>& path) {
      paths.push_back(PathQuery(path));
    });
    if (paths.empty()) {
      return EmptyQuery();
    }
    if (paths.size() == 1) {
      return std::move(paths.front());
    }
    return std::make_unique<SetOperationNode>(SetOperationType::UNION,
                                              std::move(paths), true);
  }

  void Resolve() {
    Prepare();
    Walk([&](const std::vector<idx_t>& path) { OutputsOf(path); });
  }

  std::vector<Oid> TakeParts() {
    irs::containers::SortUnique(_parts);
    return std::move(_parts);
  }

 private:
  struct PathFactor {
    GraphElementPatternKind kind = GraphElementPatternKind::VERTEX;
    Identifier variable;
    Identifier alias;
    Identifier table;
    bool has_labels = false;
    std::vector<Identifier> written_labels;
    std::vector<Oid> labels;
    std::vector<const ParsedExpression*> where_clauses;
    optional_idx source;
    optional_idx destination;
    std::vector<idx_t> candidates;
  };

  struct ElementOutput {
    Oid read = 0;
    Identifier name;
    std::unique_ptr<ParsedExpression> expression;
  };

  using Outputs = std::vector<std::vector<ElementOutput>>;

  struct KeySource {
    idx_t edge = 0;
    const GraphEndpoint* endpoint = nullptr;
  };

  struct Orientation {
    bool forward;
    bool reverse;
  };

  static const GraphElementLabel* LabelIn(const GraphElement& element,
                                          Oid label) {
    const auto found =
      absl::c_find_if(element.labels, [&](const GraphElementLabel& candidate) {
        return candidate.label == label;
      });
    return found == element.labels.end() ? nullptr : &*found;
  }

  static const GraphLabelProperty* PropertyIn(const GraphElementLabel& label,
                                              Oid property) {
    const auto found = absl::c_find_if(
      label.properties, [&](const GraphLabelProperty& candidate) {
        return candidate.property == property;
      });
    return found == label.properties.end() ? nullptr : &*found;
  }

  static const GraphLabelProperty* ElementProperty(const GraphElement& element,
                                                   Oid property) {
    for (const auto& label : element.labels) {
      if (const auto* found = PropertyIn(label, property)) {
        return found;
      }
    }
    return nullptr;
  }

  Oid LabelNamed(const Identifier& name) const {
    const auto found = absl::c_find_if(
      _graph.labels, [&](const auto& label) { return name == label.name; });
    return found == _graph.labels.end() ? Oid{0} : found->oid;
  }

  const GraphProperty* PropertyNamed(const Identifier& name) const {
    const auto found = _property_names.FindExactly(name);
    return found ? &_graph.properties[found.position] : nullptr;
  }

  std::vector<Oid> GraphLabels() const {
    std::vector<const sdb::catalog::GraphLabel*> labels;
    labels.reserve(_graph.labels.size());
    for (const auto& label : _graph.labels) {
      labels.push_back(&label);
    }
    absl::c_sort(
      labels, [](const auto* a, const auto* b) { return a->name < b->name; });
    std::vector<Oid> oids;
    oids.reserve(labels.size());
    for (const auto* label : labels) {
      oids.push_back(label->oid);
    }
    return oids;
  }

  const Identifier* PropertyVariable(const ParsedExpression& expression) const {
    if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
      return nullptr;
    }
    const auto& reference = downCast<ColumnRefExpression>(expression);
    const auto* property = PropertyNamed(reference.GetColumnName());
    return property && property->oid == reference.column
             ? &reference.ColumnNames().front()
             : nullptr;
  }

  static const Identifier& PropertyName(const ParsedExpression& expression) {
    return downCast<ColumnRefExpression>(expression).GetColumnName();
  }

  const Identifier* VariableOf(const ColumnRefExpression& reference) const {
    const auto& written = reference.ColumnNames().front();
    const auto variable = FindName(_variables, written);
    const auto* parameter =
      LambdaExpression::FindParameter(_lambda_parameters, written);
    if (parameter && (*parameter == written || variable.name != written)) {
      return nullptr;
    }
    if (variable.name != written &&
        (_ref.reference || _binder.KnowsFurtherOut(reference))) {
      return nullptr;
    }
    if (variable.is_ambiguous) {
      ThrowAmbiguousName(written, reference.GetQueryLocation());
    }
    return variable ? &_variables[variable.position] : nullptr;
  }

  void ResolveProperty(ColumnRefExpression& reference,
                       const GraphElementPattern* local) {
    auto& names = reference.ColumnNamesMutable();
    const auto* variable = names.size() == 2 ? VariableOf(reference) : nullptr;
    if (!variable) {
      return;
    }
    if (local && local->variable != *variable) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("non-local element variable reference is not supported"));
    }
    const auto found = _property_names.Find(names[1]);
    if (found.is_ambiguous) {
      ThrowAmbiguousName(names[1], reference.GetQueryLocation());
    }
    if (!found) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("property \"", names[1], "\" does not exist"));
    }
    const auto& property = _graph.properties[found.position];
    names = {*variable, Identifier{property.name}};
    reference.column = property.oid;
    _parts.push_back(property.oid);
    if (auto recorder = _binder.GetRecorder()) {
      recorder->Name(reference.node, 1, names[0]);
      recorder->Name(reference.node, 0, names[1]);
    }
  }

  void CheckReferences(ParsedExpression& expression,
                       const GraphElementPattern* local, bool select_target) {
    switch (expression.GetExpressionClass()) {
      case ExpressionClass::SUBQUERY:
        _has_subquery = true;
        return;
      case ExpressionClass::POSITIONAL_REFERENCE:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("positional references within GRAPH_TABLE "
                                "reference are not supported"));
      case ExpressionClass::COLUMN_REF:
        ResolveProperty(downCast<ColumnRefExpression>(expression), local);
        return;
      case ExpressionClass::LAMBDA: {
        auto& lambda = downCast<LambdaExpression>(expression);
        _lambda_parameters.push_back(lambda.ParameterNames());
        CheckReferences(*lambda.RightMutable(), local, select_target);
        _lambda_parameters.pop_back();
        return;
      }
      case ExpressionClass::STAR:
        if (select_target) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("\"*\" is not supported here"));
        }
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("\"*\" not allowed here"));
      default:
        break;
    }
    ParsedExpressionIterator::EnumerateChildren(
      expression, [&](ParsedExpression& child) {
        CheckReferences(child, local, select_target);
      });
  }

  void CheckPattern() {
    if (_ref.path_patterns.size() != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("multiple path patterns in one GRAPH_TABLE "
                              "clause not supported"));
    }
    auto& path = _ref.path_patterns.front().elements;
    for (const auto& element : path) {
      if (!element.variable.empty() &&
          !absl::c_linear_search(_variables, element.variable)) {
        _variables.push_back(element.variable);
      }
    }
    const GraphElementPattern* previous = nullptr;
    for (auto& element : path) {
      if (element.kind == GraphElementPatternKind::NESTED_PATH) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("unsupported element pattern kind: \"nested path pattern\""));
      }
      if (element.IsEdge()) {
        if (!previous) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("path pattern cannot start with an edge pattern"));
        }
        if (previous->IsEdge()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("edge pattern must be preceded by a vertex pattern"));
        }
      } else if (previous && !previous->IsEdge()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("adjacent vertex patterns are not supported"));
      }
      if (element.max_count.IsValid()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("element pattern quantifier is not supported"));
      }
      for (auto& label : element.labels) {
        const auto found =
          FindName(_graph.labels, label, &sdb::catalog::GraphLabel::name);
        if (!found) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
            ERR_MSG("label \"", label, "\" does not exist in property graph \"",
                    _graph_name, "\""));
        }
        Identifier name{found.name};
        if (auto recorder = _binder.GetRecorder()) {
          recorder->NameInList(_ref.node, QualifiedColumnName{label},
                               QualifiedColumnName{name});
        }
        label = std::move(name);
        _parts.push_back(_graph.labels[found.position].oid);
      }
      if (element.where_clause) {
        CheckReferences(*element.where_clause, &element, false);
      }
      previous = &element;
    }
    if (path.back().IsEdge()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("path pattern cannot end with an edge pattern"));
    }
    if (_ref.where_clause) {
      CheckReferences(*_ref.where_clause, nullptr, false);
    }
  }

  void NameColumns() {
    for (const auto& column : _ref.columns) {
      CheckReferences(*column, nullptr, true);
      if (!column->GetAlias().empty()) {
        _names.push_back(column->GetAlias());
        continue;
      }
      if (!PropertyVariable(*column)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("complex graph table column must specify an "
                                "explicit column name"));
      }
      _names.push_back(PropertyName(*column));
    }
  }

  void CheckColumnFunctions() {
    ExpressionBinder probe{_binder, _context};
    bool aggregate = false;
    bool window = false;
    bool set_returning = false;
    for (const auto& column : _ref.columns) {
      aggregate |= probe.HasAggregate(*column);
      window |= probe.HasWindowFunction(*column);
      set_returning |= probe.HasSetReturningFunction(*column);
    }
    if (aggregate) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("aggregate functions in GRAPH_TABLE COLUMNS are "
                              "not supported"));
    }
    if (window) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("window functions in GRAPH_TABLE COLUMNS are not supported"));
    }
    if (set_returning) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("set-returning functions in GRAPH_TABLE COLUMNS "
                              "are not supported"));
    }
  }

  static void Link(optional_idx& end, idx_t vertex) {
    if (end.IsValid() && end.GetIndex() != vertex) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG("an edge cannot connect more than two vertices "
                              "even in a cyclic pattern"));
    }
    end = vertex;
  }

  void BuildFactors() {
    optional_idx previous;
    for (const auto& element : _ref.path_patterns.front().elements) {
      const auto position =
        element.variable.empty() ? _factors.size() : FactorOf(element.variable);
      if (position != _factors.size()) {
        auto& factor = _factors[position];
        if (factor.kind != element.kind) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                          ERR_MSG("element patterns with same variable name \"",
                                  element.variable,
                                  "\" but different element pattern types"));
        }
        if (!factor.has_labels) {
          factor.has_labels = !element.labels.empty();
          factor.written_labels = element.labels;
        } else if (!element.labels.empty() &&
                   element.labels != factor.written_labels) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("element patterns with same variable name \"",
                                  element.variable,
                                  "\" but different label expressions are not "
                                  "supported"));
        }
      } else {
        auto& factor = _factors.emplace_back();
        factor.kind = element.kind;
        factor.variable = element.variable;
        factor.has_labels = !element.labels.empty();
        factor.written_labels = element.labels;
      }
      auto& factor = _factors[position];
      if (element.where_clause) {
        factor.where_clauses.push_back(element.where_clause.get());
      }
      if (previous.IsValid()) {
        auto& before = _factors[previous.GetIndex()];
        if (before.kind == GraphElementPatternKind::EDGE_RIGHT ||
            before.kind == GraphElementPatternKind::EDGE_ANY) {
          Link(before.destination, position);
        } else if (before.kind == GraphElementPatternKind::EDGE_LEFT) {
          Link(before.source, position);
        }
        if (factor.kind == GraphElementPatternKind::EDGE_RIGHT ||
            factor.kind == GraphElementPatternKind::EDGE_ANY) {
          Link(factor.source, previous.GetIndex());
        } else if (factor.kind == GraphElementPatternKind::EDGE_LEFT) {
          Link(factor.destination, previous.GetIndex());
        }
      }
      previous = position;
    }
    for (auto& factor : _factors) {
      factor.alias = Fresh();
      factor.table = Fresh();
    }
  }

  Identifier Fresh() {
    return Identifier{absl::StrCat(kHiddenColumn, "graph", ++_generated)};
  }

  Identifier Output(std::vector<ElementOutput>& list, Oid read,
                    const ParsedExpression& expression) {
    const auto found = absl::c_find_if(
      list,
      [&](const ElementOutput& existing) { return existing.read == read; });
    if (found != list.end()) {
      return found->name;
    }
    auto name = Fresh();
    list.push_back({read, name, expression.Copy()});
    return name;
  }

  void ResolveCandidates() {
    for (auto& factor : _factors) {
      std::vector<Oid> labels;
      if (factor.has_labels) {
        labels.reserve(factor.written_labels.size());
        for (const auto& label : factor.written_labels) {
          labels.push_back(LabelNamed(label));
        }
      } else {
        labels = GraphLabels();
      }
      std::vector<idx_t> seen;
      for (size_t at = 0; at != labels.size(); ++at) {
        const auto label = labels[at];
        bool found = false;
        for (idx_t i = 0; i < _elements.size(); ++i) {
          if (!LabelIn(_elements[i], label)) {
            continue;
          }
          if (!absl::c_linear_search(seen, i)) {
            seen.push_back(i);
            if (_elements[i].edge == IsEdge(factor.kind)) {
              factor.candidates.push_back(i);
              found = true;
            }
          } else if (absl::c_linear_search(factor.candidates, i)) {
            found = true;
          }
        }
        if (found) {
          factor.labels.push_back(label);
        } else if (factor.has_labels) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                          ERR_MSG("no property graph element of type \"",
                                  IsEdge(factor.kind) ? "edge" : "vertex",
                                  "\" has label \"", factor.written_labels[at],
                                  "\" associated with it in property graph \"",
                                  _graph_name, "\""));
        }
      }
    }
  }

  idx_t FactorOf(const Identifier& variable) const {
    const auto found = absl::c_find_if(_factors, [&](const PathFactor& factor) {
      return factor.variable == variable;
    });
    return static_cast<idx_t>(found - _factors.begin());
  }

  bool LabelHasProperty(Oid label, Oid property) const {
    return absl::c_any_of(_elements, [&](const GraphElement& element) {
      const auto* element_label = LabelIn(element, label);
      return element_label && PropertyIn(*element_label, property);
    });
  }

  static std::unique_ptr<ParsedExpression> NullOf(
    const GraphProperty& property) {
    return std::make_unique<CastExpression>(property.type,
                                            ConstantExpression::Null());
  }

  Identifier ColumnName(const GraphElement& element, Oid column) const {
    return Identifier{
      sdb::catalog::NameOfColumn(_tables.View().Get(element.table), column)};
  }

  LogicalType ColumnType(const GraphElement& element, Oid column) const {
    LogicalType type;
    sdb::catalog::ForEachColumn(_tables.View().Get(element.table),
                                [&](const auto& each) {
                                  if (each.oid == column) {
                                    type = each.type;
                                  }
                                });
    return type;
  }

  std::unique_ptr<ParsedExpression> PropertyReference(
    idx_t position, const std::vector<idx_t>& path, Outputs& outputs,
    const Identifier& variable, const Identifier& name) {
    const auto& factor = _factors[position];
    const auto& element = _elements[path[position]];
    const auto& graph_property = *PropertyNamed(name);
    const GraphLabelProperty* property = nullptr;
    bool associated = false;
    for (const auto label : factor.labels) {
      if (const auto* element_label = LabelIn(element, label)) {
        if (const auto* found =
              PropertyIn(*element_label, graph_property.oid)) {
          property = found;
        }
      } else if (LabelHasProperty(label, graph_property.oid)) {
        associated = true;
      }
    }
    if (!property && associated) {
      property = ElementProperty(element, graph_property.oid);
      if (!property) {
        return NullOf(graph_property);
      }
    }
    if (!property) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                      ERR_MSG("property \"", name, "\" for element variable \"",
                              variable, "\" not found"));
    }
    if (property->expression->GetExpressionClass() ==
        ExpressionClass::COLUMN_REF) {
      const auto& column = downCast<ColumnRefExpression>(*property->expression);
      if (column.column != 0 && column.fields == 0) {
        return KeyReference(position, path, outputs, column.column);
      }
    }
    auto expression = property->expression->Copy();
    ReplaceColumns(expression, [&](Oid column) {
      return ColumnRefExpression::Resolved(ColumnName(element, column),
                                           factor.table);
    });
    const auto output =
      Output(outputs[position], graph_property.oid, *expression);
    return std::make_unique<ColumnRefExpression>(output, factor.alias);
  }

  void ReplaceProperties(std::unique_ptr<ParsedExpression>& expression,
                         const std::vector<idx_t>& path, Outputs& outputs) {
    if (const auto* variable = PropertyVariable(*expression)) {
      auto name = expression->GetName();
      expression = PropertyReference(FactorOf(*variable), path, outputs,
                                     *variable, PropertyName(*expression));
      expression->SetAlias(std::move(name));
      return;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        ReplaceProperties(child, path, outputs);
      });
  }

  std::unique_ptr<ParsedExpression> KeyReference(idx_t position,
                                                 const std::vector<idx_t>& path,
                                                 Outputs& outputs, Oid column) {
    if (const auto& source = _key_sources[position]; source.endpoint) {
      const auto& references = source.endpoint->references;
      const auto found = absl::c_find(references, column);
      SDB_ASSERT(found != references.end());
      return KeyReference(source.edge, path, outputs,
                          source.endpoint->key[found - references.begin()]);
    }
    const ColumnRefExpression key{
      ColumnName(_elements[path[position]], column)};
    const auto output = Output(outputs[position], column, key);
    return std::make_unique<ColumnRefExpression>(output,
                                                 _factors[position].alias);
  }

  std::unique_ptr<ParsedExpression> EndpointCondition(
    idx_t edge, const GraphEndpoint& endpoint, idx_t vertex,
    const std::vector<idx_t>& path, Outputs& outputs) {
    const auto& source = _key_sources[vertex];
    const bool promised = source.endpoint == &endpoint && source.edge == edge;
    std::vector<std::unique_ptr<ParsedExpression>> conditions;
    conditions.reserve(endpoint.key.size());
    for (size_t i = 0; i != endpoint.key.size(); ++i) {
      auto key = KeyReference(edge, path, outputs, endpoint.key[i]);
      if (promised) {
        conditions.push_back(std::make_unique<OperatorExpression>(
          ExpressionType::OPERATOR_IS_NOT_NULL, std::move(key)));
        continue;
      }
      conditions.push_back(std::make_unique<ComparisonExpression>(
        ExpressionType::COMPARE_EQUAL,
        KeyReference(vertex, path, outputs, endpoint.references[i]),
        std::move(key)));
    }
    return ConjunctionExpression::Conjoin(std::move(conditions));
  }

  const GraphEndpoint* EndpointOf(const std::vector<idx_t>& path, idx_t edge,
                                  idx_t vertex) const {
    const auto orientation = Orient(path, edge);
    if (orientation.forward == orientation.reverse) {
      return nullptr;
    }
    const auto& element = _elements[path[edge]];
    const bool at_source = _factors[edge].source.GetIndex() == vertex;
    return at_source == orientation.forward ? &element.source
                                            : &element.destination;
  }

  bool HasKeyTypes(const GraphElement& edge, const GraphEndpoint& endpoint,
                   const GraphElement& vertex) const {
    return absl::c_equal(
      endpoint.key, endpoint.references, [&](Oid key, Oid reference) {
        return ColumnType(edge, key) == ColumnType(vertex, reference);
      });
  }

  KeySource KeySourceOf(idx_t vertex, const std::vector<idx_t>& path,
                        const std::vector<ElementOutput>& needed) const {
    KeySource chosen;
    for (idx_t edge = 0; edge < _factors.size(); ++edge) {
      const auto& factor = _factors[edge];
      if (!IsEdge(factor.kind) || (factor.source.GetIndex() != vertex &&
                                   factor.destination.GetIndex() != vertex)) {
        continue;
      }
      const auto* endpoint = EndpointOf(path, edge, vertex);
      if (!endpoint || !HasKeyTypes(_elements[path[edge]], *endpoint,
                                    _elements[path[vertex]])) {
        return {};
      }
      if (!chosen.endpoint) {
        chosen = {.edge = edge, .endpoint = endpoint};
      }
    }
    const bool covered =
      chosen.endpoint && absl::c_all_of(needed, [&](const auto& output) {
        return absl::c_linear_search(chosen.endpoint->references, output.read);
      });
    return covered ? chosen : KeySource{};
  }

  void ChooseKeySources(const std::vector<idx_t>& path, const Outputs& needed) {
    for (idx_t vertex = 0; vertex < _factors.size(); ++vertex) {
      if (!IsEdge(_factors[vertex].kind)) {
        _key_sources[vertex] = KeySourceOf(vertex, path, needed[vertex]);
      }
    }
  }

  std::unique_ptr<TableRef> ElementRef(idx_t position,
                                       const GraphElement& element,
                                       std::vector<ElementOutput>& outputs) {
    auto node = std::make_unique<SelectNode>();
    for (auto& output : outputs) {
      output.expression->SetAlias(output.name);
      node->select_list.push_back(std::move(output.expression));
    }
    if (node->select_list.empty()) {
      node->select_list.push_back(ConstantExpression::Boolean(true));
      node->select_list.back()->SetAlias(Fresh());
    }
    const auto element_binder = Binder::CreateBinder(_context, &_tables);
    auto acting = _tables.GetLookup().ActsAs();
    if (!acting.privileges->IsSystem()) {
      acting.privileges = acting.current_user;
    }
    element_binder->Enter(element_binder->NewBodyScope(
      {_context, _tables.View(), _tables.GetLookup().Scope(), acting}));
    auto table = std::make_unique<BaseTableRef>();
    table->reference = {.oid = element.table};
    table->alias = _factors[position].table;
    const auto relation = element_binder->GetRelation(
      {}, table->reference, table->seen, QueryLocation{});
    table->seen = FullNameOf(_tables.View(), relation);
    Binder::ListColumns(table->seen,
                        sdb::connector::ColumnsOf(_context, relation));
    node->from_table = std::move(table);
    auto statement = std::make_unique<SelectStatement>();
    statement->node = std::move(node);
    SubqueryRef subquery{std::move(statement), _factors[position].alias};
    auto bound = element_binder->Bind(static_cast<TableRef&>(subquery));
    return std::make_unique<BoundRefWrapper>(std::move(bound), element_binder);
  }

  Orientation Orient(const std::vector<idx_t>& path, idx_t position) const {
    const auto& factor = _factors[position];
    const auto& edge = _elements[path[position]];
    const auto source = _elements[path[factor.source.GetIndex()]].oid;
    const auto destination = _elements[path[factor.destination.GetIndex()]].oid;
    return {
      .forward = source == edge.source.element &&
                 destination == edge.destination.element,
      .reverse = factor.kind == GraphElementPatternKind::EDGE_ANY &&
                 destination == edge.source.element &&
                 source == edge.destination.element,
    };
  }

  Outputs OutputsOf(const std::vector<idx_t>& path) {
    _key_sources.assign(_factors.size(), {});
    Outputs outputs(_factors.size());
    BuildPath(path, outputs);
    return outputs;
  }

  std::unique_ptr<QueryNode> PathQuery(const std::vector<idx_t>& path) {
    const auto generated = _generated;
    auto needed = OutputsOf(path);
    _generated = generated;
    ChooseKeySources(path, needed);
    Outputs outputs(_factors.size());
    auto node = BuildPath(path, outputs);
    std::unique_ptr<TableRef> from;
    for (idx_t i = 0; i < _factors.size(); ++i) {
      const bool skipped = _key_sources[i].endpoint;
      auto element =
        ElementRef(i, _elements[path[i]], (skipped ? needed : outputs)[i]);
      if (skipped) {
        continue;
      }
      if (!from) {
        from = std::move(element);
        continue;
      }
      auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
      join->left = std::move(from);
      join->right = std::move(element);
      from = std::move(join);
    }
    node->from_table = std::move(from);
    return node;
  }

  std::unique_ptr<SelectNode> BuildPath(const std::vector<idx_t>& path,
                                        Outputs& outputs) {
    std::vector<std::unique_ptr<ParsedExpression>> conditions;
    for (idx_t i = 0; i < _factors.size(); ++i) {
      const auto& factor = _factors[i];
      if (IsEdge(factor.kind)) {
        const auto& edge = _elements[path[i]];
        const auto source = factor.source.GetIndex();
        const auto destination = factor.destination.GetIndex();
        const auto orientation = Orient(path, i);
        const auto both = [&](idx_t from, idx_t to) {
          std::vector<std::unique_ptr<ParsedExpression>> ends;
          ends.push_back(
            EndpointCondition(i, edge.source, from, path, outputs));
          ends.push_back(
            EndpointCondition(i, edge.destination, to, path, outputs));
          return ConjunctionExpression::Conjoin(std::move(ends));
        };
        std::unique_ptr<ParsedExpression> condition;
        if (orientation.forward) {
          condition = both(source, destination);
        }
        if (orientation.reverse) {
          auto reverse = both(destination, source);
          condition = condition ? std::make_unique<ConjunctionExpression>(
                                    ExpressionType::CONJUNCTION_OR,
                                    std::move(condition), std::move(reverse))
                                : std::move(reverse);
        }
        SDB_ASSERT(condition);
        conditions.push_back(std::move(condition));
      }
      for (const auto* where : factor.where_clauses) {
        auto copy = where->Copy();
        ReplaceProperties(copy, path, outputs);
        conditions.push_back(std::move(copy));
      }
    }
    if (_ref.where_clause) {
      auto copy = _ref.where_clause->Copy();
      ReplaceProperties(copy, path, outputs);
      conditions.push_back(std::move(copy));
    }
    auto node = std::make_unique<SelectNode>();
    for (size_t i = 0; i != _ref.columns.size(); ++i) {
      auto column = _ref.columns[i]->Copy();
      ReplaceProperties(column, path, outputs);
      column->SetAlias(_names[i]);
      node->select_list.push_back(std::move(column));
    }
    node->where_clause = ConjunctionExpression::Conjoin(std::move(conditions));
    return node;
  }

  bool ConnectsChosen(const std::vector<idx_t>& path, idx_t position) const {
    for (idx_t i = 0; i <= position; ++i) {
      const auto& factor = _factors[i];
      if (!IsEdge(factor.kind)) {
        continue;
      }
      const auto source = factor.source.GetIndex();
      const auto destination = factor.destination.GetIndex();
      if (source > position || destination > position ||
          (i != position && source != position && destination != position)) {
        continue;
      }
      const auto orientation = Orient(path, i);
      if (!orientation.forward && !orientation.reverse) {
        return false;
      }
    }
    return true;
  }

  void Prepare() {
    CheckPattern();
    NameColumns();
    if (_has_subquery) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("subqueries within GRAPH_TABLE reference are not supported"));
    }
  }

  void Walk(absl::FunctionRef<void(const std::vector<idx_t>&)> leaf) {
    BuildFactors();
    ResolveCandidates();
    std::vector<idx_t> path(_factors.size());
    Enumerate(path, 0, leaf);
  }

  void Enumerate(std::vector<idx_t>& path, idx_t position,
                 absl::FunctionRef<void(const std::vector<idx_t>&)> leaf) {
    if (++_enumerated % kEnumerateInterruptInterval == 0) {
      _context.InterruptCheck();
    }
    if (position == _factors.size()) {
      leaf(path);
      return;
    }
    for (const auto candidate : _factors[position].candidates) {
      path[position] = candidate;
      if (ConnectsChosen(path, position)) {
        Enumerate(path, position + 1, leaf);
      }
    }
  }

  void NullProperties(std::unique_ptr<ParsedExpression>& expression) {
    if (PropertyVariable(*expression)) {
      auto name = expression->GetName();
      expression = NullOf(*PropertyNamed(PropertyName(*expression)));
      expression->SetAlias(std::move(name));
      return;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression,
      [&](std::unique_ptr<ParsedExpression>& child) { NullProperties(child); });
  }

  std::unique_ptr<QueryNode> EmptyQuery() {
    auto node = std::make_unique<SelectNode>();
    for (size_t i = 0; i != _ref.columns.size(); ++i) {
      auto column = _ref.columns[i]->Copy();
      NullProperties(column);
      column->SetAlias(_names[i]);
      node->select_list.push_back(std::move(column));
    }
    node->from_table = std::make_unique<EmptyTableRef>();
    std::vector<std::unique_ptr<ParsedExpression>> conditions;
    conditions.push_back(ConstantExpression::Boolean(false));
    const auto add = [&](const ParsedExpression* where) {
      conditions.push_back(where->Copy());
      NullProperties(conditions.back());
    };
    for (const auto& factor : _factors) {
      absl::c_for_each(factor.where_clauses, add);
    }
    if (_ref.where_clause) {
      add(_ref.where_clause.get());
    }
    node->where_clause = ConjunctionExpression::Conjoin(std::move(conditions));
    return node;
  }

  Binder& _binder;
  Binder& _tables;
  ClientContext& _context;
  std::string_view _graph_name;
  const PropertyGraphDefinition& _graph;
  const std::vector<GraphElement>& _elements;
  GraphTableRef& _ref;
  NameIndex _property_names;
  std::vector<Identifier> _variables;
  std::vector<identifier_set_t> _lambda_parameters;
  std::vector<PathFactor> _factors;
  std::vector<KeySource> _key_sources;
  std::vector<Identifier> _names;
  std::vector<Oid> _parts;
  bool _has_subquery = false;
  idx_t _enumerated = 0;
  idx_t _generated = 0;
};

}  // namespace

void ResolveGraphTable(ClientContext& context, const GraphTableRef& ref,
                       const sdb::catalog::Object& graph) {
  const auto binder = Binder::CreateBinder(context);
  const auto definition = sdb::catalog::WithoutGone(binder->View(), graph);
  GraphTableRef copy;
  copy.path_patterns = irs::utils::CopyOf(ref.path_patterns);
  copy.where_clause = irs::utils::CopyOf(ref.where_clause);
  copy.columns = irs::utils::CopyOf(ref.columns);
  copy.reference = ref.reference;
  GraphTablePlanner{*binder, *binder, graph.header.name, *definition, copy}
    .Resolve();
}

BoundStatement Binder::Bind(GraphTableRef& ref) {
  const auto& name = ref.graph_name;
  const SeenRelation seen{
    .place = name.place.GetIdentifierName(),
    .schema = name.schema.GetIdentifierName(),
    .name = name.name.GetIdentifierName(),
  };
  const auto relation =
    GetRelation(name, ref.reference, seen, ref.query_location);
  const auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation);
  if (!local || local->part != 0 ||
      local->object->header.kind != sdb::catalog::Kind::PropertyGraph) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"", name.name.GetIdentifierName(),
                            "\" is not a property graph"));
  }
  const auto& graph = *local->object;
  if (const auto checks = NewRelationChecks();
      checks.role && !local->directory) {
    CheckRight(*checks.role, graph, sdb::catalog::AclMode::Select).Require();
  }
  std::shared_ptr<Binder> inside;
  if (local->directory) {
    inside = CreateBinder(context, this);
    inside->EnterDirectory(local->directory);
  }
  auto& tables = inside ? *inside : *this;
  const auto definition = sdb::catalog::WithoutGone(tables.View(), graph);
  GraphTablePlanner planner{*this, tables, graph.header.name, *definition, ref};
  auto statement = std::make_unique<SelectStatement>();
  statement->node = planner.Plan();
  RecordRelation(ref.node, relation, FullNameOf(View(), relation), {});
  if (auto recorder = GetRecorder(); recorder && !local->directory) {
    recorder->Parts(ref.node, planner.TakeParts());
  }
  SubqueryRef subquery{std::move(statement), ref.alias.empty()
                                               ? Identifier{"graph_table"}
                                               : ref.alias};
  subquery.column_name_alias = ref.column_name_alias;
  subquery.lateral = true;
  return Bind(subquery);
}

}  // namespace duckdb
