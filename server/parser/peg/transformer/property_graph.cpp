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

#include "iresearch/utils/meta/enum_util.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/info/alter_property_graph.hpp"
#include "server/parser/info/create_property_graph.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/tableref/graph_table_ref.hpp"

namespace duckdb {
namespace {

idx_t PathCount(const ParsedExpression& number) {
  const auto count = PEGTransformerFactory::QuantifierBound(number);
  if (!count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("the number of paths to select must be positive"));
  }
  return count;
}

std::unique_ptr<AlterPropertyGraphInfo> MakeAlter(
  AlterPropertyGraphAction action) {
  auto result = std::make_unique<AlterPropertyGraphInfo>();
  result->action = action;
  return result;
}

GraphLabelExpression Negated(GraphLabelExpression expression) {
  GraphLabelExpression result{.kind = GraphLabelExpressionKind::NEGATION};
  result.children.push_back(std::move(expression));
  return result;
}

GraphLabelExpression Combined(
  GraphLabelExpressionKind kind, GraphLabelExpression first,
  std::optional<std::vector<GraphLabelExpression>> others) {
  if (!others) {
    return first;
  }
  GraphLabelExpression result{.kind = kind};
  result.children.push_back(std::move(first));
  result.children.append_range(std::move(*others));
  return result;
}

std::unique_ptr<ParsedExpression> MakePredicate(
  std::string_view name,
  std::vector<std::unique_ptr<ParsedExpression>> arguments) {
  auto result = std::make_unique<FunctionExpression>(Identifier{name},
                                                     std::move(arguments));
  result->IsOperatorMutable() = true;
  return result;
}

std::unique_ptr<ParsedExpression> LabelTest(
  const GraphLabelExpression& labels) {
  std::vector<std::unique_ptr<ParsedExpression>> children;
  children.reserve(labels.children.size());
  for (const auto& child : labels.children) {
    children.push_back(LabelTest(child));
  }
  switch (labels.kind) {
    case GraphLabelExpressionKind::NAME:
      children.push_back(
        ConstantExpression::String(labels.name.GetIdentifierName()));
      [[fallthrough]];
    case GraphLabelExpressionKind::WILDCARD:
      return MakePredicate(kIsLabeled, std::move(children));
    case GraphLabelExpressionKind::NEGATION:
      return std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_NOT,
                                                  std::move(children));
    case GraphLabelExpressionKind::CONJUNCTION:
      return std::make_unique<ConjunctionExpression>(
        ExpressionType::CONJUNCTION_AND, std::move(children));
    case GraphLabelExpressionKind::DISJUNCTION:
      return std::make_unique<ConjunctionExpression>(
        ExpressionType::CONJUNCTION_OR, std::move(children));
  }
}

std::unique_ptr<ParsedExpression> NegatedIf(
  bool negated, std::unique_ptr<ParsedExpression> test) {
  return negated ? std::make_unique<OperatorExpression>(
                     ExpressionType::OPERATOR_NOT, std::move(test))
                 : std::move(test);
}

PropertyGraphElement MakeElement(
  PropertyGraphElementKind kind, const QualifiedName& table,
  const std::optional<Identifier>& alias,
  std::optional<std::vector<Identifier>> key,
  std::optional<std::vector<PropertyGraphLabel>> labels) {
  PropertyGraphElement result{
    .kind = kind,
    .table = table,
    .alias = alias.value_or(table.name),
    .key = std::move(key).value_or(std::vector<Identifier>{}),
  };
  if (labels) {
    result.labels = std::move(*labels);
  } else {
    result.labels.emplace_back();
  }
  return result;
}

std::unique_ptr<AlterPropertyGraphInfo> DropElements(
  PropertyGraphElementKind kind, const std::vector<Identifier>& names,
  const std::optional<bool>& cascade) {
  auto result = MakeAlter(AlterPropertyGraphAction::DROP_ELEMENTS);
  result->element_kind = kind;
  result->names = names;
  result->cascade = cascade.value_or(false);
  return result;
}

}  // namespace

std::unique_ptr<CreateInfo>
PEGTransformerFactory::TransformCreatePropertyGraphStmt(
  PEGTransformer& transformer, const QualifiedName& name,
  std::optional<std::vector<PropertyGraphElement>> vertex_tables,
  std::optional<std::vector<PropertyGraphElement>> edge_tables) {
  auto info = std::make_unique<CreatePropertyGraphInfo>();
  info->name = name;
  if (vertex_tables) {
    info->elements = std::move(*vertex_tables);
  }
  if (edge_tables) {
    info->elements.append_range(std::move(*edge_tables));
  }
  return info;
}

PropertyGraphElement PEGTransformerFactory::TransformVertexTableDefinition(
  PEGTransformer& transformer, const QualifiedName& table,
  const std::optional<Identifier>& alias,
  std::optional<std::vector<Identifier>> key,
  std::optional<std::vector<PropertyGraphLabel>> labels) {
  return MakeElement(PropertyGraphElementKind::VERTEX, table, alias,
                     std::move(key), std::move(labels));
}

PropertyGraphElement PEGTransformerFactory::TransformEdgeTableDefinition(
  PEGTransformer& transformer, const QualifiedName& table,
  const std::optional<Identifier>& alias,
  std::optional<std::vector<Identifier>> key, PropertyGraphEndpoint source,
  PropertyGraphEndpoint destination,
  std::optional<std::vector<PropertyGraphLabel>> labels) {
  auto result = MakeElement(PropertyGraphElementKind::EDGE, table, alias,
                            std::move(key), std::move(labels));
  result.source = std::move(source);
  result.destination = std::move(destination);
  return result;
}

PropertyGraphEndpoint PEGTransformerFactory::TransformVertexKeyReference(
  PEGTransformer& transformer, std::vector<Identifier> key,
  PropertyGraphEndpoint referenced) {
  referenced.key = std::move(key);
  return referenced;
}

PropertyGraphEndpoint PEGTransformerFactory::TransformReferencedVertexKey(
  PEGTransformer& transformer, const Identifier& vertex,
  std::vector<Identifier> references) {
  return {.vertex = vertex, .references = std::move(references)};
}

PropertyGraphEndpoint PEGTransformerFactory::TransformVertexAliasReference(
  PEGTransformer& transformer, const Identifier& vertex) {
  return {.vertex = vertex};
}

std::vector<PropertyGraphLabel>
PEGTransformerFactory::TransformDefaultLabelProperties(
  PEGTransformer& transformer, PropertyGraphLabel properties) {
  std::vector<PropertyGraphLabel> result;
  result.push_back(std::move(properties));
  return result;
}

PropertyGraphLabel PEGTransformerFactory::TransformLabelAndProperties(
  PEGTransformer& transformer, const Identifier& label,
  std::optional<PropertyGraphLabel> properties) {
  auto result = std::move(properties).value_or(PropertyGraphLabel{});
  result.name = label;
  return result;
}

Identifier PEGTransformerFactory::TransformDefaultLabel(
  PEGTransformer& transformer) {
  return {};
}

PropertyGraphLabel PEGTransformerFactory::TransformNoProperties(
  PEGTransformer& transformer) {
  return {.all_columns = false};
}

PropertyGraphLabel PEGTransformerFactory::TransformAllColumnsProperties(
  PEGTransformer& transformer) {
  return {.all_columns = true};
}

PropertyGraphLabel PEGTransformerFactory::TransformPropertyList(
  PEGTransformer& transformer, std::vector<PropertyGraphProperty> properties) {
  return {.all_columns = false, .properties = std::move(properties)};
}

PropertyGraphProperty PEGTransformerFactory::TransformLabeledExpression(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> expression,
  const std::optional<std::string>& alias) {
  return {.name = alias ? Identifier{*alias} : Identifier{},
          .expression = std::move(expression)};
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformAlterPropertyGraphStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_exists,
  const QualifiedName& name, std::unique_ptr<AlterPropertyGraphInfo> action) {
  action->target = TargetOf(ObjectType::PropertyGraph, if_exists, name);
  return action;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAddVertexTables(
  PEGTransformer& transformer, std::vector<PropertyGraphElement> vertex_tables,
  std::optional<std::unique_ptr<AlterPropertyGraphInfo>> edge_tables) {
  auto result = MakeAlter(AlterPropertyGraphAction::ADD_ELEMENTS);
  result->elements = std::move(vertex_tables);
  if (edge_tables) {
    result->elements.append_range(std::move((*edge_tables)->elements));
  }
  return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAddEdgeTables(
  PEGTransformer& transformer, std::vector<PropertyGraphElement> edge_tables) {
  auto result = MakeAlter(AlterPropertyGraphAction::ADD_ELEMENTS);
  result->elements = std::move(edge_tables);
  return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformDropVertexTables(
  PEGTransformer& transformer, const std::vector<Identifier>& names,
  const std::optional<bool>& cascade) {
  return DropElements(PropertyGraphElementKind::VERTEX, names, cascade);
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformDropEdgeTables(
  PEGTransformer& transformer, const std::vector<Identifier>& names,
  const std::optional<bool>& cascade) {
  return DropElements(PropertyGraphElementKind::EDGE, names, cascade);
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAlterElementTable(
  PEGTransformer& transformer, const PropertyGraphElementKind& kind,
  const Identifier& element, std::unique_ptr<AlterPropertyGraphInfo> action) {
  action->element_kind = kind;
  action->element = element;
  return action;
}

PropertyGraphElementKind PEGTransformerFactory::TransformVertexElementKind(
  PEGTransformer& transformer) {
  return PropertyGraphElementKind::VERTEX;
}

PropertyGraphElementKind PEGTransformerFactory::TransformEdgeElementKind(
  PEGTransformer& transformer) {
  return PropertyGraphElementKind::EDGE;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAddLabels(
  PEGTransformer& transformer, std::vector<PropertyGraphLabel> labels) {
  auto result = MakeAlter(AlterPropertyGraphAction::ADD_LABELS);
  result->labels = std::move(labels);
  return result;
}

PropertyGraphLabel PEGTransformerFactory::TransformAddLabel(
  PEGTransformer& transformer, const Identifier& label,
  PropertyGraphLabel properties) {
  properties.name = label;
  return properties;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformDropLabel(PEGTransformer& transformer,
                                          const Identifier& label,
                                          const std::optional<bool>& cascade) {
  auto result = MakeAlter(AlterPropertyGraphAction::DROP_LABEL);
  result->label = label;
  result->cascade = cascade.value_or(false);
  return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAlterLabelAddProperties(
  PEGTransformer& transformer, const Identifier& label,
  PropertyGraphLabel properties) {
  auto result = MakeAlter(AlterPropertyGraphAction::ADD_PROPERTIES);
  result->label = label;
  result->properties = std::move(properties.properties);
  return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAlterLabelDropProperties(
  PEGTransformer& transformer, const Identifier& label,
  const std::vector<Identifier>& names, const std::optional<bool>& cascade) {
  auto result = MakeAlter(AlterPropertyGraphAction::DROP_PROPERTIES);
  result->label = label;
  result->names = names;
  result->cascade = cascade.value_or(false);
  return result;
}

std::unique_ptr<GraphTableRef> PEGTransformerFactory::TransformGraphTableCall(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> call) {
  auto result = std::make_unique<GraphTableRef>();
  result->SetSource(std::move(call));
  return result;
}

std::unique_ptr<GraphTableRef> PEGTransformerFactory::TransformGraphTableName(
  PEGTransformer& transformer, const QualifiedName& graph) {
  auto result = std::make_unique<GraphTableRef>();
  result->graph_name = graph;
  return result;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformGraphTableRef(
  PEGTransformer& transformer, std::unique_ptr<GraphTableRef> source,
  std::unique_ptr<GraphTableRef> pattern, std::optional<GraphTableRows> rows,
  std::vector<std::unique_ptr<ParsedExpression>> columns,
  std::optional<TableAlias> alias) {
  pattern->graph_name = std::move(source->graph_name);
  pattern->functions = std::move(source->functions);
  pattern->rows = std::move(rows).value_or(GraphTableRows{});
  pattern->columns = std::move(columns);
  SetTableAlias(*pattern, std::move(alias));
  return pattern;
}

GraphTableRows PEGTransformerFactory::TransformRowPerMatch(
  PEGTransformer& transformer) {
  return {};
}

GraphTableRows PEGTransformerFactory::TransformRowPerVertex(
  PEGTransformer& transformer, const Identifier& vertex,
  const std::optional<std::vector<Identifier>>& paths) {
  return {.kind = GraphRowKind::VERTEX,
          .variables = {vertex},
          .paths = paths.value_or(std::vector<Identifier>{})};
}

GraphTableRows PEGTransformerFactory::TransformRowPerStep(
  PEGTransformer& transformer, const Identifier& from, const Identifier& edge,
  const Identifier& to, const std::optional<std::vector<Identifier>>& paths) {
  return {.kind = GraphRowKind::STEP,
          .variables = {from, edge, to},
          .paths = paths.value_or(std::vector<Identifier>{})};
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformGraphTableColumns(
  PEGTransformer& transformer, std::vector<PropertyGraphProperty> columns) {
  std::vector<std::unique_ptr<ParsedExpression>> result;
  result.reserve(columns.size());
  for (auto& column : columns) {
    auto expression = column.expression->Copy();
    if (!column.name.empty()) {
      expression->SetAlias(column.name);
    }
    result.push_back(std::move(expression));
  }
  return result;
}

std::unique_ptr<GraphTableRef> PEGTransformerFactory::TransformGraphPattern(
  PEGTransformer& transformer, const std::optional<GraphMatchMode>& match_mode,
  std::vector<GraphPathPattern> paths,
  const std::optional<GraphPathPrefix>& keep,
  std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
  auto result = std::make_unique<GraphTableRef>();
  result->match_mode = match_mode.value_or(GraphMatchMode::REPEATABLE_ELEMENTS);
  result->path_patterns = std::move(paths);
  if (keep) {
    if (absl::c_any_of(result->path_patterns, [](const GraphPathPattern& path) {
          return path.prefix.search != GraphPathSearch::ALL;
        })) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("KEEP cannot be combined with a path pattern that has a path "
                "search prefix"));
    }
    result->keep = *keep;
  }
  if (where_clause) {
    result->where_clause = std::move(*where_clause);
  }
  return result;
}

GraphMatchMode PEGTransformerFactory::TransformRepeatableElements(
  PEGTransformer& transformer) {
  return GraphMatchMode::REPEATABLE_ELEMENTS;
}

GraphMatchMode PEGTransformerFactory::TransformDifferentEdges(
  PEGTransformer& transformer) {
  return GraphMatchMode::DIFFERENT_EDGES;
}

GraphPathPattern PEGTransformerFactory::TransformPathPattern(
  PEGTransformer& transformer, const std::optional<Identifier>& variable,
  const std::optional<GraphPathPrefix>& prefix, GraphPathPattern path) {
  if (variable) {
    path.variable = *variable;
  }
  if (prefix) {
    path.prefix = *prefix;
  }
  return path;
}

GraphPathPrefix PEGTransformerFactory::TransformShortestGroupPrefix(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> count,
  const std::optional<GraphPathMode>& mode, const bool& path_word) {
  return {.search = GraphPathSearch::SHORTEST_GROUP,
          .mode = mode.value_or(GraphPathMode::WALK),
          .count = count ? PathCount(**count) : 1};
}

GraphPathPrefix PEGTransformerFactory::TransformPathSearchPrefix(
  PEGTransformer& transformer, GraphPathPrefix search,
  const std::optional<GraphPathMode>& mode, const bool& path_word) {
  search.mode = mode.value_or(GraphPathMode::WALK);
  return search;
}

GraphPathPrefix PEGTransformerFactory::TransformPathModePrefix(
  PEGTransformer& transformer, const GraphPathMode& mode,
  const bool& path_word) {
  return {.mode = mode};
}

GraphPathPrefix PEGTransformerFactory::TransformAllPathSearch(
  PEGTransformer& transformer, const bool& shortest) {
  return {.search =
            shortest ? GraphPathSearch::ALL_SHORTEST : GraphPathSearch::ALL};
}

GraphPathPrefix PEGTransformerFactory::TransformAnyShortestPathSearch(
  PEGTransformer& transformer) {
  return {.search = GraphPathSearch::ANY_SHORTEST};
}

GraphPathPrefix PEGTransformerFactory::TransformAnyCheapestPathSearch(
  PEGTransformer& transformer) {
  return {.search = GraphPathSearch::ANY_CHEAPEST};
}

GraphPathPrefix PEGTransformerFactory::TransformAnyPathSearch(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> count) {
  return {.search = GraphPathSearch::ANY,
          .count = count ? PathCount(**count) : 1};
}

GraphPathPrefix PEGTransformerFactory::TransformShortestPathSearch(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> count) {
  return {.search = GraphPathSearch::SHORTEST, .count = PathCount(*count)};
}

GraphPathMode PEGTransformerFactory::TransformPathMode(
  PEGTransformer& transformer, ParseResult& parse_result) {
  return EnumFromString<GraphPathMode>(KeywordsOf(parse_result));
}

GraphPathPattern PEGTransformerFactory::TransformPathTerm(
  PEGTransformer& transformer, std::vector<GraphElementPattern> elements) {
  return {.elements = std::move(elements)};
}

GraphElementPattern PEGTransformerFactory::TransformPathFactor(
  PEGTransformer& transformer, GraphElementPattern element,
  std::optional<GraphPatternQuantifier> quantifier) {
  if (quantifier) {
    if (element.IsQuantified()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("an element pattern takes at most one quantifier"));
    }
    element.min_count = quantifier->min_count;
    element.max_count = quantifier->max_count;
    element.questioned = quantifier->questioned;
  }
  return element;
}

GraphElementPattern PEGTransformerFactory::TransformVertexPattern(
  PEGTransformer& transformer, GraphElementPattern filler) {
  filler.kind = GraphElementPatternKind::VERTEX;
  return filler;
}

GraphElementPattern PEGTransformerFactory::TransformLeftEdgePattern(
  PEGTransformer& transformer, GraphElementPattern filler,
  const GraphElementPattern& end) {
  filler.kind = GraphElementPatternKind::EDGE_LEFT;
  filler.min_count = end.min_count;
  return filler;
}

GraphElementPattern PEGTransformerFactory::TransformRightOrAnyEdgePattern(
  PEGTransformer& transformer, GraphElementPattern filler,
  const GraphElementPattern& end) {
  filler.kind = end.kind;
  filler.min_count = end.min_count;
  return filler;
}

GraphElementPattern PEGTransformerFactory::TransformLeftEdgeStar(
  PEGTransformer& transformer) {
  return {.kind = GraphElementPatternKind::EDGE_LEFT, .min_count = 0};
}

GraphElementPattern PEGTransformerFactory::TransformLeftEdge(
  PEGTransformer& transformer) {
  return {.kind = GraphElementPatternKind::EDGE_LEFT};
}

GraphElementPattern PEGTransformerFactory::TransformRightEdgeStar(
  PEGTransformer& transformer) {
  return {.kind = GraphElementPatternKind::EDGE_RIGHT, .min_count = 0};
}

GraphElementPattern PEGTransformerFactory::TransformRightEdge(
  PEGTransformer& transformer) {
  return {.kind = GraphElementPatternKind::EDGE_RIGHT};
}

GraphElementPattern PEGTransformerFactory::TransformAnyEdgeStar(
  PEGTransformer& transformer) {
  return {.kind = GraphElementPatternKind::EDGE_ANY, .min_count = 0};
}

GraphElementPattern PEGTransformerFactory::TransformAnyEdge(
  PEGTransformer& transformer) {
  return {.kind = GraphElementPatternKind::EDGE_ANY};
}

GraphElementPattern PEGTransformerFactory::TransformParenthesizedPathPattern(
  PEGTransformer& transformer, GraphPathPattern path,
  std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
  GraphElementPattern result{.kind = GraphElementPatternKind::NESTED_PATH};
  result.path = std::move(path.elements);
  if (where_clause) {
    result.where_clause = std::move(*where_clause);
  }
  return result;
}

GraphElementPattern PEGTransformerFactory::TransformOnlyEdgeCost(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> cost) {
  GraphElementPattern result;
  result.cost = std::move(cost);
  return result;
}

GraphElementPattern PEGTransformerFactory::TransformDescribedEdge(
  PEGTransformer& transformer, GraphElementPattern edge,
  std::optional<std::unique_ptr<ParsedExpression>> cost) {
  if (cost) {
    edge.cost = std::move(*cost);
  }
  return edge;
}

GraphElementPattern PEGTransformerFactory::TransformElementPatternFiller(
  PEGTransformer& transformer, const std::optional<Identifier>& variable,
  std::optional<GraphLabelExpression> labels,
  std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
  GraphElementPattern result;
  if (variable) {
    result.variable = *variable;
  }
  result.labels = std::move(labels);
  if (where_clause) {
    result.where_clause = std::move(*where_clause);
  }
  return result;
}

GraphLabelExpression PEGTransformerFactory::TransformLabelExpression(
  PEGTransformer& transformer, GraphLabelExpression term,
  std::optional<std::vector<GraphLabelExpression>> disjuncts) {
  return Combined(GraphLabelExpressionKind::DISJUNCTION, std::move(term),
                  std::move(disjuncts));
}

GraphLabelExpression PEGTransformerFactory::TransformNegatedLabelDisjunct(
  PEGTransformer& transformer, GraphLabelExpression primary,
  std::optional<std::vector<GraphLabelExpression>> conjuncts) {
  return Combined(GraphLabelExpressionKind::CONJUNCTION,
                  Negated(std::move(primary)), std::move(conjuncts));
}

GraphLabelExpression PEGTransformerFactory::TransformLabelTerm(
  PEGTransformer& transformer, GraphLabelExpression factor,
  std::optional<std::vector<GraphLabelExpression>> conjuncts) {
  return Combined(GraphLabelExpressionKind::CONJUNCTION, std::move(factor),
                  std::move(conjuncts));
}

GraphLabelExpression PEGTransformerFactory::TransformNegatedLabelConjunct(
  PEGTransformer& transformer, GraphLabelExpression primary) {
  return Negated(std::move(primary));
}

GraphLabelExpression PEGTransformerFactory::TransformLabelNegation(
  PEGTransformer& transformer, GraphLabelExpression primary) {
  return Negated(std::move(primary));
}

GraphLabelExpression PEGTransformerFactory::TransformLabelWildcard(
  PEGTransformer& transformer) {
  return {.kind = GraphLabelExpressionKind::WILDCARD};
}

GraphLabelExpression PEGTransformerFactory::TransformLabelName(
  PEGTransformer& transformer, const Identifier& name) {
  return {.name = name};
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformIsLabeled(
  PEGTransformer& transformer, const bool& negated,
  GraphLabelExpression labels) {
  transformer.AddDepth(1);
  return NegatedIf(negated, LabelTest(labels));
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformIsEdgeEnd(
  PEGTransformer& transformer, const bool& negated, const bool& source,
  const Identifier& edge) {
  transformer.AddDepth(1);
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.push_back(std::make_unique<ColumnRefExpression>(edge));
  return NegatedIf(negated,
                   MakePredicate(source ? kIsSourceOf : kIsDestinationOf,
                                 std::move(arguments)));
}

bool PEGTransformerFactory::TransformSourceEnd(PEGTransformer& transformer) {
  return true;
}

bool PEGTransformerFactory::TransformDestinationEnd(
  PEGTransformer& transformer) {
  return false;
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphStarQuantifier(
  PEGTransformer& transformer) {
  return {.min_count = 0};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphPlusQuantifier(
  PEGTransformer& transformer) {
  return {.min_count = 1};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphQuestionQuantifier(
  PEGTransformer& transformer) {
  return {.min_count = 0, .max_count = 1, .questioned = true};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphQuantifierRange(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> min,
  std::optional<std::unique_ptr<ParsedExpression>> max) {
  return {.min_count = QuantifierBound(*min),
          .max_count = max ? QuantifierBound(**max) : optional_idx{}};
}

GraphPatternQuantifier
PEGTransformerFactory::TransformGraphQuantifierUpperBound(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> max) {
  return {.min_count = 0, .max_count = QuantifierBound(*max)};
}

GraphPatternQuantifier
PEGTransformerFactory::TransformGraphQuantifierExactBound(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> bound) {
  const auto count = QuantifierBound(*bound);
  return {.min_count = count, .max_count = count};
}

}  // namespace duckdb
