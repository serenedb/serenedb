#include "iresearch/common/exception.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_data/alter_property_graph_info.hpp"
#include "iresearch/parser/parsed_data/create_property_graph_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/parser/tableref/graph_table_ref.hpp"

namespace duckdb {
namespace {

idx_t QuantifierBound(const std::unique_ptr<ParsedExpression> &number_literal) {
	auto value = number_literal->Cast<ConstantExpression>().GetLiteral().ToValue();
	if (value.type().IsIntegral() && value.DefaultTryCastAs(LogicalType::UBIGINT)) {
		return NumericCast<idx_t>(value.GetValue<uint64_t>());
	}
	throw ParserException("syntax error at or near \"%s\"", number_literal->ToString());
}

GraphElementPattern ElementOfKind(GraphElementPattern element, GraphElementPatternKind kind) {
	element.kind = kind;
	return element;
}

GraphElementPattern StarOfKind(GraphElementPattern element, GraphElementPatternKind kind) {
	element.kind = kind;
	element.min_count = 0;
	return element;
}

idx_t PathCount(const std::unique_ptr<ParsedExpression> &number_literal) {
	const auto count = QuantifierBound(number_literal);
	if (!count) {
		throw ParserException("the number of paths to select must be positive");
	}
	return count;
}

std::unique_ptr<AlterPropertyGraphInfo> MakeAlter(AlterPropertyGraphAction action) {
	return std::make_unique<AlterPropertyGraphInfo>(action, AlterEntryData {});
}

PropertyGraphElement MakeElement(PropertyGraphElementKind kind, const QualifiedName &table,
                                 const std::optional<Identifier> &alias, std::optional<std::vector<Identifier>> key,
                                 std::optional<std::vector<PropertyGraphLabel>> labels) {
	PropertyGraphElement result {
	    .kind = kind,
	    .table = table,
	    .alias = alias ? *alias : table.Name(),
	};
	if (key) {
		result.key = std::move(*key);
	}
	if (labels) {
		result.labels = std::move(*labels);
	} else {
		result.labels.emplace_back();
	}
	return result;
}

} // namespace

std::unique_ptr<CreateStatement> PEGTransformerFactory::TransformCreatePropertyGraphStmt(
    PEGTransformer &transformer, const QualifiedName &qualified_name,
    std::optional<std::vector<PropertyGraphElement>> vertex_tables_clause,
    std::optional<std::vector<PropertyGraphElement>> edge_tables_clause) {
	auto info = std::make_unique<CreatePropertyGraphInfo>();
	info->SetQualifiedName(qualified_name);
	if (vertex_tables_clause) {
		info->elements = std::move(*vertex_tables_clause);
	}
	if (edge_tables_clause) {
		for (auto &element : *edge_tables_clause) {
			info->elements.push_back(std::move(element));
		}
	}
	auto result = std::make_unique<CreateStatement>();
	result->info = std::move(info);
	return result;
}

std::vector<PropertyGraphElement>
PEGTransformerFactory::TransformVertexTablesClause(PEGTransformer &transformer,
                                                   std::vector<PropertyGraphElement> vertex_table_definition) {
	return vertex_table_definition;
}

std::vector<PropertyGraphElement>
PEGTransformerFactory::TransformEdgeTablesClause(PEGTransformer &transformer,
                                                 std::vector<PropertyGraphElement> edge_table_definition) {
	return edge_table_definition;
}

PropertyGraphElement PEGTransformerFactory::TransformVertexTableDefinition(
    PEGTransformer &transformer, const QualifiedName &qualified_name, const std::optional<Identifier> &property_graph_table_alias,
    std::optional<std::vector<Identifier>> graph_table_key_clause,
    std::optional<std::vector<PropertyGraphLabel>> element_table_label_and_properties) {
	return MakeElement(PropertyGraphElementKind::VERTEX, qualified_name, property_graph_table_alias,
	                   std::move(graph_table_key_clause), std::move(element_table_label_and_properties));
}

PropertyGraphElement PEGTransformerFactory::TransformEdgeTableDefinition(
    PEGTransformer &transformer, const QualifiedName &qualified_name, const std::optional<Identifier> &property_graph_table_alias,
    std::optional<std::vector<Identifier>> graph_table_key_clause, PropertyGraphEndpoint source_vertex_table,
    PropertyGraphEndpoint destination_vertex_table, std::optional<std::vector<PropertyGraphLabel>> element_table_label_and_properties) {
	auto result = MakeElement(PropertyGraphElementKind::EDGE, qualified_name, property_graph_table_alias,
	                          std::move(graph_table_key_clause), std::move(element_table_label_and_properties));
	result.source = std::move(source_vertex_table);
	result.destination = std::move(destination_vertex_table);
	return result;
}

std::vector<Identifier> PEGTransformerFactory::TransformGraphTableKeyClause(PEGTransformer &transformer,
                                                                       const std::vector<Identifier> &col_id) {
	return col_id;
}

PropertyGraphEndpoint PEGTransformerFactory::TransformVertexKeyReference(PEGTransformer &transformer,
                                                                         std::vector<Identifier> graph_table_key_clause,
                                                                         PropertyGraphEndpoint referenced_vertex_key) {
	referenced_vertex_key.key = std::move(graph_table_key_clause);
	return referenced_vertex_key;
}

PropertyGraphEndpoint PEGTransformerFactory::TransformReferencedVertexKey(PEGTransformer &transformer,
                                                                          const Identifier &col_id,
                                                                          const std::vector<Identifier> &col_id_1) {
	return {.vertex = col_id, .references = col_id_1};
}

PropertyGraphEndpoint PEGTransformerFactory::TransformVertexAliasReference(PEGTransformer &transformer,
                                                                           const Identifier &col_id) {
	return {.vertex = col_id};
}

std::vector<PropertyGraphLabel>
PEGTransformerFactory::TransformDefaultLabelProperties(PEGTransformer &transformer,
                                                       PropertyGraphLabel element_table_properties) {
	std::vector<PropertyGraphLabel> result;
	result.push_back(std::move(element_table_properties));
	return result;
}

std::vector<PropertyGraphLabel>
PEGTransformerFactory::TransformLabelAndPropertiesList(PEGTransformer &transformer,
                                                       std::vector<PropertyGraphLabel> label_and_properties) {
	return label_and_properties;
}

PropertyGraphLabel PEGTransformerFactory::TransformLabelAndProperties(PEGTransformer &transformer,
                                                                      const Identifier &element_table_label_clause,
                                                                      std::optional<PropertyGraphLabel> element_table_properties) {
	PropertyGraphLabel result;
	if (element_table_properties) {
		result = std::move(*element_table_properties);
	}
	result.name = element_table_label_clause;
	return result;
}

Identifier PEGTransformerFactory::TransformDefaultLabel(PEGTransformer &transformer) {
	return Identifier();
}

PropertyGraphLabel PEGTransformerFactory::TransformNoProperties(PEGTransformer &transformer) {
	return {.all_columns = false};
}

PropertyGraphLabel PEGTransformerFactory::TransformAllColumnsProperties(PEGTransformer &transformer) {
	return {.all_columns = true};
}

PropertyGraphLabel PEGTransformerFactory::TransformPropertyList(PEGTransformer &transformer,
                                                                std::vector<PropertyGraphProperty> labeled_expression) {
	return {.all_columns = false, .properties = std::move(labeled_expression)};
}

PropertyGraphProperty PEGTransformerFactory::TransformLabeledExpression(PEGTransformer &transformer,
                                                                        std::unique_ptr<ParsedExpression> expression,
                                                                        const std::optional<Identifier> &labeled_expression_alias) {
	return {.name = labeled_expression_alias ? *labeled_expression_alias : Identifier(), .expression = std::move(expression)};
}

Identifier PEGTransformerFactory::TransformLabeledExpressionAlias(PEGTransformer &transformer, const std::string &col_label) {
	return Identifier(col_label);
}

std::unique_ptr<AlterInfo>
PEGTransformerFactory::TransformAlterPropertyGraphStmt(PEGTransformer &transformer, const QualifiedName &qualified_name,
                                                       std::unique_ptr<AlterPropertyGraphInfo> alter_property_graph_action) {
	alter_property_graph_action->SetQualifiedName(qualified_name);
	return std::move(alter_property_graph_action);
}

std::unique_ptr<AlterPropertyGraphInfo> PEGTransformerFactory::TransformRenamePropertyGraph(PEGTransformer &transformer,
                                                                                       const Identifier &col_id) {
	auto result = MakeAlter(AlterPropertyGraphAction::RENAME);
	result->new_name = col_id;
	return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAddVertexTables(PEGTransformer &transformer, std::vector<PropertyGraphElement> vertex_tables_clause,
                                                std::optional<std::unique_ptr<AlterPropertyGraphInfo>> add_edge_tables) {
	auto result = MakeAlter(AlterPropertyGraphAction::ADD_ELEMENTS);
	result->elements = std::move(vertex_tables_clause);
	if (add_edge_tables) {
		for (auto &element : (*add_edge_tables)->elements) {
			result->elements.push_back(std::move(element));
		}
	}
	return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAddEdgeTables(PEGTransformer &transformer, std::vector<PropertyGraphElement> edge_tables_clause) {
	auto result = MakeAlter(AlterPropertyGraphAction::ADD_ELEMENTS);
	result->elements = std::move(edge_tables_clause);
	return result;
}

std::unique_ptr<AlterPropertyGraphInfo> PEGTransformerFactory::TransformDropVertexTables(PEGTransformer &transformer,
                                                                                    const std::vector<Identifier> &col_id,
                                                                                    const std::optional<bool> &drop_behavior) {
	auto result = MakeAlter(AlterPropertyGraphAction::DROP_ELEMENTS);
	result->element_kind = PropertyGraphElementKind::VERTEX;
	result->names = col_id;
	result->cascade = drop_behavior && *drop_behavior;
	return result;
}

std::unique_ptr<AlterPropertyGraphInfo> PEGTransformerFactory::TransformDropEdgeTables(PEGTransformer &transformer,
                                                                                  const std::vector<Identifier> &col_id,
                                                                                  const std::optional<bool> &drop_behavior) {
	auto result = MakeAlter(AlterPropertyGraphAction::DROP_ELEMENTS);
	result->element_kind = PropertyGraphElementKind::EDGE;
	result->names = col_id;
	result->cascade = drop_behavior && *drop_behavior;
	return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAlterElementTable(PEGTransformer &transformer, const PropertyGraphElementKind &vertex_or_edge,
                                                  const Identifier &col_id,
                                                  std::unique_ptr<AlterPropertyGraphInfo> alter_element_table_action) {
	alter_element_table_action->element_kind = vertex_or_edge;
	alter_element_table_action->element = col_id;
	return alter_element_table_action;
}

PropertyGraphElementKind PEGTransformerFactory::TransformVertexElementKind(PEGTransformer &transformer) {
	return PropertyGraphElementKind::VERTEX;
}

PropertyGraphElementKind PEGTransformerFactory::TransformEdgeElementKind(PEGTransformer &transformer) {
	return PropertyGraphElementKind::EDGE;
}

std::unique_ptr<AlterPropertyGraphInfo> PEGTransformerFactory::TransformAddLabels(PEGTransformer &transformer,
                                                                             std::vector<PropertyGraphLabel> add_label) {
	auto result = MakeAlter(AlterPropertyGraphAction::ADD_LABELS);
	result->labels = std::move(add_label);
	return result;
}

PropertyGraphLabel PEGTransformerFactory::TransformAddLabel(PEGTransformer &transformer, const Identifier &col_id,
                                                            PropertyGraphLabel element_table_properties) {
	element_table_properties.name = col_id;
	return element_table_properties;
}

std::unique_ptr<AlterPropertyGraphInfo> PEGTransformerFactory::TransformDropLabel(PEGTransformer &transformer,
                                                                             const Identifier &col_id,
                                                                             const std::optional<bool> &drop_behavior) {
	auto result = MakeAlter(AlterPropertyGraphAction::DROP_LABEL);
	result->label = col_id;
	result->cascade = drop_behavior && *drop_behavior;
	return result;
}

std::unique_ptr<AlterPropertyGraphInfo>
PEGTransformerFactory::TransformAlterLabelAddProperties(PEGTransformer &transformer, const Identifier &col_id,
                                                        PropertyGraphLabel property_list) {
	auto result = MakeAlter(AlterPropertyGraphAction::ADD_PROPERTIES);
	result->label = col_id;
	result->properties = std::move(property_list.properties);
	return result;
}

std::unique_ptr<AlterPropertyGraphInfo> PEGTransformerFactory::TransformAlterLabelDropProperties(
    PEGTransformer &transformer, const Identifier &col_id, const std::vector<Identifier> &col_id_1,
    const std::optional<bool> &drop_behavior) {
	auto result = MakeAlter(AlterPropertyGraphAction::DROP_PROPERTIES);
	result->label = col_id;
	result->names = col_id_1;
	result->cascade = drop_behavior && *drop_behavior;
	return result;
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropPropertyGraph(PEGTransformer &transformer,
                                                                            const std::optional<bool> &if_exists,
                                                                            const std::vector<QualifiedName> &qualified_name) {
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::PROPERTY_GRAPH_ENTRY;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	return MakeDropStatement(std::move(info), qualified_name);
}

CatalogType PEGTransformerFactory::TransformCommentPropertyGraph(PEGTransformer &transformer) {
	return CatalogType::PROPERTY_GRAPH_ENTRY;
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformGraphTableRef(PEGTransformer &transformer,
                                                                   const QualifiedName &qualified_name,
                                                                   std::unique_ptr<GraphTableRef> graph_pattern,
                                                                   std::vector<std::unique_ptr<ParsedExpression>> graph_table_columns,
                                                                   const std::optional<TableAlias> &table_alias) {
	graph_pattern->graph_name = qualified_name;
	graph_pattern->columns = std::move(graph_table_columns);
	if (table_alias) {
		graph_pattern->alias = table_alias->name;
		graph_pattern->column_name_alias = table_alias->column_name_alias;
	}
	return std::move(graph_pattern);
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformGraphTableColumns(PEGTransformer &transformer,
                                                  std::vector<PropertyGraphProperty> labeled_expression) {
	std::vector<std::unique_ptr<ParsedExpression>> result;
	result.reserve(labeled_expression.size());
	for (auto &column : labeled_expression) {
		if (!column.name.empty()) {
			column.expression->SetAlias(column.name);
		}
		result.push_back(std::move(column.expression));
	}
	return result;
}

std::unique_ptr<GraphTableRef> PEGTransformerFactory::TransformGraphPattern(PEGTransformer &transformer,
                                                                       std::vector<GraphPathPattern> path_pattern,
                                                                       std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
	auto result = std::make_unique<GraphTableRef>();
	result->path_patterns = std::move(path_pattern);
	if (where_clause) {
		result->where_clause = std::move(*where_clause);
	}
	return result;
}

GraphPathPattern PEGTransformerFactory::TransformPathPattern(PEGTransformer &transformer,
                                                             const std::optional<GraphPathPrefix> &path_search_prefix,
                                                             const std::optional<GraphPathMode> &path_mode_prefix,
                                                             GraphPathPattern path_term) {
	if (path_search_prefix) {
		path_term.search = path_search_prefix->search;
		path_term.search_count = path_search_prefix->count;
	}
	if (path_mode_prefix) {
		path_term.mode = *path_mode_prefix;
	}
	return path_term;
}

GraphPathPrefix PEGTransformerFactory::TransformAllShortestPathSearch(PEGTransformer &transformer) {
	return {.search = GraphPathSearch::ALL_SHORTEST};
}

GraphPathPrefix PEGTransformerFactory::TransformAnyShortestPathSearch(PEGTransformer &transformer) {
	return {.search = GraphPathSearch::ANY_SHORTEST};
}

GraphPathPrefix PEGTransformerFactory::TransformShortestGroupPathSearch(PEGTransformer &transformer,
                                                                        std::unique_ptr<ParsedExpression> number_literal) {
	return {.search = GraphPathSearch::SHORTEST_GROUP, .count = PathCount(number_literal)};
}

GraphPathPrefix PEGTransformerFactory::TransformShortestPathSearch(PEGTransformer &transformer,
                                                                   std::unique_ptr<ParsedExpression> number_literal) {
	return {.search = GraphPathSearch::SHORTEST, .count = PathCount(number_literal)};
}

GraphPathPrefix PEGTransformerFactory::TransformAnyCountPathSearch(PEGTransformer &transformer,
                                                                   std::unique_ptr<ParsedExpression> number_literal) {
	return {.search = GraphPathSearch::ANY, .count = PathCount(number_literal)};
}

GraphPathPrefix PEGTransformerFactory::TransformAnyPathSearch(PEGTransformer &transformer) {
	return {.search = GraphPathSearch::ANY};
}

GraphPathPrefix PEGTransformerFactory::TransformAllPathSearch(PEGTransformer &transformer) {
	return {.search = GraphPathSearch::ALL};
}

GraphPathMode PEGTransformerFactory::TransformWalkPathMode(PEGTransformer &transformer) {
	return GraphPathMode::WALK;
}

GraphPathMode PEGTransformerFactory::TransformTrailPathMode(PEGTransformer &transformer) {
	return GraphPathMode::TRAIL;
}

GraphPathMode PEGTransformerFactory::TransformAcyclicPathMode(PEGTransformer &transformer) {
	return GraphPathMode::ACYCLIC;
}

GraphPathMode PEGTransformerFactory::TransformSimplePathMode(PEGTransformer &transformer) {
	return GraphPathMode::SIMPLE;
}

GraphPathPattern PEGTransformerFactory::TransformPathTerm(PEGTransformer &transformer,
                                                          std::vector<GraphElementPattern> path_factor) {
	return {.elements = std::move(path_factor)};
}

GraphElementPattern PEGTransformerFactory::TransformPathFactor(PEGTransformer &transformer, GraphElementPattern path_primary,
                                                               std::optional<GraphPatternQuantifier> graph_pattern_quantifier) {
	if (graph_pattern_quantifier) {
		if (path_primary.IsQuantified()) {
			throw ParserException("an element pattern takes at most one quantifier");
		}
		path_primary.min_count = graph_pattern_quantifier->min_count;
		path_primary.max_count = graph_pattern_quantifier->max_count;
		path_primary.questioned = graph_pattern_quantifier->questioned;
	}
	return path_primary;
}

GraphElementPattern PEGTransformerFactory::TransformVertexPattern(PEGTransformer &transformer,
                                                                  GraphElementPattern element_pattern_filler) {
	return ElementOfKind(std::move(element_pattern_filler), GraphElementPatternKind::VERTEX);
}

GraphElementPattern PEGTransformerFactory::TransformLeftEdgePattern(PEGTransformer &transformer,
                                                                    GraphElementPattern element_pattern_filler) {
	return ElementOfKind(std::move(element_pattern_filler), GraphElementPatternKind::EDGE_LEFT);
}

GraphElementPattern PEGTransformerFactory::TransformRightEdgePattern(PEGTransformer &transformer,
                                                                     GraphElementPattern element_pattern_filler) {
	return ElementOfKind(std::move(element_pattern_filler), GraphElementPatternKind::EDGE_RIGHT);
}

GraphElementPattern PEGTransformerFactory::TransformAnyEdgePattern(PEGTransformer &transformer,
                                                                   GraphElementPattern element_pattern_filler) {
	return ElementOfKind(std::move(element_pattern_filler), GraphElementPatternKind::EDGE_ANY);
}

GraphElementPattern PEGTransformerFactory::TransformLeftEdgeStarPattern(PEGTransformer &transformer,
                                                                        GraphElementPattern element_pattern_filler) {
	return StarOfKind(std::move(element_pattern_filler), GraphElementPatternKind::EDGE_LEFT);
}

GraphElementPattern PEGTransformerFactory::TransformRightEdgeStarPattern(PEGTransformer &transformer,
                                                                         GraphElementPattern element_pattern_filler) {
	return StarOfKind(std::move(element_pattern_filler), GraphElementPatternKind::EDGE_RIGHT);
}

GraphElementPattern PEGTransformerFactory::TransformAnyEdgeStarPattern(PEGTransformer &transformer,
                                                                       GraphElementPattern element_pattern_filler) {
	return StarOfKind(std::move(element_pattern_filler), GraphElementPatternKind::EDGE_ANY);
}

GraphElementPattern PEGTransformerFactory::TransformLeftEdgeStarAbbreviation(PEGTransformer &transformer) {
	return StarOfKind({}, GraphElementPatternKind::EDGE_LEFT);
}

GraphElementPattern PEGTransformerFactory::TransformRightEdgeStarAbbreviation(PEGTransformer &transformer) {
	return StarOfKind({}, GraphElementPatternKind::EDGE_RIGHT);
}

GraphElementPattern PEGTransformerFactory::TransformAnyEdgeStarAbbreviation(PEGTransformer &transformer) {
	return StarOfKind({}, GraphElementPatternKind::EDGE_ANY);
}

GraphElementPattern PEGTransformerFactory::TransformLeftEdgeAbbreviation(PEGTransformer &transformer) {
	return {.kind = GraphElementPatternKind::EDGE_LEFT};
}

GraphElementPattern PEGTransformerFactory::TransformRightEdgeAbbreviation(PEGTransformer &transformer) {
	return {.kind = GraphElementPatternKind::EDGE_RIGHT};
}

GraphElementPattern PEGTransformerFactory::TransformAnyEdgeAbbreviation(PEGTransformer &transformer) {
	return {.kind = GraphElementPatternKind::EDGE_ANY};
}

GraphElementPattern PEGTransformerFactory::TransformParenthesizedPathPattern(PEGTransformer &transformer,
                                                                             GraphPathPattern path_term,
                                                                             std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
	GraphElementPattern result {.kind = GraphElementPatternKind::NESTED_PATH};
	result.path = std::move(path_term.elements);
	if (where_clause) {
		result.where_clause = std::move(*where_clause);
	}
	return result;
}

GraphElementPattern PEGTransformerFactory::TransformElementPatternFiller(PEGTransformer &transformer,
                                                                         const std::optional<Identifier> &col_id,
                                                                         std::optional<std::vector<Identifier>> is_label_expression,
                                                                         std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
	GraphElementPattern result;
	if (col_id) {
		result.variable = *col_id;
	}
	if (is_label_expression) {
		result.labels = std::move(*is_label_expression);
	}
	if (where_clause) {
		result.where_clause = std::move(*where_clause);
	}
	return result;
}

std::vector<Identifier> PEGTransformerFactory::TransformIsLabelExpression(PEGTransformer &transformer, const Identifier &col_id,
                                                                     const std::optional<std::vector<Identifier>> &label_disjunct) {
	std::vector<Identifier> result {col_id};
	if (label_disjunct) {
		result.insert(result.end(), label_disjunct->begin(), label_disjunct->end());
	}
	return result;
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphQuantifierRange(PEGTransformer &transformer,
                                                                            std::unique_ptr<ParsedExpression> number_literal,
                                                                            std::unique_ptr<ParsedExpression> number_literal_1) {
	return {.min_count = QuantifierBound(number_literal), .max_count = QuantifierBound(number_literal_1)};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphQuantifierLowerBound(PEGTransformer &transformer,
                                                                                 std::unique_ptr<ParsedExpression> number_literal) {
	return {.min_count = QuantifierBound(number_literal)};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphQuantifierUpperBound(PEGTransformer &transformer,
                                                                                 std::unique_ptr<ParsedExpression> number_literal) {
	return {.min_count = 0, .max_count = QuantifierBound(number_literal)};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphStarQuantifier(PEGTransformer &transformer) {
	return {.min_count = 0};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphPlusQuantifier(PEGTransformer &transformer) {
	return {.min_count = 1};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphQuestionQuantifier(PEGTransformer &transformer) {
	return {.min_count = 0, .max_count = 1, .questioned = true};
}

GraphPatternQuantifier PEGTransformerFactory::TransformGraphQuantifierExactBound(PEGTransformer &transformer,
                                                                                 std::unique_ptr<ParsedExpression> number_literal) {
	auto bound = QuantifierBound(number_literal);
	return {.min_count = bound, .max_count = bound};
}

} // namespace duckdb
