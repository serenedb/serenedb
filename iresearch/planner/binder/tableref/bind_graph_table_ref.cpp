#include "iresearch/catalog/catalog_entry/property_graph_catalog_entry.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/bound_ref_wrapper.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/graph_table_resolution.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace duckdb {
namespace {

const std::string &Text(const Identifier &name) {
	return name.GetIdentifierName();
}

bool IsEdge(GraphElementPatternKind kind) {
	return kind == GraphElementPatternKind::EDGE_LEFT || kind == GraphElementPatternKind::EDGE_RIGHT ||
	       kind == GraphElementPatternKind::EDGE_ANY;
}

bool KindMatches(const PropertyGraphElement &element, GraphElementPatternKind kind) {
	return (element.kind == PropertyGraphElementKind::EDGE) == IsEdge(kind);
}

const PropertyGraphLabel *FindLabel(const PropertyGraphElement &element, const Identifier &label) {
	auto found = absl::c_find_if(element.labels, [&](auto &candidate) { return candidate.name == label; });
	return found == element.labels.end() ? nullptr : &*found;
}

const PropertyGraphProperty *FindProperty(const PropertyGraphLabel &label, const Identifier &property) {
	auto found = absl::c_find_if(label.properties, [&](auto &candidate) { return candidate.name == property; });
	return found == label.properties.end() ? nullptr : &*found;
}

std::unique_ptr<ParsedExpression> All(ExpressionType type, std::vector<std::unique_ptr<ParsedExpression>> children) {
	if (children.size() == 1) {
		return std::move(children[0]);
	}
	return std::make_unique<ConjunctionExpression>(type, std::move(children));
}

struct PathFactor {
	GraphElementPatternKind kind = GraphElementPatternKind::VERTEX;
	Identifier variable;
	Identifier alias;
	bool has_labels = false;
	std::vector<Identifier> labels;
	std::vector<std::unique_ptr<ParsedExpression>> where_clauses;
	optional_idx source;
	optional_idx destination;
	std::vector<idx_t> candidates;
};

struct ElementOutput {
	std::string key;
	Identifier name;
	std::unique_ptr<ParsedExpression> expression;
};

struct KeySource {
	idx_t edge = 0;
	optional_ptr<const PropertyGraphEndpoint> endpoint;
};

struct GraphResolutionFailure final : std::exception {
	GraphResolutionFailure(UnresolvedGraphObject object, int code, std::string message)
	    : object(std::move(object)), code(code), message(std::move(message)) {
	}

	UnresolvedGraphObject object;
	int code;
	std::string message;
};

[[noreturn]] void Unresolved(GraphObjectKind kind, const Identifier &name, int code, std::string message) {
	throw GraphResolutionFailure({kind, name}, code, std::move(message));
}

constexpr idx_t ENUMERATE_INTERRUPT_INTERVAL = 1024;

class GraphTablePlanner {
public:
	GraphTablePlanner(ClientContext &context, optional_ptr<Binder> binder, const Identifier &graph_name,
	                  const std::vector<PropertyGraphElement> &elements, GraphTableRef &ref)
	    : context(context), binder(binder), graph_name(graph_name), elements(elements), ref(ref) {
	}

	std::unique_ptr<QueryNode> Plan() {
		CheckPattern();
		NameColumns();
		if (has_subquery) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("subqueries within GRAPH_TABLE reference are not supported"));
		}
		if (binder) {
			CheckColumnFunctions();
		}
		BuildFactors();
		ResolveCandidates();
		std::vector<std::unique_ptr<QueryNode>> paths;
		std::vector<idx_t> path(factors.size());
		Enumerate(paths, path, 0);
		if (paths.empty()) {
			return EmptyQuery();
		}
		if (paths.size() == 1) {
			return std::move(paths[0]);
		}
		auto result = std::make_unique<SetOperationNode>();
		result->setop_type = SetOperationType::UNION;
		result->setop_all = true;
		result->children = std::move(paths);
		return std::move(result);
	}

private:
	bool HasGraphLabel(const Identifier &label) const {
		return absl::c_any_of(elements, [&](auto &element) { return FindLabel(element, label); });
	}

	optional_ptr<const PropertyGraphProperty> GraphProperty(const Identifier &name) const {
		for (auto &element : elements) {
			for (auto &label : element.labels) {
				if (auto property = FindProperty(label, name)) {
					return property;
				}
			}
		}
		return nullptr;
	}

	std::vector<Identifier> GraphLabels() const {
		std::vector<Identifier> labels;
		for (auto &element : elements) {
			for (auto &label : element.labels) {
				if (!absl::c_linear_search(labels, label.name)) {
					labels.push_back(label.name);
				}
			}
		}
		absl::c_sort(labels,
		             [](auto &a, auto &b) { return a.GetIdentifierName() < b.GetIdentifierName(); });
		return labels;
	}

	optional_ptr<const Identifier> PropertyVariable(const ParsedExpression &expression) const {
		if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			return nullptr;
		}
		auto &names = expression.Cast<ColumnRefExpression>().ColumnNames();
		if (names.size() != 2 || !absl::c_linear_search(variables, names[0])) {
			return nullptr;
		}
		return &names[0];
	}

	void CheckReferences(const ParsedExpression &expression, optional_ptr<const GraphElementPattern> local,
	                     bool select_target) {
		switch (expression.GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
			has_subquery = true;
			return;
		case ExpressionClass::POSITIONAL_REFERENCE:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("positional references within GRAPH_TABLE reference are not supported"));
		case ExpressionClass::COLUMN_REF:
			absl::c_copy(expression.Cast<ColumnRefExpression>().ColumnNames(), std::back_inserter(user_names));
			if (auto variable = PropertyVariable(expression)) {
				if (local && (local->variable.empty() || local->variable != *variable)) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("non-local element variable reference is not supported"));
				}
				auto &property = expression.Cast<ColumnRefExpression>().ColumnNames()[1];
				if (!GraphProperty(property)) {
					Unresolved(GraphObjectKind::PROPERTY, property, ERRCODE_SYNTAX_ERROR,
					           absl::StrCat("property \"", Text(property), "\" does not exist"));
				}
			}
			return;
		case ExpressionClass::STAR:
			if (select_target) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("\"*\" is not supported here"));
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("\"*\" not allowed here"));
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    expression, [&](const ParsedExpression &child) { CheckReferences(child, local, select_target); });
	}

	void CheckPattern() {
		if (ref.path_patterns.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("multiple path patterns in one GRAPH_TABLE clause not supported"));
		}
		auto &path = ref.path_patterns[0].elements;
		for (auto &element : path) {
			if (!element.variable.empty() && !absl::c_linear_search(variables, element.variable)) {
				variables.push_back(element.variable);
			}
		}
		optional_ptr<const GraphElementPattern> previous;
		for (auto &element : path) {
			if (element.kind == GraphElementPatternKind::NESTED_PATH) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("unsupported element pattern kind: \"nested path pattern\""));
			}
			if (element.IsEdge()) {
				if (!previous) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("path pattern cannot start with an edge pattern"));
				}
				if (previous->IsEdge()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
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
			for (auto &label : element.labels) {
				if (!HasGraphLabel(label)) {
					Unresolved(GraphObjectKind::LABEL, label, ERRCODE_UNDEFINED_OBJECT,
					           absl::StrCat("label \"", Text(label), "\" does not exist in property graph \"",
					                        Text(graph_name), "\""));
				}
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
		if (ref.where_clause) {
			CheckReferences(*ref.where_clause, nullptr, false);
		}
	}

	static void Link(optional_idx &end, idx_t vertex) {
		if (end.IsValid() && end.GetIndex() != vertex) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
			                ERR_MSG("an edge cannot connect more than two vertices even in a cyclic pattern"));
		}
		end = vertex;
	}

	void BuildFactors() {
		optional_idx previous;
		for (auto &element : ref.path_patterns[0].elements) {
			optional_idx position;
			if (!element.variable.empty()) {
				for (idx_t i = 0; i < factors.size(); ++i) {
					if (factors[i].variable == element.variable) {
						position = i;
						break;
					}
				}
			}
			if (position.IsValid()) {
				auto &factor = factors[position.GetIndex()];
				if (factor.kind != element.kind) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
					                ERR_MSG("element patterns with same variable name \"", Text(element.variable),
					                        "\" but different element pattern types"));
				}
				if (!factor.has_labels) {
					factor.has_labels = !element.labels.empty();
					factor.labels = element.labels;
				} else if (!element.labels.empty() && element.labels != factor.labels) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("element patterns with same variable name \"", Text(element.variable),
					                        "\" but different label expressions are not supported"));
				}
			} else {
				position = factors.size();
				factors.push_back({
				    .kind = element.kind,
				    .variable = element.variable,
				    .has_labels = !element.labels.empty(),
				    .labels = element.labels,
				});
			}
			auto &factor = factors[position.GetIndex()];
			if (element.where_clause) {
				factor.where_clauses.push_back(element.where_clause->Copy());
			}
			if (previous.IsValid()) {
				auto &before = factors[previous.GetIndex()];
				if (before.kind == GraphElementPatternKind::EDGE_RIGHT || before.kind == GraphElementPatternKind::EDGE_ANY) {
					Link(before.destination, position.GetIndex());
				} else if (before.kind == GraphElementPatternKind::EDGE_LEFT) {
					Link(before.source, position.GetIndex());
				}
				if (factor.kind == GraphElementPatternKind::EDGE_RIGHT || factor.kind == GraphElementPatternKind::EDGE_ANY) {
					Link(factor.source, previous.GetIndex());
				} else if (factor.kind == GraphElementPatternKind::EDGE_LEFT) {
					Link(factor.destination, previous.GetIndex());
				}
			}
			previous = position;
		}
		for (auto &factor : factors) {
			factor.alias = Fresh();
		}
	}

	Identifier Fresh() {
		Identifier name;
		do {
			name = Identifier(absl::StrCat("#", ++generated));
		} while (absl::c_linear_search(user_names, name));
		return name;
	}

	Identifier Output(std::vector<ElementOutput> &list, std::string key, const ParsedExpression &expression) {
		auto found = absl::c_find_if(list, [&](auto &existing) { return existing.key == key; });
		if (found != list.end()) {
			return found->name;
		}
		auto name = Fresh();
		list.push_back({std::move(key), name, expression.Copy()});
		return name;
	}

	void ResolveCandidates() {
		for (auto &factor : factors) {
			auto labels = factor.has_labels ? factor.labels : GraphLabels();
			std::vector<idx_t> seen;
			std::vector<Identifier> resolved;
			for (auto &label : labels) {
				bool found = false;
				for (idx_t i = 0; i < elements.size(); ++i) {
					if (!FindLabel(elements[i], label)) {
						continue;
					}
					if (!absl::c_linear_search(seen, i)) {
						seen.push_back(i);
						if (KindMatches(elements[i], factor.kind)) {
							factor.candidates.push_back(i);
							found = true;
						}
					} else if (absl::c_linear_search(factor.candidates, i)) {
						found = true;
					}
				}
				if (found) {
					resolved.push_back(label);
				} else if (factor.has_labels) {
					Unresolved(GraphObjectKind::LABEL, label, ERRCODE_UNDEFINED_OBJECT,
					           absl::StrCat("no property graph element of type \"", IsEdge(factor.kind) ? "edge" : "vertex",
					                        "\" has label \"", Text(label), "\" associated with it in property graph \"",
					                        Text(graph_name), "\""));
				}
			}
			factor.labels = std::move(resolved);
		}
	}

	void NameColumns() {
		for (auto &column : ref.columns) {
			CheckReferences(*column, nullptr, true);
			if (!column->GetAlias().empty()) {
				names.push_back(column->GetAlias());
				continue;
			}
			if (!PropertyVariable(*column)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("complex graph table column must specify an explicit column name"));
			}
			names.push_back(column->Cast<ColumnRefExpression>().ColumnNames()[1]);
		}
	}

	void CheckColumnFunctions() {
		ExpressionBinder probe(*binder, context);
		std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> aggregates;
		bool window = false;
		bool set_returning = false;
		for (auto &column : ref.columns) {
			probe.FindAggregateExprs(column, aggregates);
			window |= column->IsWindow();
			set_returning |= probe.HasSetReturningFunction(*column);
		}
		if (!aggregates.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("aggregate functions in GRAPH_TABLE COLUMNS are not supported"));
		}
		if (window) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("window functions in GRAPH_TABLE COLUMNS are not supported"));
		}
		if (set_returning) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("set-returning functions in GRAPH_TABLE COLUMNS are not supported"));
		}
	}

	idx_t FactorOf(const Identifier &variable) const {
		auto found = absl::c_find_if(factors, [&](const PathFactor &factor) { return factor.variable == variable; });
		D_ASSERT(found != factors.end());
		return found - factors.begin();
	}

	optional_ptr<const PropertyGraphProperty> ElementProperty(const PropertyGraphElement &element,
	                                                          const Identifier &name) const {
		for (auto &label : element.labels) {
			if (auto property = FindProperty(label, name)) {
				return property;
			}
		}
		return nullptr;
	}

	bool LabelHasProperty(const Identifier &label, const Identifier &name) const {
		return absl::c_any_of(elements, [&](const PropertyGraphElement &element) {
			auto element_label = FindLabel(element, label);
			return element_label && FindProperty(*element_label, name);
		});
	}

	std::unique_ptr<ParsedExpression> PropertyReference(idx_t position, const std::vector<idx_t> &path,
	                                               std::vector<std::vector<ElementOutput>> &outputs, const Identifier &variable,
	                                               const Identifier &name) {
		auto &factor = factors[position];
		auto &element = elements[path[position]];
		optional_ptr<const PropertyGraphProperty> property;
		bool associated = false;
		for (auto &label : factor.labels) {
			if (auto element_label = FindLabel(element, label)) {
				if (auto found = FindProperty(*element_label, name)) {
					property = found;
				}
			} else if (LabelHasProperty(label, name)) {
				associated = true;
			}
		}
		if (!property && associated) {
			property = ElementProperty(element, name);
			if (!property) {
				return std::make_unique<CastExpression>(GraphProperty(name)->type, ConstantExpression::Null());
			}
		}
		if (!property) {
			Unresolved(GraphObjectKind::PROPERTY, name, ERRCODE_UNDEFINED_OBJECT,
			           absl::StrCat("property \"", Text(name), "\" for element variable \"", Text(variable),
			                        "\" not found"));
		}
		if (property->expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = property->expression->Cast<ColumnRefExpression>();
			if (!column.IsQualified()) {
				return KeyReference(position, outputs, column.GetColumnName());
			}
		}
		auto output = Output(outputs[position], absl::StrCat("p:", Text(name)), *property->expression);
		return std::make_unique<ColumnRefExpression>(output, factor.alias);
	}

	void ReplaceProperties(std::unique_ptr<ParsedExpression> &expression, const std::vector<idx_t> &path,
	                       std::vector<std::vector<ElementOutput>> &outputs) {
		if (auto variable = PropertyVariable(*expression)) {
			auto name = expression->Cast<ColumnRefExpression>().ColumnNames()[1];
			auto variable_name = *variable;
			auto alias = expression->GetAlias();
			expression = PropertyReference(FactorOf(variable_name), path, outputs, variable_name, name);
			expression->SetAlias(alias);
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    *expression, [&](std::unique_ptr<ParsedExpression> &child) { ReplaceProperties(child, path, outputs); });
	}

	std::unique_ptr<ParsedExpression> KeyReference(idx_t position, std::vector<std::vector<ElementOutput>> &outputs,
	                                          const Identifier &column) {
		if (auto &source = key_sources[position]; source.endpoint) {
			auto &references = source.endpoint->references;
			auto found = absl::c_find(references, column);
			D_ASSERT(found != references.end());
			return KeyReference(source.edge, outputs, source.endpoint->key[found - references.begin()]);
		}
		auto output = Output(outputs[position], absl::StrCat("k:", Text(column)), ColumnRefExpression(column));
		return std::make_unique<ColumnRefExpression>(output, factors[position].alias);
	}

	std::unique_ptr<ParsedExpression> EndpointCondition(idx_t edge, const PropertyGraphEndpoint &endpoint, idx_t vertex,
	                                               std::vector<std::vector<ElementOutput>> &outputs) {
		auto &source = key_sources[vertex];
		const auto promised = source.endpoint == &endpoint && source.edge == edge;
		std::vector<std::unique_ptr<ParsedExpression>> conditions;
		for (idx_t i = 0; i < endpoint.key.size(); ++i) {
			auto key = KeyReference(edge, outputs, endpoint.key[i]);
			if (promised) {
				conditions.push_back(std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, std::move(key)));
				continue;
			}
			conditions.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
			                                                     KeyReference(vertex, outputs, endpoint.references[i]),
			                                                     std::move(key)));
		}
		return All(ExpressionType::CONJUNCTION_AND, std::move(conditions));
	}

	optional_ptr<const PropertyGraphEndpoint> EndpointOf(const std::vector<idx_t> &path, idx_t edge, idx_t vertex) const {
		auto &factor = factors[edge];
		auto orientation = Orient(path, edge);
		if (orientation.forward == orientation.reverse) {
			return nullptr;
		}
		auto &element = elements[path[edge]];
		const auto at_source = factor.source.GetIndex() == vertex;
		return at_source == orientation.forward ? &element.source : &element.destination;
	}

	void ChooseKeySources(const std::vector<idx_t> &path, const std::vector<std::vector<ElementOutput>> &outputs) {
		for (idx_t vertex = 0; vertex < factors.size(); ++vertex) {
			if (IsEdge(factors[vertex].kind)) {
				continue;
			}
			KeySource chosen;
			for (idx_t edge = 0; edge < factors.size(); ++edge) {
				if (!IsEdge(factors[edge].kind) || (factors[edge].source.GetIndex() != vertex &&
				                                    factors[edge].destination.GetIndex() != vertex)) {
					continue;
				}
				auto endpoint = EndpointOf(path, edge, vertex);
				if (!endpoint || !endpoint->same_types) {
					chosen.endpoint = nullptr;
					break;
				}
				if (!chosen.endpoint) {
					chosen = {edge, endpoint};
				}
			}
			if (!chosen.endpoint) {
				continue;
			}
			const auto covered = absl::c_all_of(outputs[vertex], [&](const ElementOutput &output) {
				return output.key.starts_with("k:") &&
				       absl::c_any_of(chosen.endpoint->references, [&](const Identifier &column) {
					       return output.key.compare(2, std::string::npos, Text(column)) == 0;
				       });
			});
			if (covered) {
				key_sources[vertex] = chosen;
			}
		}
	}

	std::unique_ptr<TableRef> ElementRef(idx_t position, const PropertyGraphElement &element,
	                                std::vector<ElementOutput> &outputs) {
		auto node = std::make_unique<SelectNode>();
		for (auto &output : outputs) {
			output.expression->SetAlias(output.name);
			node->select_list.push_back(std::move(output.expression));
		}
		if (node->select_list.empty()) {
			node->select_list.push_back(ConstantExpression::Boolean(true));
			node->select_list.back()->SetAlias(Fresh());
		}
		auto table = std::make_unique<BaseTableRef>();
		table->SetQualifiedName(element.table);
		node->from_table = std::move(table);
		auto statement = std::make_unique<SelectStatement>();
		statement->node = std::move(node);
		auto subquery = std::make_unique<SubqueryRef>(std::move(statement), factors[position].alias);
		if (!binder) {
			return std::move(subquery);
		}
		auto element_binder = Binder::CreateBinder(context, binder);
		element_binder->BindStoredDefinition();
		if (!binder->ActsAs().IsSystem()) {
			element_binder->acting.privileges = binder->acting.current_user;
		}
		auto bound = element_binder->Bind(static_cast<TableRef &>(*subquery));
		for (auto &binding : element_binder->bind_context.GetBindingsList()) {
			binding->SetHidden();
		}
		return std::make_unique<BoundRefWrapper>(std::move(bound), std::move(element_binder));
	}

	std::unique_ptr<QueryNode> PathQuery(const std::vector<idx_t> &path) {
		key_sources.assign(factors.size(), {});
		std::vector<std::vector<ElementOutput>> needed(factors.size());
		auto generated_before = generated;
		BuildPath(path, needed);
		generated = generated_before;
		ChooseKeySources(path, needed);
		std::vector<std::vector<ElementOutput>> outputs(factors.size());
		auto node = BuildPath(path, outputs);
		std::unique_ptr<TableRef> from;
		for (idx_t i = 0; i < factors.size(); ++i) {
			auto element = ElementRef(i, elements[path[i]], outputs[i]);
			if (key_sources[i].endpoint) {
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
		return std::move(node);
	}

	std::unique_ptr<SelectNode> BuildPath(const std::vector<idx_t> &path, std::vector<std::vector<ElementOutput>> &outputs) {
		std::vector<std::unique_ptr<ParsedExpression>> conditions;
		for (idx_t i = 0; i < factors.size(); ++i) {
			auto &factor = factors[i];
			if (IsEdge(factor.kind)) {
				auto &edge = elements[path[i]];
				auto source = factor.source.GetIndex();
				auto destination = factor.destination.GetIndex();
				auto orientation = Orient(path, i);
				std::unique_ptr<ParsedExpression> condition;
				if (orientation.forward) {
					std::vector<std::unique_ptr<ParsedExpression>> both;
					both.push_back(EndpointCondition(i, edge.source, source, outputs));
					both.push_back(EndpointCondition(i, edge.destination, destination, outputs));
					condition = All(ExpressionType::CONJUNCTION_AND, std::move(both));
				}
				if (orientation.reverse) {
					std::vector<std::unique_ptr<ParsedExpression>> both;
					both.push_back(EndpointCondition(i, edge.source, destination, outputs));
					both.push_back(EndpointCondition(i, edge.destination, source, outputs));
					auto reverse = All(ExpressionType::CONJUNCTION_AND, std::move(both));
					if (condition) {
						std::vector<std::unique_ptr<ParsedExpression>> either;
						either.push_back(std::move(condition));
						either.push_back(std::move(reverse));
						condition = All(ExpressionType::CONJUNCTION_OR, std::move(either));
					} else {
						condition = std::move(reverse);
					}
				}
				D_ASSERT(condition);
				conditions.push_back(std::move(condition));
			}
			for (auto &where : factor.where_clauses) {
				auto copy = where->Copy();
				ReplaceProperties(copy, path, outputs);
				conditions.push_back(std::move(copy));
			}
		}
		if (ref.where_clause) {
			auto copy = ref.where_clause->Copy();
			ReplaceProperties(copy, path, outputs);
			conditions.push_back(std::move(copy));
		}
		auto node = std::make_unique<SelectNode>();
		for (idx_t i = 0; i < ref.columns.size(); ++i) {
			auto column = ref.columns[i]->Copy();
			ReplaceProperties(column, path, outputs);
			column->SetAlias(names[i]);
			node->select_list.push_back(std::move(column));
		}
		if (!conditions.empty()) {
			node->where_clause = All(ExpressionType::CONJUNCTION_AND, std::move(conditions));
		}
		return node;
	}

	struct Orientation {
		bool forward;
		bool reverse;
	};

	Orientation Orient(const std::vector<idx_t> &path, idx_t position) const {
		auto &factor = factors[position];
		auto &edge = elements[path[position]];
		auto &source = elements[path[factor.source.GetIndex()]].alias;
		auto &destination = elements[path[factor.destination.GetIndex()]].alias;
		return {
		    .forward = source == edge.source.vertex && destination == edge.destination.vertex,
		    .reverse = factor.kind == GraphElementPatternKind::EDGE_ANY && destination == edge.source.vertex &&
		               source == edge.destination.vertex,
		};
	}

	bool Connects(const std::vector<idx_t> &path, idx_t position) const {
		auto orientation = Orient(path, position);
		return orientation.forward || orientation.reverse;
	}

	bool ConnectsChosen(const std::vector<idx_t> &path, idx_t position) const {
		for (idx_t i = 0; i <= position; ++i) {
			auto &factor = factors[i];
			if (!IsEdge(factor.kind)) {
				continue;
			}
			auto source = factor.source.GetIndex();
			auto destination = factor.destination.GetIndex();
			if (source > position || destination > position ||
			    (i != position && source != position && destination != position)) {
				continue;
			}
			if (!Connects(path, i)) {
				return false;
			}
		}
		return true;
	}

	void Enumerate(std::vector<std::unique_ptr<QueryNode>> &paths, std::vector<idx_t> &path, idx_t position) {
		if (++enumerated % ENUMERATE_INTERRUPT_INTERVAL == 0) {
			context.InterruptCheck();
		}
		if (position == factors.size()) {
			paths.push_back(PathQuery(path));
			return;
		}
		for (auto candidate : factors[position].candidates) {
			path[position] = candidate;
			if (ConnectsChosen(path, position)) {
				Enumerate(paths, path, position + 1);
			}
		}
	}

	void NullProperties(std::unique_ptr<ParsedExpression> &expression) {
		if (PropertyVariable(*expression)) {
			auto &name = expression->Cast<ColumnRefExpression>().ColumnNames()[1];
			auto alias = expression->GetAlias();
			expression = std::make_unique<CastExpression>(GraphProperty(name)->type, ConstantExpression::Null());
			expression->SetAlias(alias);
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    *expression, [&](std::unique_ptr<ParsedExpression> &child) { NullProperties(child); });
	}

	std::unique_ptr<QueryNode> EmptyQuery() {
		auto node = std::make_unique<SelectNode>();
		for (idx_t i = 0; i < ref.columns.size(); ++i) {
			auto column = ref.columns[i]->Copy();
			NullProperties(column);
			column->SetAlias(names[i]);
			node->select_list.push_back(std::move(column));
		}
		node->from_table = std::make_unique<EmptyTableRef>();
		node->where_clause = ConstantExpression::Boolean(false);
		return std::move(node);
	}

	ClientContext &context;
	optional_ptr<Binder> binder;
	const Identifier &graph_name;
	const std::vector<PropertyGraphElement> &elements;
	GraphTableRef &ref;
	std::vector<Identifier> variables;
	std::vector<Identifier> user_names;
	std::vector<PathFactor> factors;
	std::vector<KeySource> key_sources;
	std::vector<Identifier> names;
	bool has_subquery = false;
	idx_t enumerated = 0;
	idx_t generated = 0;
};

} // namespace

std::optional<UnresolvedGraphObject> FindUnresolvedGraphObject(ClientContext &context, GraphTableRef &ref,
                                                               const Identifier &graph,
                                                               const std::vector<PropertyGraphElement> &elements) {
	try {
		GraphTablePlanner(context, nullptr, graph, elements, ref).Plan();
	} catch (const GraphResolutionFailure &failure) {
		return failure.object;
	}
	return std::nullopt;
}

BoundStatement Binder::Bind(GraphTableRef &ref) {
	const EntryLookupInfo lookup(CatalogType::PROPERTY_GRAPH_ENTRY, ref.graph_name,
	                             QueryErrorContext(ref.query_location));
	auto entry = entry_retriever.GetEntry(AclMode::Select, lookup, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		if (entry_retriever.GetEntry(AclMode::NoRights, EntryLookupInfo(CatalogType::TABLE_ENTRY, ref.graph_name),
		                             OnEntryNotFound::RETURN_NULL)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
			                ERR_MSG("\"", Text(ref.graph_name.Name()), "\" is not a property graph"));
		}
		entry = entry_retriever.GetEntry(AclMode::NoRights, lookup, OnEntryNotFound::THROW_EXCEPTION);
	}
	auto &graph = entry->Cast<PropertyGraphCatalogEntry>();
	auto statement = std::make_unique<SelectStatement>();
	try {
		statement->node = GraphTablePlanner(context, this, graph.name, graph.Elements(), ref).Plan();
	} catch (const GraphResolutionFailure &failure) {
		THROW_SQL_ERROR(ERR_CODE(failure.code), ERR_MSG(failure.message));
	}
	SubqueryRef subquery(std::move(statement), ref.alias.empty() ? Identifier("graph_table") : ref.alias);
	subquery.column_name_alias = ref.column_name_alias;
	return Bind(subquery);
}

} // namespace duckdb
