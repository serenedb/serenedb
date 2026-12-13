#include "iresearch/catalog/catalog_entry/property_graph_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/parsed_data/alter_property_graph_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct ElementTable {
	std::reference_wrapper<CatalogEntry> entry;
	std::vector<Identifier> columns;
	std::vector<LogicalType> types;
};

const std::string &Text(const Identifier &name) {
	return name.GetIdentifierName();
}

std::string_view KindWithArticle(PropertyGraphElementKind kind) {
	return kind == PropertyGraphElementKind::VERTEX ? "a vertex" : "an edge";
}

optional_idx FindVertex(const std::vector<PropertyGraphElement> &elements, idx_t count, const Identifier &alias) {
	for (idx_t i = 0; i < count; ++i) {
		if (elements[i].kind == PropertyGraphElementKind::VERTEX && elements[i].alias == alias) {
			return i;
		}
	}
	return optional_idx();
}

std::unique_ptr<SelectStatement> SelectFrom(const QualifiedName &table, std::vector<std::unique_ptr<ParsedExpression>> select_list) {
	auto node = std::make_unique<SelectNode>();
	node->select_list = std::move(select_list);
	auto from = std::make_unique<BaseTableRef>();
	from->SetQualifiedName(table);
	node->from_table = std::move(from);
	auto statement = std::make_unique<SelectStatement>();
	statement->node = std::move(node);
	return statement;
}

void CheckPropertyExpression(const ParsedExpression &expression) {
	const auto kind = expression.GetExpressionClass();
	if (kind == ExpressionClass::SUBQUERY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("cannot use subquery in property definition expression"));
	}
	if (kind == ExpressionClass::WINDOW) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR),
		                ERR_MSG("window functions are not allowed in property definition expressions"));
	}
	ParsedExpressionIterator::EnumerateChildren(expression,
	                                            [](const ParsedExpression &child) { CheckPropertyExpression(child); });
}

optional_idx FindColumn(const ElementTable &table, const Identifier &name) {
	auto found = absl::c_find(table.columns, name);
	if (found == table.columns.end()) {
		return optional_idx();
	}
	return NumericCast<idx_t>(found - table.columns.begin());
}

idx_t RequireColumn(const ElementTable &table, const Identifier &name) {
	auto index = FindColumn(table, name);
	if (!index.IsValid()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN), ERR_MSG("column \"", Text(name), "\" of relation \"",
		                                                            Text(table.entry.get().name), "\" does not exist"));
	}
	return index.GetIndex();
}

std::vector<Identifier> ResolveColumns(const ElementTable &table, const std::vector<Identifier> &names) {
	std::vector<Identifier> result;
	std::vector<idx_t> seen;
	for (auto &name : names) {
		auto index = RequireColumn(table, name);
		if (absl::c_linear_search(seen, index)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
			                ERR_MSG("graph key columns list must not contain duplicates"));
		}
		seen.push_back(index);
		result.push_back(table.columns[index]);
	}
	return result;
}

std::vector<Identifier> PrimaryKey(const CatalogEntry &entry) {
	if (entry.type != CatalogType::TABLE_ENTRY) {
		return {};
	}
	auto &table = entry.Cast<TableCatalogEntry>();
	auto constraint = table.GetPrimaryKey();
	if (!constraint) {
		return {};
	}
	auto &unique = constraint->Cast<UniqueConstraint>();
	if (unique.HasIndex()) {
		return {table.GetColumn(unique.GetIndex()).Name()};
	}
	return unique.GetColumnNames();
}

class GraphDefinitionBinder {
public:
	GraphDefinitionBinder(Binder &binder, ClientContext &context) : binder(binder), context(context) {
	}

	ElementTable Describe(CatalogEntry &entry, const QualifiedName &table) {
		std::vector<std::unique_ptr<ParsedExpression>> star;
		star.push_back(std::make_unique<StarExpression>());
		auto bound = BindSelect(table, std::move(star));
		return {.entry = entry, .columns = std::move(bound.names), .types = std::move(bound.types)};
	}

	ElementTable DescribeStored(const PropertyGraphElement &element) {
		auto &entry = Catalog::GetEntry(NoCheck, context, EntryLookupInfo(CatalogType::TABLE_ENTRY, element.table));
		return Describe(entry, element.table);
	}

	void ResolveKey(PropertyGraphElement &element, const ElementTable &table) {
		if (!element.key.empty()) {
			element.key = ResolveColumns(table, element.key);
			return;
		}
		element.key = PrimaryKey(table.entry);
		if (element.key.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
			                ERR_MSG("no key specified and no suitable primary key exists for definition of element \"",
			                        Text(element.alias), "\""));
		}
	}

	void ResolveEndpoint(const PropertyGraphElement &edge, const ElementTable &edge_table, PropertyGraphEndpoint &endpoint,
	                     std::string_view type, const ElementTable &vertex_table) {
		if (!endpoint.key.empty()) {
			if (endpoint.key.size() != endpoint.references.size()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
				                ERR_MSG("mismatching number of columns in ", type, " vertex definition of edge \"",
				                        Text(edge.alias), "\""));
			}
			endpoint.key = ResolveColumns(edge_table, endpoint.key);
			endpoint.references = ResolveColumns(vertex_table, endpoint.references);
		} else {
			InferEndpoint(edge, edge_table, endpoint, type, vertex_table);
		}
		endpoint.same_types = true;
		for (size_t i = 0; i < endpoint.key.size(); ++i) {
			auto &key_type = edge_table.types[RequireColumn(edge_table, endpoint.key[i])];
			auto &ref_type = vertex_table.types[RequireColumn(vertex_table, endpoint.references[i])];
			if (key_type == ref_type) {
				continue;
			}
			endpoint.same_types = false;
			if (CastFunctionSet::ImplicitCastCost(context, key_type, ref_type) < 0 &&
			    CastFunctionSet::ImplicitCastCost(context, ref_type, key_type) < 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("no equality operator exists for ", type, " key comparison of edge \"",
				                        Text(edge.alias), "\""));
			}
		}
	}

	void ResolveLabels(PropertyGraphElement &element, ElementTable &table) {
		std::vector<Identifier> names;
		for (auto &label : element.labels) {
			if (label.name.empty()) {
				label.name = element.alias;
			}
			if (absl::c_linear_search(names, label.name)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
				                ERR_MSG("label \"", Text(label.name), "\" already exists"));
			}
			names.push_back(label.name);
			ExpandProperties(label, table);
		}
		TypeProperties(element, table);
	}

	void ExpandProperties(PropertyGraphLabel &label, const ElementTable &table) {
		if (label.all_columns) {
			label.all_columns = false;
			label.properties.clear();
			for (auto &column : table.columns) {
				label.properties.push_back({.name = column, .expression = std::make_unique<ColumnRefExpression>(column)});
			}
			return;
		}
		std::vector<Identifier> names;
		for (auto &property : label.properties) {
			if (property.name.empty()) {
				if (property.expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("property name required"));
				}
				property.name = property.expression->Cast<ColumnRefExpression>().GetColumnName();
			}
			if (absl::c_linear_search(names, property.name)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
				                ERR_MSG("property \"", Text(property.name), "\" specified more than once"));
			}
			names.push_back(property.name);
		}
	}

	void TypeProperties(PropertyGraphElement &element, const ElementTable &table) {
		ExpressionBinder probe(binder, context);
		std::vector<std::reference_wrapper<PropertyGraphProperty>> properties;
		std::vector<std::unique_ptr<ParsedExpression>> select_list;
		for (auto &label : element.labels) {
			for (auto &property : label.properties) {
				CheckPropertyExpression(*property.expression);
				std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> aggregates;
				probe.FindAggregateExprs(property.expression, aggregates);
				if (!aggregates.empty()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_GROUPING_ERROR),
					                ERR_MSG("aggregate functions are not allowed in property definition expressions"));
				}
				if (probe.HasSetReturningFunction(*property.expression)) {
					THROW_SQL_ERROR(
					    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					    ERR_MSG("set-returning functions are not allowed in property definition expressions"));
				}
				Unqualify(*property.expression, table);
				properties.push_back(property);
				select_list.push_back(property.expression->Copy());
			}
		}
		if (select_list.empty()) {
			return;
		}
		auto bound = BindSelect(element.table, std::move(select_list));
		for (size_t i = 0; i < properties.size(); ++i) {
			properties[i].get().type = bound.types[i];
		}
	}

	static void Unqualify(ParsedExpression &expression, const ElementTable &table) {
		auto &entry = table.entry.get();
		ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
		    expression, [&](ColumnRefExpression &reference) {
			    auto &names = reference.ColumnNamesMutable();
			    idx_t prefix = 0;
			    if (names.size() > 2 && names[0] == entry.ParentSchemaName() && names[1] == entry.name &&
			        FindColumn(table, names[2]).IsValid()) {
				    prefix = 2;
			    } else if (names.size() > 1 && names[0] == entry.name && FindColumn(table, names[1]).IsValid()) {
				    prefix = 1;
			    }
			    names.erase(names.begin(), names.begin() + NumericCast<int64_t>(prefix));
			    if (names.back() == entry.name && !FindColumn(table, names[0]).IsValid() &&
			        (names.size() == 1 || (names.size() == 2 && names[0] == entry.ParentSchemaName()))) {
				    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                    ERR_MSG("whole-row reference to table \"", Text(entry.name),
				                            "\" is not supported in property definition expressions"));
			    }
		    });
	}

	LogicalDependencyList Dependencies(const std::vector<ElementTable> &tables) {
		for (auto &table : tables) {
			dependencies.AddDependency(table.entry);
		}
		return std::move(dependencies);
	}

private:
	BoundStatement BindSelect(const QualifiedName &table, std::vector<std::unique_ptr<ParsedExpression>> select_list) {
		auto statement = SelectFrom(table, std::move(select_list));
		auto child = Binder::CreateBinder(context, &binder);
		child->SetCatalogLookupCallback([this](CatalogEntry &entry) { dependencies.AddDependency(entry); });
		return child->Bind(static_cast<SQLStatement &>(*statement));
	}

	void InferEndpoint(const PropertyGraphElement &edge, const ElementTable &edge_table, PropertyGraphEndpoint &endpoint,
	                   std::string_view type, const ElementTable &vertex_table) {
		optional_ptr<const ForeignKeyConstraint> found;
		if (edge_table.entry.get().type == CatalogType::TABLE_ENTRY) {
			auto &vertex = vertex_table.entry.get();
			for (auto &constraint : edge_table.entry.get().Cast<TableCatalogEntry>().GetConstraints()) {
				if (constraint->type != ConstraintType::FOREIGN_KEY) {
					continue;
				}
				auto &foreign_key = constraint->Cast<ForeignKeyConstraint>();
				const bool references =
				    foreign_key.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE
				        ? &vertex == &edge_table.entry.get()
				        : foreign_key.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE &&
				              foreign_key.info.table == vertex.name &&
				              foreign_key.info.schema == vertex.ParentSchema(context).name;
				if (!references) {
					continue;
				}
				if (found) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
					                ERR_MSG("more than one suitable foreign key exists for ", type, " key of edge \"",
					                        Text(edge.alias), "\""));
				}
				found = &foreign_key;
			}
		}
		if (!found) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("no ", type, " key specified and no suitable foreign key exists for definition of edge \"",
			                        Text(edge.alias), "\""));
		}
		endpoint.key = found->fk_columns;
		endpoint.references = found->pk_columns;
	}

	Binder &binder;
	ClientContext &context;
	LogicalDependencyList dependencies;
};

bool HasProperty(std::span<const PropertyGraphElement> elements, const Identifier &name) {
	return absl::c_any_of(elements, [&](auto &element) {
		return absl::c_any_of(element.labels, [&](auto &label) {
			return absl::c_any_of(label.properties, [&](auto &property) { return property.name == name; });
		});
	});
}

void ValidateGraph(std::span<const PropertyGraphElement> previous, const std::vector<PropertyGraphElement> &elements) {
	std::vector<std::pair<Identifier, LogicalType>> types;
	for (auto &element : previous) {
		for (auto &label : element.labels) {
			for (auto &property : label.properties) {
				if (absl::c_none_of(types, [&](auto &known) { return known.first == property.name; })) {
					types.emplace_back(property.name, property.type);
				}
			}
		}
	}
	for (auto &element : elements) {
		for (auto &label : element.labels) {
			for (auto &property : label.properties) {
				auto found = absl::c_find_if(types, [&](auto &known) { return known.first == property.name; });
				if (found == types.end()) {
					types.emplace_back(property.name, property.type);
				} else if (found->second != property.type) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
					                ERR_MSG("property \"", Text(property.name), "\" data type mismatch: ",
					                        found->second.ToString(), " vs. ", property.type.ToString()),
					                ERR_DETAIL("In a property graph, a property of the same name has to have the same "
					                           "data type in each label."));
				}
			}
		}
	}
	for (auto &element : elements) {
		std::vector<std::reference_wrapper<const PropertyGraphProperty>> seen;
		for (auto &label : element.labels) {
			for (auto &property : label.properties) {
				auto found = absl::c_find_if(seen, [&](auto &known) { return known.get().name == property.name; });
				if (found == seen.end()) {
					seen.push_back(property);
					continue;
				}
				if (found->get().expression->Equals(*property.expression)) {
					continue;
				}
				auto first = found->get().expression->ToString();
				auto second = property.expression->ToString();
				if (second < first) {
					std::swap(first, second);
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("element \"", Text(element.alias), "\" property \"", Text(property.name),
				                        "\" expression mismatch: ", first, " vs. ", second),
				                ERR_DETAIL("In a property graph element, a property of the same name has to have the "
				                           "same expression in each label."));
			}
		}
	}
	std::vector<std::pair<Identifier, std::vector<Identifier>>> labels;
	for (auto &element : elements) {
		for (auto &label : element.labels) {
			std::vector<Identifier> names;
			for (auto &property : label.properties) {
				names.push_back(property.name);
			}
			absl::c_sort(names);
			auto found = absl::c_find_if(labels, [&](auto &known) { return known.first == label.name; });
			if (found == labels.end()) {
				labels.emplace_back(label.name, std::move(names));
				continue;
			}
			if (found->second.size() != names.size()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
				                ERR_MSG("mismatching number of properties in definition of label \"", Text(label.name),
				                        "\""));
			}
			if (found->second != names) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
				                ERR_MSG("mismatching property names in definition of label \"", Text(label.name), "\""));
			}
		}
	}
}

optional_ptr<PropertyGraphElement> FindElement(std::vector<PropertyGraphElement> &elements, const Identifier &alias) {
	auto found = absl::c_find_if(elements, [&](auto &element) { return element.alias == alias; });
	return found == elements.end() ? nullptr : &*found;
}

PropertyGraphElement &RequireElement(std::vector<PropertyGraphElement> &elements, const Identifier &graph,
                                     const Identifier &alias, PropertyGraphElementKind kind) {
	auto element = FindElement(elements, alias);
	if (!element) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("property graph \"", Text(graph),
		                                                            "\" has no element with alias \"", Text(alias), "\""));
	}
	if (element->kind != kind) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG("element \"", Text(alias), "\" of property graph \"", Text(graph), "\" is not ",
		                        KindWithArticle(kind)));
	}
	return *element;
}

PropertyGraphLabel &RequireLabel(PropertyGraphElement &element, const Identifier &graph, const Identifier &label) {
	auto found = absl::c_find_if(element.labels, [&](auto &candidate) { return candidate.name == label; });
	if (found == element.labels.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("property graph \"", Text(graph), "\" element \"", Text(element.alias),
		                        "\" has no label \"", Text(label), "\""));
	}
	return *found;
}

void DropElements(std::vector<PropertyGraphElement> &elements, const AlterPropertyGraphInfo &info, const Identifier &graph,
                  ClientContext &context) {
	std::vector<Identifier> dropped;
	for (auto &alias : info.names) {
		RequireElement(elements, graph, alias, info.element_kind);
		dropped.push_back(alias);
	}
	if (info.element_kind == PropertyGraphElementKind::VERTEX) {
		for (auto &element : elements) {
			if (element.kind != PropertyGraphElementKind::EDGE) {
				continue;
			}
			for (auto *vertex : {&element.source.vertex, &element.destination.vertex}) {
				if (!absl::c_linear_search(dropped, *vertex)) {
					continue;
				}
				if (!info.cascade) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
					                ERR_MSG("cannot drop vertex ", Text(*vertex), " of property graph ", Text(graph),
					                        " because other objects depend on it"),
					                ERR_DETAIL("edge ", Text(element.alias), " of property graph ", Text(graph),
					                           " depends on vertex ", Text(*vertex)),
					                ERR_HINT("Use DROP ... CASCADE to drop the dependent objects too."));
				}
				context.WarnUser(absl::StrCat("drop cascades to edge ", Text(element.alias), " of property graph ",
				                              Text(graph)));
				dropped.push_back(element.alias);
				break;
			}
		}
	}
	std::erase_if(elements, [&](auto &element) { return absl::c_linear_search(dropped, element.alias); });
}

} // namespace

void Binder::BindPropertyGraphDefinition(CreatePropertyGraphInfo &info, idx_t resolved,
                                         optional_ptr<const PropertyGraphCatalogEntry> previous) {
	struct Endpoint {
		PropertyGraphEndpoint &endpoint;
		std::string_view type;
		std::string_view noun;
	};
	GraphDefinitionBinder graph(*this, context);
	auto &elements = info.elements;
	const auto &graph_name = info.GetQualifiedName().Name();
	std::vector<ElementTable> tables;
	tables.reserve(elements.size());
	bool temporary = false;
	for (idx_t i = 0; i < elements.size(); ++i) {
		auto &element = elements[i];
		if (i < resolved) {
			tables.push_back(graph.DescribeStored(element));
			continue;
		}
		auto &entry = *entry_retriever.GetEntry(AclMode::Own, EntryLookupInfo(CatalogType::TABLE_ENTRY, element.table),
		                                        OnEntryNotFound::THROW_EXCEPTION);
		auto &catalog = entry.ParentCatalog();
		element.table = QualifiedName::FromCatalogSchema(
		    catalog.GetName(), entry.ParentSchemaPath(catalog.GetCatalogTransaction(context)), entry.name);
		tables.push_back(graph.Describe(entry, element.table));
		temporary |= entry.temporary;
		if (absl::c_any_of(std::span(elements).first(i), [&](auto &other) { return other.alias == element.alias; })) {
			if (previous) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
				                ERR_MSG("alias \"", Text(element.alias), "\" already exists in property graph \"",
				                        Text(graph_name), "\""));
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
			                ERR_MSG("alias \"", Text(element.alias), "\" used more than once as element table"));
		}
		graph.ResolveKey(element, tables.back());
		if (element.kind != PropertyGraphElementKind::EDGE) {
			continue;
		}
		const Endpoint endpoints[] = {{element.source, "SOURCE", "source"},
		                              {element.destination, "DESTINATION", "destination"}};
		idx_t vertices[std::size(endpoints)];
		for (size_t e = 0; e < std::size(endpoints); ++e) {
			auto &endpoint = endpoints[e];
			auto vertex = FindVertex(elements, i, endpoint.endpoint.vertex);
			if (!vertex.IsValid()) {
				if (previous) {
					RequireElement(elements, graph_name, endpoint.endpoint.vertex, PropertyGraphElementKind::VERTEX);
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
				                ERR_MSG(endpoint.noun, " vertex \"", Text(endpoint.endpoint.vertex), "\" of edge \"",
				                        Text(element.alias), "\" does not exist"));
			}
			vertices[e] = vertex.GetIndex();
		}
		for (size_t e = 0; e < std::size(endpoints); ++e) {
			graph.ResolveEndpoint(element, tables.back(), endpoints[e].endpoint, endpoints[e].type,
			                      tables[vertices[e]]);
		}
	}
	const auto stored =
	    previous ? std::span<const PropertyGraphElement>(previous->Elements()) : std::span<const PropertyGraphElement>();
	for (idx_t i = 0; i < elements.size(); ++i) {
		graph.ResolveLabels(elements[i], tables[i]);
		for (auto &label : elements[i].labels) {
			for (auto &property : label.properties) {
				if (!HasProperty(stored, property.name)) {
					RequireTypeUsage(property.type, tables[i].entry.get().ParentCatalog());
				}
			}
		}
	}
	ValidateGraph(stored, elements);
	info.dependencies = graph.Dependencies(tables);
	if (temporary && !info.temporary) {
		if (previous) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
			                ERR_MSG("cannot add temporary element table to non-temporary property graph"));
		}
		info.temporary = true;
		context.WarnUser(
		    absl::StrCat("property graph \"", Text(info.GetQualifiedName().Name()), "\" will be temporary"));
	}
}

void Binder::BindAlterPropertyGraph(AlterPropertyGraphInfo &info, PropertyGraphCatalogEntry &entry) {
	auto definition = irs::utils::downCast<CreatePropertyGraphInfo>(entry.GetInfo());
	auto &elements = definition->elements;
	const auto &graph = entry.name;
	auto resolved = elements.size();
	switch (info.action) {
	case AlterPropertyGraphAction::ADD_ELEMENTS:
		for (auto &element : info.elements) {
			elements.push_back(element.Copy());
		}
		break;
	case AlterPropertyGraphAction::DROP_ELEMENTS:
		DropElements(elements, info, graph, context);
		resolved = elements.size();
		break;
	case AlterPropertyGraphAction::ADD_LABELS: {
		auto &element = RequireElement(elements, graph, info.element, info.element_kind);
		for (auto &label : info.labels) {
			element.labels.push_back(label.Copy());
		}
		break;
	}
	case AlterPropertyGraphAction::DROP_LABEL: {
		auto &element = RequireElement(elements, graph, info.element, info.element_kind);
		RequireLabel(element, graph, info.label);
		if (element.labels.size() == 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			                ERR_MSG("cannot drop the last label from element \"", Text(info.element), "\""),
			                ERR_HINT("Every element must have at least one label."));
		}
		std::erase_if(element.labels, [&](auto &label) { return label.name == info.label; });
		break;
	}
	case AlterPropertyGraphAction::ADD_PROPERTIES: {
		auto &element = RequireElement(elements, graph, info.element, info.element_kind);
		auto &label = RequireLabel(element, graph, info.label);
		for (auto &property : info.properties) {
			auto name = property.name.empty() &&
			                    property.expression->GetExpressionClass() == ExpressionClass::COLUMN_REF
			                ? property.expression->Cast<ColumnRefExpression>().GetColumnName()
			                : property.name;
			if (absl::c_any_of(label.properties, [&](auto &existing) { return existing.name == name; })) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
				                ERR_MSG("property \"", Text(name), "\" already exists"));
			}
			label.properties.push_back(property.Copy());
		}
		break;
	}
	case AlterPropertyGraphAction::DROP_PROPERTIES: {
		auto &element = RequireElement(elements, graph, info.element, info.element_kind);
		auto &label = RequireLabel(element, graph, info.label);
		for (auto &name : info.names) {
			if (!absl::c_any_of(label.properties, [&](auto &property) { return property.name == name; })) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
				                ERR_MSG("property graph \"", Text(graph), "\" element \"", Text(info.element),
				                        "\" label \"", Text(info.label), "\" has no property \"", Text(name), "\""));
			}
			std::erase_if(label.properties, [&](auto &property) { return property.name == name; });
		}
		break;
	}
	case AlterPropertyGraphAction::RENAME:
		return;
	}
	BindPropertyGraphDefinition(*definition, resolved, &entry);
	RequirePropertyGraphCatalog(*definition, entry.ParentCatalog());
	info.definition = std::move(definition);
}

void Binder::RebindPropertyGraph(CreatePropertyGraphInfo &info, PropertyGraphCatalogEntry &entry) {
	BindPropertyGraphDefinition(info, info.elements.size(), &entry);
	RequirePropertyGraphCatalog(info, entry.ParentCatalog());
}

void Binder::RequirePropertyGraphCatalog(CreatePropertyGraphInfo &info, Catalog &catalog) {
	for (auto &element : info.elements) {
		if (!CanDepend(catalog, Catalog::GetCatalog(context, element.table.Catalog()))) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("cross-database references are not implemented: \"", element.table.ToString(),
			                        "\""));
		}
	}
	LogicalDependencyList dependencies;
	for (auto &dependency : info.dependencies.Set()) {
		if (CanDepend(catalog, Catalog::GetCatalog(context, dependency.catalog))) {
			dependencies.AddDependency(dependency);
		}
	}
	info.dependencies = std::move(dependencies);
}

} // namespace duckdb
