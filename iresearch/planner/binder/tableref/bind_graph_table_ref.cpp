#include "iresearch/catalog/catalog_entry/property_graph_catalog_entry.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/recursive_cte_node.hpp"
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
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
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

struct Connection {
	idx_t start = 0;
	idx_t end = 0;
};

struct StepShape {
	idx_t start = 0;
	idx_t end = 0;
	std::vector<idx_t> edges;
	std::vector<idx_t> vertices;
};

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
	bool closure = false;
	std::vector<GraphElementPattern> step;
	std::unique_ptr<ParsedExpression> step_where;
	idx_t step_edges = 0;
	idx_t lower = 0;
	optional_idx limit;
	std::vector<StepShape> steps;
	std::vector<Connection> pairs;
	std::vector<std::unique_ptr<ParsedExpression>> payloads;
};

struct ElementOutput {
	std::string key;
	Identifier name;
	std::unique_ptr<ParsedExpression> expression;
};

struct KeySource {
	idx_t edge = 0;
	optional_ptr<const PropertyGraphEndpoint> endpoint;
	optional_idx vertex;
	optional_idx closure;
};

struct Identity {
	idx_t left;
	idx_t right;
};

struct GroupVariable {
	Identifier name;
	std::vector<Identifier> instances;
	Identifier closure;
};

struct Group {
	idx_t element = 0;
	std::vector<GroupVariable> variables;
	bool questioned = false;
	idx_t min = 0;
	idx_t max = 0;
	idx_t count = 0;
	idx_t lower = 0;
	bool closure = false;
	optional_idx limit;
	Identifier closure_variable;
	std::vector<std::unique_ptr<ParsedExpression>> payloads;
};

struct Branch {
	std::unique_ptr<QueryNode> node;
	idx_t start = 0;
	idx_t end = 0;
};

struct Renamed {
	Identifier instance;
	Identifier original;
};

struct ClosureSpec {
	idx_t closure = 0;
	idx_t seed = 0;
	bool backward = false;
	idx_t origin = 0;
	idx_t target = 0;
	idx_t width = 0;
	bool tagged = false;
	idx_t payloads = 0;
	std::vector<LogicalType> payload_types;
	GraphPathMode mode = GraphPathMode::WALK;
	bool spanning = false;
	bool interior = false;
	idx_t lower = 0;
	optional_idx limit;
	std::vector<idx_t> tables;
	std::vector<LogicalType> list_types;
	idx_t slots = 0;
	std::vector<idx_t> offsets;
	std::vector<LogicalType> slot_types;
	bool mixed = false;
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
constexpr idx_t UNROLL_LIMIT = 8;
constexpr std::string_view CLOSURE_LENGTH = "#length";
constexpr std::string_view CLOSURE_PAYLOAD = "#g";

class GraphTablePlanner {
public:
	GraphTablePlanner(ClientContext &context, optional_ptr<Binder> binder, const Identifier &graph_name,
	                  const std::vector<PropertyGraphElement> &elements, GraphTableRef &ref)
	    : context(context), binder(binder), graph_name(graph_name), elements(elements), ref(ref) {
	}

	std::unique_ptr<QueryNode> Plan() {
		Prepare();
		std::vector<Branch> branches;
		Walk([&](const std::vector<idx_t> &path) {
			branches.push_back({PathQuery(path), path[vertex_order.front()], path[vertex_order.back()]});
		});
		if (branches.empty()) {
			return EmptyQuery();
		}
		if (!selecting) {
			std::vector<std::unique_ptr<QueryNode>> paths;
			for (auto &branch : branches) {
				paths.push_back(std::move(branch.node));
			}
			return Union(std::move(paths));
		}
		std::vector<std::unique_ptr<QueryNode>> selections;
		while (!branches.empty()) {
			const auto start = branches.back().start;
			const auto end = branches.back().end;
			std::vector<std::unique_ptr<QueryNode>> paths;
			for (auto &branch : branches) {
				if (branch.start == start && branch.end == end) {
					paths.push_back(std::move(branch.node));
				}
			}
			std::erase_if(branches, [](auto &branch) { return !branch.node; });
			selections.push_back(Select(Union(std::move(paths)), elements[start].key.size(), elements[end].key.size()));
		}
		return Union(std::move(selections));
	}

private:
	void Prepare() {
		CheckPattern();
		NameColumns();
		if (has_subquery) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("subqueries within GRAPH_TABLE reference are not supported"));
		}
		if (selecting) {
			NameSelection();
		}
	}

	void Walk(absl::FunctionRef<void(const std::vector<idx_t> &)> leaf) {
		bool checked = stepping || !binder;
		for (bool more = true; more; more = NextExpansion()) {
			Expand();
			if (!checked) {
				CheckColumnFunctions();
				checked = true;
			}
			BuildFactors();
			ResolveCandidates();
			std::vector<idx_t> path(factors.size());
			Enumerate(path, 0, leaf);
		}
	}

	void Inherit(const GraphTablePlanner &parent) {
		stepping = true;
		generated = parent.generated;
		user_names = parent.user_names;
		originals = parent.originals;
	}

	std::vector<StepShape> Shapes() {
		Prepare();
		std::vector<StepShape> result;
		Walk([&](const std::vector<idx_t> &path) {
			auto &shape = result.emplace_back();
			shape.start = path[vertex_order.front()];
			shape.end = path[vertex_order.back()];
			for (auto edge : edge_order) {
				shape.edges.push_back(path[edge]);
			}
			for (auto vertex : vertex_order) {
				shape.vertices.push_back(path[vertex]);
			}
		});
		return result;
	}

	std::vector<std::unique_ptr<QueryNode>> Steps(const std::vector<bool> &within) {
		Prepare();
		std::vector<std::unique_ptr<QueryNode>> result;
		Walk([&](const std::vector<idx_t> &path) {
			if (within[path[vertex_order.front()]] && within[path[vertex_order.back()]]) {
				result.push_back(PathQuery(path));
			}
		});
		return result;
	}

	static void FillStep(GraphTableRef &step, const PathFactor &factor, GraphPathMode mode) {
		auto &pattern = step.path_patterns.emplace_back();
		pattern.mode = mode;
		for (auto &element : factor.step) {
			pattern.elements.push_back(element.Copy());
		}
		step.where_clause = factor.step_where ? factor.step_where->Copy() : nullptr;
		for (idx_t i = 0; i < factor.payloads.size(); ++i) {
			step.columns.push_back(factor.payloads[i]->Copy());
			step.columns.back()->SetAlias(Identifier(absl::StrCat("x", i)));
		}
	}

	std::vector<StepShape> StepShapes(const PathFactor &factor) {
		GraphTableRef step;
		FillStep(step, factor, GraphPathMode::WALK);
		GraphTablePlanner planner(context, binder, graph_name, elements, step);
		planner.Inherit(*this);
		auto result = planner.Shapes();
		generated = planner.generated;
		return result;
	}

	std::unique_ptr<QueryNode> StepRelation(const PathFactor &factor, const std::vector<bool> &within, GraphPathMode mode,
	                                   const ClosureSpec &spec) {
		GraphTableRef step;
		FillStep(step, factor, mode);
		GraphTablePlanner planner(context, binder, graph_name, elements, step);
		planner.Inherit(*this);
		planner.tracking = spec.mode;
		planner.tracked = spec.tables;
		planner.slot_offsets = spec.offsets;
		planner.slot_types = spec.slot_types;
		planner.slots = spec.slots;
		auto branches = planner.Steps(within);
		generated = planner.generated;
		D_ASSERT(!branches.empty());
		return Union(std::move(branches));
	}

	static std::unique_ptr<ParsedExpression> BigInt(int64_t value) {
		return std::make_unique<CastExpression>(LogicalType::BIGINT, ConstantExpression::Integer(value));
	}

	static std::unique_ptr<QueryNode> Union(std::vector<std::unique_ptr<QueryNode>> nodes) {
		if (nodes.size() == 1) {
			return std::move(nodes[0]);
		}
		auto result = std::make_unique<SetOperationNode>();
		result->setop_type = SetOperationType::UNION;
		result->setop_all = true;
		result->children = std::move(nodes);
		return std::move(result);
	}

	void NameSelection() {
		idx_t keys = 0;
		for (auto &element : elements) {
			keys = MaxValue(keys, element.key.size());
		}
		for (idx_t i = 0; i < ref.columns.size(); ++i) {
			column_names.push_back(Fresh());
		}
		for (idx_t i = 0; i < keys; ++i) {
			start_names.push_back(Fresh());
			end_names.push_back(Fresh());
		}
		length_name = Fresh();
		keep_name = Fresh();
	}

	std::unique_ptr<QueryNode> Select(std::unique_ptr<QueryNode> paths, idx_t start_keys, idx_t end_keys) {
		auto &prefix = ref.path_patterns[0];
		auto inner = std::make_unique<SelectStatement>();
		inner->node = std::move(paths);
		auto matches = std::make_unique<SubqueryRef>(std::move(inner), Fresh());
		matches->column_name_alias = column_names;
		const std::string_view function = [&] {
			switch (prefix.search) {
			case GraphPathSearch::ALL_SHORTEST:
				return "rank";
			case GraphPathSearch::SHORTEST_GROUP:
				return "dense_rank";
			default:
				return "row_number";
			}
		}();
		auto window = std::make_unique<WindowExpression>("", "", std::string(function));
		window->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
		window->WindowEndMutable() = WindowBoundary::CURRENT_ROW_RANGE;
		for (idx_t i = 0; i < start_keys; ++i) {
			matches->column_name_alias.push_back(start_names[i]);
			window->PartitionsMutable().push_back(std::make_unique<ColumnRefExpression>(start_names[i]));
		}
		for (idx_t i = 0; i < end_keys; ++i) {
			matches->column_name_alias.push_back(end_names[i]);
			window->PartitionsMutable().push_back(std::make_unique<ColumnRefExpression>(end_names[i]));
		}
		matches->column_name_alias.push_back(length_name);
		matches->column_name_alias.push_back(keep_name);
		if (prefix.search != GraphPathSearch::ANY) {
			window->OrderByMutable().emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                                      std::make_unique<ColumnRefExpression>(length_name));
		}
		auto selected = std::make_unique<SelectNode>();
		selected->select_list.push_back(std::make_unique<StarExpression>());
		selected->from_table = std::move(matches);
		selected->qualify = std::make_unique<ComparisonExpression>(
		    ExpressionType::COMPARE_LESSTHANOREQUALTO, std::move(window),
		    BigInt(NumericCast<int64_t>(prefix.search_count)));
		auto outer = std::make_unique<SelectStatement>();
		outer->node = std::move(selected);
		auto result = std::make_unique<SelectNode>();
		for (idx_t i = 0; i < names.size(); ++i) {
			result->select_list.push_back(std::make_unique<ColumnRefExpression>(column_names[i]));
			result->select_list.back()->SetAlias(names[i]);
		}
		result->from_table = std::make_unique<SubqueryRef>(std::move(outer), Fresh());
		result->where_clause = std::make_unique<ColumnRefExpression>(keep_name);
		return std::move(result);
	}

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
		case ExpressionClass::FUNCTION:
			if (CountedGroup(expression.Cast<FunctionExpression>())) {
				return;
			}
			break;
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    expression, [&](const ParsedExpression &child) { CheckReferences(child, local, select_target); });
	}

	static optional_ptr<GroupVariable> FindVariable(Group &group, const Identifier &name) {
		auto found = absl::c_find_if(group.variables, [&](auto &variable) { return variable.name == name; });
		return found == group.variables.end() ? nullptr : &*found;
	}

	optional_ptr<Group> FindGroup(const Identifier &variable) {
		auto found = absl::c_find_if(groups, [&](auto &group) { return FindVariable(group, variable); });
		return found == groups.end() ? nullptr : &*found;
	}

	static void RenameGroup(std::unique_ptr<ParsedExpression> &expression, const Group &group, optional_idx iteration) {
		for (auto &variable : group.variables) {
			Rename(expression, variable.name,
			       iteration.IsValid() ? variable.instances[iteration.GetIndex()] : variable.closure);
		}
	}

	optional_ptr<Group> CountedGroup(const FunctionExpression &function) {
		auto &arguments = function.GetArguments();
		if (arguments.size() != 1 || !absl::EqualsIgnoreCase(Text(function.FunctionName()), "count")) {
			return nullptr;
		}
		auto &argument = arguments[0].GetExpression();
		if (argument.GetExpressionClass() != ExpressionClass::STAR) {
			return nullptr;
		}
		auto group = FindGroup(argument.Cast<StarExpression>().RelationName());
		return group && !group->questioned ? group : nullptr;
	}

	void CheckQuantifier(const GraphElementPattern &element, idx_t position) {
		if (element.kind == GraphElementPatternKind::VERTEX) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("a vertex pattern cannot have a quantifier"));
		}
		const auto nested = element.kind == GraphElementPatternKind::NESTED_PATH;
		if (nested && absl::c_none_of(element.path, [](auto &inner) { return inner.IsEdge(); })) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("a quantified path pattern must contain an edge pattern"));
		}
		auto &prefix = ref.path_patterns[0];
		const auto bounded = element.max_count.IsValid();
		if (!bounded && prefix.search == GraphPathSearch::ALL && prefix.mode == GraphPathMode::WALK) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("a quantifier without an upper bound needs a path search prefix such as ANY SHORTEST"));
		}
		if (bounded && element.max_count.GetIndex() < element.min_count.GetIndex()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("the upper bound of a quantifier cannot be less than its lower bound"));
		}
		const auto unrolled = bounded && element.max_count.GetIndex() <= UNROLL_LIMIT;
		Group group {
		    .element = position,
		    .questioned = element.questioned,
		    .min = unrolled ? element.min_count.GetIndex() : 0,
		    .max = unrolled ? element.max_count.GetIndex() : 0,
		    .count = unrolled ? element.min_count.GetIndex() : 0,
		    .lower = unrolled ? 0 : element.min_count.GetIndex(),
		    .closure = !unrolled,
		};
		if (bounded && !unrolled) {
			group.limit = element.max_count;
		}
		auto declare = [&](const GraphElementPattern &declared) {
			if (!declared.variable.empty() && !FindVariable(group, declared.variable)) {
				group.variables.push_back({.name = declared.variable});
			}
		};
		declare(element);
		for (auto &inner : element.path) {
			declare(inner);
		}
		for (auto &variable : group.variables) {
			for (idx_t i = 0; i < shape.size(); ++i) {
				auto used = [&](const GraphElementPattern &other) { return other.variable == variable.name; };
				if (i != position && (used(shape[i]) || absl::c_any_of(shape[i].path, used))) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("element variable \"", Text(variable.name), "\" of a quantified ",
					                        nested ? "path" : "edge",
					                        " pattern cannot be used in another element pattern"));
				}
			}
		}
		groups.push_back(std::move(group));
	}

	void Normalize(const std::vector<GraphElementPattern> &source, std::vector<GraphElementPattern> &target,
	               std::vector<std::unique_ptr<ParsedExpression>> &conditions, bool quantified) const {
		for (auto &element : source) {
			if (quantified && element.IsQuantified()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("a quantifier within a quantified path pattern is not supported"));
			}
			if (element.kind != GraphElementPatternKind::NESTED_PATH) {
				target.push_back(element.Copy());
				continue;
			}
			if (!element.IsQuantified()) {
				Normalize(element.path, target, conditions, quantified);
				if (element.where_clause) {
					conditions.push_back(element.where_clause->Copy());
				}
				continue;
			}
			GraphElementPattern nested {
			    .kind = GraphElementPatternKind::NESTED_PATH,
			    .min_count = element.min_count,
			    .max_count = element.max_count,
			    .questioned = element.questioned,
			};
			std::vector<std::unique_ptr<ParsedExpression>> inner;
			Normalize(element.path, nested.path, inner, true);
			if (element.where_clause) {
				inner.push_back(element.where_clause->Copy());
			}
			if (!inner.empty()) {
				nested.where_clause = All(ExpressionType::CONJUNCTION_AND, std::move(inner));
			}
			target.push_back(std::move(nested));
		}
	}

	void CheckScope(const ParsedExpression &expression, const std::vector<GraphElementPattern> &scope) const {
		if (auto variable = PropertyVariable(expression)) {
			if (absl::c_none_of(scope, [&](auto &element) { return element.variable == *variable; })) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("non-local element variable reference is not supported"));
			}
		}
		ParsedExpressionIterator::EnumerateChildren(
		    expression, [&](const ParsedExpression &child) { CheckScope(child, scope); });
	}

	void CheckSequence(const std::vector<GraphElementPattern> &path, bool open) {
		enum class Before : uint8_t { START, VERTEX, EDGE, PATH };
		auto before = Before::START;
		for (auto &element : path) {
			if (element.kind == GraphElementPatternKind::NESTED_PATH) {
				CheckSequence(element.path, true);
				if (element.where_clause) {
					CheckReferences(*element.where_clause, nullptr, false);
					CheckScope(*element.where_clause, element.path);
				}
				before = Before::PATH;
				continue;
			}
			if (element.IsEdge()) {
				if (before == Before::START && !open) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("path pattern cannot start with an edge pattern"));
				}
				if (before == Before::EDGE) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("edge pattern must be preceded by a vertex pattern"));
				}
			} else if (before == Before::VERTEX) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("adjacent vertex patterns are not supported"));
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
			before = element.IsEdge() ? Before::EDGE : Before::VERTEX;
		}
		if (before == Before::EDGE && !open) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("path pattern cannot end with an edge pattern"));
		}
	}

	void CheckPattern() {
		if (ref.path_patterns.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("multiple path patterns in one GRAPH_TABLE clause not supported"));
		}
		selecting = ref.path_patterns[0].search != GraphPathSearch::ALL;
		Normalize(ref.path_patterns[0].elements, shape, nested_wheres, false);
		auto declare = [&](const GraphElementPattern &element) {
			if (!element.variable.empty() && !absl::c_linear_search(variables, element.variable)) {
				variables.push_back(element.variable);
				user_names.push_back(element.variable);
			}
		};
		for (auto &element : shape) {
			declare(element);
			for (auto &inner : element.path) {
				declare(inner);
			}
		}
		for (idx_t i = 0; i < shape.size(); ++i) {
			if (shape[i].IsQuantified()) {
				CheckQuantifier(shape[i], i);
			}
		}
		CheckSequence(shape, stepping);
		selecting = selecting && !OnePathPerPair();
		for (auto &condition : nested_wheres) {
			CheckReferences(*condition, nullptr, false);
		}
		if (ref.where_clause) {
			CheckReferences(*ref.where_clause, nullptr, false);
			std::vector<std::unique_ptr<ParsedExpression>> conjuncts;
			Conjuncts(ref.where_clause->Copy(), conjuncts);
			auto endpoint = [](const GraphElementPattern &element) {
				return element.kind == GraphElementPatternKind::VERTEX ? element.variable : Identifier();
			};
			const auto first = endpoint(shape.front());
			const auto last = endpoint(shape.back());
			for (auto &conjunct : conjuncts) {
				prefilters.push_back(EndpointOnly(*conjunct, first, last));
			}
		}
	}

	bool OnePathPerPair() const {
		auto &prefix = ref.path_patterns[0];
		if (prefix.mode != GraphPathMode::WALK || prefix.search_count != 1 ||
		    (prefix.search != GraphPathSearch::ANY && prefix.search != GraphPathSearch::ANY_SHORTEST)) {
			return false;
		}
		return groups.size() == 1 && groups[0].closure && shape.size() == 3 && groups[0].element == 1;
	}

	bool EndpointOnly(const ParsedExpression &expression, const Identifier &first, const Identifier &last) const {
		if (expression.GetExpressionClass() == ExpressionClass::STAR) {
			return false;
		}
		if (auto variable = PropertyVariable(expression)) {
			return *variable == first || *variable == last;
		}
		bool result = true;
		ParsedExpressionIterator::EnumerateChildren(expression, [&](const ParsedExpression &child) {
			result = result && EndpointOnly(child, first, last);
		});
		return result;
	}

	static void Link(optional_idx &end, idx_t vertex) {
		if (end.IsValid() && end.GetIndex() != vertex) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
			                ERR_MSG("an edge cannot connect more than two vertices even in a cyclic pattern"));
		}
		end = vertex;
	}

	static void Rename(std::unique_ptr<ParsedExpression> &expression, const Identifier &from, const Identifier &to) {
		if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &names = expression->Cast<ColumnRefExpression>().ColumnNames();
			if (names.size() == 2 && names[0] == from) {
				auto renamed = std::make_unique<ColumnRefExpression>(names[1], to);
				renamed->SetAlias(expression->GetAlias());
				renamed->SetQueryLocation(expression->GetQueryLocation());
				expression = std::move(renamed);
			}
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    *expression, [&](std::unique_ptr<ParsedExpression> &child) { Rename(child, from, to); });
	}

	optional_ptr<Group> ReferencedGroup(const ParsedExpression &expression) {
		optional_ptr<Group> result;
		auto visit = [&](this auto &self, const ParsedExpression &node) -> void {
			optional_ptr<Group> found;
			if (node.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				auto &names = node.Cast<ColumnRefExpression>().ColumnNames();
				if (names.size() == 2) {
					found = FindGroup(names[0]);
				}
			} else if (node.GetExpressionClass() == ExpressionClass::STAR) {
				found = FindGroup(node.Cast<StarExpression>().RelationName());
			}
			if (found && !found->questioned) {
				if (result && result != found) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_GROUPING_ERROR),
					                ERR_MSG("an aggregate function cannot refer to more than one quantified element "
					                        "variable"));
				}
				result = found;
			}
			ParsedExpressionIterator::EnumerateChildren(node, [&](const ParsedExpression &child) { self(child); });
		};
		visit(expression);
		return result;
	}

	void CheckPayload(const ParsedExpression &expression) const {
		if (PropertyVariable(expression)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("an aggregate function over the element variables of a quantified pattern cannot "
			                        "refer to element variables outside it"));
		}
		ParsedExpressionIterator::EnumerateChildren(expression,
		                                            [&](const ParsedExpression &child) { CheckPayload(child); });
	}

	idx_t Payload(Group &group, const ParsedExpression &argument) {
		auto payload = argument.Copy();
		RenameGroup(payload, group, optional_idx());
		for (idx_t i = 0; i < group.payloads.size(); ++i) {
			if (group.payloads[i]->Equals(*payload)) {
				return i;
			}
		}
		group.payloads.push_back(std::move(payload));
		return group.payloads.size() - 1;
	}

	std::unique_ptr<ParsedExpression> AggregateOverGroup(std::unique_ptr<ParsedExpression> expression, Group &group) {
		auto &function = expression->Cast<FunctionExpression>();
		if (function.Filter() || !function.OrderBy()->orders.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("FILTER and ORDER BY in an aggregate function over a quantified element variable "
			                        "are not supported"));
		}
		const auto counts = absl::EqualsIgnoreCase(Text(function.FunctionName()), "count");
		auto &arguments = function.GetArguments();
		auto result = [&] -> std::unique_ptr<ParsedExpression> {
			if (CountedGroup(function)) {
				if (group.closure) {
					return std::make_unique<ColumnRefExpression>(Identifier(CLOSURE_LENGTH), group.closure_variable);
				}
				return BigInt(NumericCast<int64_t>(group.count));
			}
			for (auto &argument : arguments) {
				CheckPayload(argument.GetExpression());
			}
			std::vector<std::unique_ptr<ParsedExpression>> call;
			if (group.closure) {
				call.push_back(std::make_unique<ColumnRefExpression>(
				    Identifier(absl::StrCat(CLOSURE_PAYLOAD, Payload(group, arguments[0].GetExpression()))),
				    group.closure_variable));
			} else if (group.count) {
				std::vector<std::unique_ptr<ParsedExpression>> values;
				for (idx_t iteration = 0; iteration < group.count; ++iteration) {
					values.push_back(arguments[0].GetExpression().Copy());
					RenameGroup(values.back(), group, iteration);
				}
				call.push_back(FunctionExpression::Builtin(Identifier("list_value"), std::move(values)));
			} else if (counts) {
				return BigInt(0);
			} else {
				return ConstantExpression::Null();
			}
			if (function.Distinct()) {
				std::vector<std::unique_ptr<ParsedExpression>> list;
				list.push_back(std::move(call[0]));
				call[0] = FunctionExpression::Builtin(Identifier("list_distinct"), std::move(list));
			}
			call.push_back(ConstantExpression::String(absl::AsciiStrToLower(Text(function.FunctionName()))));
			for (idx_t i = 1; i < arguments.size(); ++i) {
				call.push_back(arguments[i].GetExpression().Copy());
			}
			return FunctionExpression::Builtin(Identifier("list_aggregate"), std::move(call));
		}();
		result->SetAlias(expression->GetAlias());
		return result;
	}

	void ExpandReferences(std::unique_ptr<ParsedExpression> &expression) {
		if (expression->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &names = expression->Cast<ColumnRefExpression>().ColumnNames();
			auto group = names.size() == 2 ? FindGroup(names[0]) : nullptr;
			if (!group) {
				return;
			}
			if (!group->questioned && binder) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_GROUPING_ERROR),
				                ERR_MSG("element variable \"", Text(names[0]),
				                        "\" is bound by a quantifier and must be used in an aggregate function"));
			}
			if (!group->questioned && !group->count) {
				if (group->closure) {
					expression = std::make_unique<ColumnRefExpression>(
					    Identifier(absl::StrCat(CLOSURE_PAYLOAD, Payload(*group, *expression))), group->closure_variable);
				}
				return;
			}
			auto alias = expression->GetAlias();
			if (group->count) {
				expression = std::make_unique<ColumnRefExpression>(names[1], FindVariable(*group, names[0])->instances[0]);
			} else {
				expression = std::make_unique<CastExpression>(GraphProperty(names[1])->type, ConstantExpression::Null());
			}
			expression->SetAlias(alias);
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    *expression, [&](std::unique_ptr<ParsedExpression> &child) { ExpandReferences(child); });
	}

	void ExpandGroups(std::unique_ptr<ParsedExpression> &expression) {
		if (binder) {
			ExpressionBinder probe(*binder, context);
			std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>> aggregates;
			probe.FindAggregateExprs(expression, aggregates);
			for (auto &aggregate : aggregates) {
				if (auto group = ReferencedGroup(*aggregate.get())) {
					aggregate.get() = AggregateOverGroup(std::move(aggregate.get()), *group);
				}
			}
		}
		ExpandReferences(expression);
	}

	Identifier Instance(const Identifier &variable, idx_t iteration) {
		auto name = absl::StrCat(Text(variable), "#", iteration + 1);
		while (absl::c_linear_search(user_names, Identifier(name))) {
			name.push_back('#');
		}
		Identifier instance(std::move(name));
		if (absl::c_none_of(originals, [&](const Renamed &renamed) { return renamed.instance == instance; })) {
			originals.push_back({instance, variable});
		}
		return instance;
	}

	const Identifier &Original(const Identifier &variable) const {
		auto found = absl::c_find_if(originals, [&](const Renamed &renamed) { return renamed.instance == variable; });
		return found == originals.end() ? variable : found->original;
	}

	void Expand() {
		std::vector<GraphElementPattern> sequence;
		variables.clear();
		extras.clear();
		auto declare = [&](const Identifier &variable) {
			if (!variable.empty() && !absl::c_linear_search(variables, variable)) {
				variables.push_back(variable);
			}
		};
		auto group = groups.begin();
		for (idx_t i = 0; i < shape.size(); ++i) {
			auto &element = shape[i];
			if (group == groups.end() || group->element != i) {
				declare(element.variable);
				sequence.push_back(element.Copy());
				continue;
			}
			const auto nested = element.kind == GraphElementPatternKind::NESTED_PATH;
			group->payloads.clear();
			for (auto &variable : group->variables) {
				variable.instances.clear();
				for (idx_t iteration = 0; iteration < group->count; ++iteration) {
					variable.instances.push_back(Instance(variable.name, iteration));
				}
				variable.closure = Instance(variable.name, group->count);
			}
			auto copy = [&](const GraphElementPattern &inner, optional_idx iteration) {
				auto result = inner.Copy();
				result.min_count = optional_idx();
				result.max_count = optional_idx();
				result.questioned = false;
				if (auto variable = FindVariable(*group, inner.variable)) {
					result.variable = iteration.IsValid() ? variable->instances[iteration.GetIndex()] : variable->closure;
				}
				if (result.where_clause) {
					RenameGroup(result.where_clause, *group, iteration);
				}
				return result;
			};
			auto copies = [&](optional_idx iteration) {
				std::vector<GraphElementPattern> result;
				if (!nested) {
					result.push_back(copy(element, iteration));
					return result;
				}
				for (auto &inner : element.path) {
					result.push_back(copy(inner, iteration));
				}
				return result;
			};
			auto condition = [&](optional_idx iteration) -> std::unique_ptr<ParsedExpression> {
				if (!nested || !element.where_clause) {
					return nullptr;
				}
				auto result = element.where_clause->Copy();
				RenameGroup(result, *group, iteration);
				return result;
			};
			for (idx_t iteration = 0; iteration < group->count; ++iteration) {
				for (auto &inner : copies(iteration)) {
					declare(inner.variable);
					sequence.push_back(std::move(inner));
				}
				if (auto extra = condition(iteration)) {
					extras.push_back(std::move(extra));
				}
			}
			if (group->closure) {
				GraphElementPattern closure {.kind = element.kind, .min_count = group->lower, .max_count = group->limit};
				closure.variable = Fresh();
				closure.path = copies(optional_idx());
				if (!nested) {
					closure.path[0].kind = GraphElementPatternKind::EDGE_RIGHT;
				}
				closure.where_clause = condition(optional_idx());
				group->closure_variable = closure.variable;
				declare(closure.variable);
				sequence.push_back(std::move(closure));
			}
			++group;
		}
		pattern.clear();
		auto links = [](const GraphElementPattern &element) { return element.IsEdge() || element.IsQuantified(); };
		for (auto &element : sequence) {
			if (links(element) && (pattern.empty() || links(pattern.back()))) {
				pattern.emplace_back();
			}
			pattern.push_back(std::move(element));
		}
		if (pattern.empty() || links(pattern.back())) {
			pattern.emplace_back();
		}
		columns.clear();
		for (auto &column : ref.columns) {
			columns.push_back(column->Copy());
			ExpandGroups(columns.back());
		}
		wheres.clear();
		if (ref.where_clause) {
			Conjuncts(ref.where_clause->Copy(), wheres);
		}
		for (auto &conjunct : wheres) {
			ExpandGroups(conjunct);
		}
		for (auto &condition : nested_wheres) {
			extras.push_back(condition->Copy());
			ExpandGroups(extras.back());
		}
		factors.clear();
		identities.clear();
		vertex_order.clear();
		edge_order.clear();
	}

	bool NextExpansion() {
		for (auto &group : groups) {
			if (group.count < group.max) {
				++group.count;
				return true;
			}
			group.count = group.min;
		}
		return false;
	}

	void BuildFactors() {
		optional_idx previous;
		bool identical = false;
		for (auto &element : pattern) {
			const auto kind =
			    element.kind == GraphElementPatternKind::NESTED_PATH ? GraphElementPatternKind::EDGE_RIGHT : element.kind;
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
				if (factor.kind != kind) {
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
				    .kind = kind,
				    .variable = element.variable,
				    .has_labels = !element.labels.empty(),
				    .labels = element.labels,
				});
			}
			auto &factor = factors[position.GetIndex()];
			if (element.IsQuantified()) {
				factor.closure = true;
				for (auto &inner : element.path) {
					factor.step.push_back(inner.Copy());
					factor.step_edges += inner.IsEdge();
				}
				factor.step_where = element.where_clause ? element.where_clause->Copy() : nullptr;
				factor.lower = element.min_count.GetIndex();
				factor.limit = element.max_count;
				for (auto &group : groups) {
					if (group.closure && group.closure_variable == element.variable) {
						for (auto &payload : group.payloads) {
							factor.payloads.push_back(payload->Copy());
						}
					}
				}
			} else if (element.where_clause) {
				factor.where_clauses.push_back(element.where_clause->Copy());
			}
			if (IsEdge(kind)) {
				edge_order.push_back(position.GetIndex());
				identical = false;
			} else if (identical) {
				if (previous.GetIndex() != position.GetIndex()) {
					identities.push_back({previous.GetIndex(), position.GetIndex()});
				}
				previous = position;
				continue;
			} else {
				vertex_order.push_back(position.GetIndex());
				identical = true;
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
			if (factor.closure) {
				factor.steps = StepShapes(factor);
				for (auto &step : factor.steps) {
					if (factor.kind != GraphElementPatternKind::EDGE_LEFT) {
						factor.pairs.push_back({step.start, step.end});
					}
					if (factor.kind != GraphElementPatternKind::EDGE_RIGHT) {
						factor.pairs.push_back({step.end, step.start});
					}
				}
				continue;
			}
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

	std::vector<bool> Reach(const std::vector<Connection> &pairs, idx_t origin, bool forward) const {
		std::vector<bool> reached(elements.size());
		reached[origin] = true;
		for (bool grown = true; grown;) {
			grown = false;
			for (auto &pair : pairs) {
				const auto from = forward ? pair.start : pair.end;
				const auto to = forward ? pair.end : pair.start;
				if (reached[from] && !reached[to]) {
					reached[to] = true;
					grown = true;
				}
			}
		}
		return reached;
	}

	struct ClosureShape {
		std::vector<bool> within;
		bool traverses = false;
		bool tagged = false;
	};

	ClosureShape Shape(const std::vector<idx_t> &path, idx_t closure) const {
		auto &pairs = factors[closure].pairs;
		const auto from = Reach(pairs, path[NearVertex(closure)], true);
		const auto to = Reach(pairs, path[FarVertex(closure)], false);
		ClosureShape shape;
		idx_t tables = 0;
		for (idx_t i = 0; i < elements.size(); ++i) {
			shape.within.push_back(from[i] && to[i]);
			tables += shape.within.back();
		}
		shape.traverses = absl::c_any_of(
		    pairs, [&](const Connection &pair) { return shape.within[pair.start] && shape.within[pair.end]; });
		shape.tagged = tables > 1;
		return shape;
	}

	idx_t NearVertex(idx_t closure) const {
		auto &factor = factors[closure];
		return (factor.kind == GraphElementPatternKind::EDGE_LEFT ? factor.destination : factor.source).GetIndex();
	}

	idx_t FarVertex(idx_t closure) const {
		auto &factor = factors[closure];
		return (factor.kind == GraphElementPatternKind::EDGE_LEFT ? factor.source : factor.destination).GetIndex();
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
		for (auto &column : columns) {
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

	std::unique_ptr<ParsedExpression> ClosureColumn(idx_t closure, bool near, idx_t column) const {
		return std::make_unique<ColumnRefExpression>(Identifier(absl::StrCat(near ? "n" : "f", column)), factors[closure].alias);
	}

	std::unique_ptr<ParsedExpression> ClosureLength(idx_t closure, const std::vector<idx_t> &path) const {
		if (!Shape(path, closure).traverses) {
			return BigInt(0);
		}
		return std::make_unique<ColumnRefExpression>(Identifier("len"), factors[closure].alias);
	}

	std::unique_ptr<ParsedExpression> PropertyReference(idx_t position, const std::vector<idx_t> &path,
	                                               std::vector<std::vector<ElementOutput>> &outputs, const Identifier &variable,
	                                               const Identifier &name) {
		auto &factor = factors[position];
		if (factor.closure) {
			if (Text(name) == CLOSURE_LENGTH) {
				return ClosureLength(position, path);
			}
			if (!Shape(path, position).traverses) {
				return Call("list_value");
			}
			return std::make_unique<ColumnRefExpression>(
			    Identifier(absl::StrCat("g", std::string_view(Text(name)).substr(CLOSURE_PAYLOAD.size()))), factor.alias);
		}
		auto property = ResolveProperty(position, path, variable, name);
		if (!property) {
			return std::make_unique<CastExpression>(GraphProperty(name)->type, ConstantExpression::Null());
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

	void InlineProperties(std::unique_ptr<ParsedExpression> &expression, idx_t position, const std::vector<idx_t> &path) {
		if (auto variable = PropertyVariable(*expression)) {
			auto name = expression->Cast<ColumnRefExpression>().ColumnNames()[1];
			auto alias = expression->GetAlias();
			auto property = ResolveProperty(position, path, *variable, name);
			if (property) {
				expression = property->expression->Copy();
			} else {
				expression = std::make_unique<CastExpression>(GraphProperty(name)->type, ConstantExpression::Null());
			}
			expression->SetAlias(alias);
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    *expression, [&](std::unique_ptr<ParsedExpression> &child) { InlineProperties(child, position, path); });
	}

	optional_ptr<const PropertyGraphProperty> ResolveProperty(idx_t position, const std::vector<idx_t> &path,
	                                                          const Identifier &variable, const Identifier &name) {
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
			return ElementProperty(element, name);
		}
		if (!property) {
			Unresolved(GraphObjectKind::PROPERTY, name, ERRCODE_UNDEFINED_OBJECT,
			           absl::StrCat("property \"", Text(name), "\" for element variable \"", Text(Original(variable)),
			                        "\" not found"));
		}
		return property;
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
		auto &source = key_sources[position];
		if (source.endpoint) {
			auto &references = source.endpoint->references;
			auto found = absl::c_find(references, column);
			D_ASSERT(found != references.end());
			return KeyReference(source.edge, outputs, source.endpoint->key[found - references.begin()]);
		}
		if (source.vertex.IsValid()) {
			return KeyReference(source.vertex.GetIndex(), outputs, column);
		}
		if (source.closure.IsValid()) {
			auto &key = elements[(*current)[position]].key;
			const auto closure = source.closure.GetIndex();
			return ClosureColumn(closure, position == NearVertex(closure), absl::c_find(key, column) - key.begin());
		}
		auto output = Output(outputs[position], absl::StrCat("k:", Text(column)), ColumnRefExpression(column));
		return std::make_unique<ColumnRefExpression>(output, factors[position].alias);
	}

	void EndpointCondition(idx_t edge, const PropertyGraphEndpoint &endpoint, idx_t vertex,
	                       std::vector<std::vector<ElementOutput>> &outputs, std::vector<std::unique_ptr<ParsedExpression>> &conditions) {
		auto &source = key_sources[vertex];
		const auto promised = source.endpoint == &endpoint && source.edge == edge;
		if (promised && stepping) {
			return;
		}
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
			optional_idx closure;
			bool promised = true;
			for (idx_t edge = 0; edge < factors.size(); ++edge) {
				if (!IsEdge(factors[edge].kind) || (factors[edge].source.GetIndex() != vertex &&
				                                    factors[edge].destination.GetIndex() != vertex)) {
					continue;
				}
				if (factors[edge].closure) {
					const auto shape = Shape(path, edge);
					if (!closure.IsValid() && shape.traverses && !shape.tagged) {
						closure = edge;
					}
					continue;
				}
				auto endpoint = promised ? EndpointOf(path, edge, vertex) : nullptr;
				if (!endpoint || !endpoint->same_types) {
					chosen.endpoint = nullptr;
					promised = false;
					continue;
				}
				if (!chosen.endpoint) {
					chosen = {edge, endpoint};
				}
			}
			if (chosen.endpoint && ReadsOnly(outputs[vertex], chosen.endpoint->references)) {
				key_sources[vertex] = chosen;
			} else if (closure.IsValid() && ReadsOnly(outputs[vertex], elements[path[vertex]].key)) {
				key_sources[vertex].closure = closure;
			}
		}
		for (auto &identity : identities) {
			auto &keys = elements[path[identity.left]].key;
			auto &left = key_sources[identity.left];
			auto &right = key_sources[identity.right];
			if (!right.endpoint && !ReadsKeyFrom(identity.left, identity.right) &&
			    ReadsOnly(outputs[identity.right], keys)) {
				right.vertex = identity.left;
			} else if (!left.endpoint && !left.vertex.IsValid() && ReadsOnly(outputs[identity.left], keys)) {
				left.vertex = identity.right;
			}
		}
	}

	bool ReadsKeyFrom(idx_t vertex, idx_t source) const {
		for (optional_idx at = vertex; at.IsValid(); at = key_sources[at.GetIndex()].vertex) {
			if (at.GetIndex() == source) {
				return true;
			}
		}
		return false;
	}

	static bool ReadsOnly(const std::vector<ElementOutput> &outputs, const std::vector<Identifier> &columns) {
		return absl::c_all_of(outputs, [&](const ElementOutput &output) {
			return output.key.starts_with("k:") && absl::c_any_of(columns, [&](const Identifier &column) {
				return output.key.compare(2, std::string::npos, Text(column)) == 0;
			});
		});
	}

	static void Conjuncts(std::unique_ptr<ParsedExpression> expression, std::vector<std::unique_ptr<ParsedExpression>> &result) {
		if (expression->GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
			result.push_back(std::move(expression));
			return;
		}
		for (auto &child : expression->Cast<ConjunctionExpression>().GetChildrenMutable()) {
			Conjuncts(std::move(child), result);
		}
	}

	void RestrictPath(const std::vector<idx_t> &path, std::vector<std::vector<ElementOutput>> &outputs,
	                  std::vector<std::unique_ptr<ParsedExpression>> &conditions) {
		const auto mode = ref.path_patterns[0].mode;
		if (mode == GraphPathMode::WALK) {
			return;
		}
		const auto trail = mode == GraphPathMode::TRAIL;
		auto &order = trail ? edge_order : vertex_order;
		for (idx_t i = 0; i < order.size(); ++i) {
			for (idx_t j = i + 1; j < order.size(); ++j) {
				if (factors[order[i]].closure || factors[order[j]].closure) {
					continue;
				}
				if (mode == GraphPathMode::SIMPLE && !i && j + 1 == order.size()) {
					continue;
				}
				const auto same = order[i] == order[j];
				if (!same && path[order[i]] != path[order[j]]) {
					continue;
				}
				std::vector<std::unique_ptr<ParsedExpression>> either;
				if (!trail) {
					if (auto one = Coincide(path, i, j)) {
						either.push_back(std::move(one));
					}
					auto first = mode == GraphPathMode::SIMPLE ? Coincide(path, 0, i) : nullptr;
					auto last = first ? Coincide(path, j, order.size() - 1) : nullptr;
					if (last) {
						std::vector<std::unique_ptr<ParsedExpression>> ends;
						ends.push_back(std::move(first));
						ends.push_back(std::move(last));
						either.push_back(All(ExpressionType::CONJUNCTION_AND, std::move(ends)));
					}
				}
				if (same) {
					either.push_back(ConstantExpression::Boolean(false));
				} else {
					for (auto &column : elements[path[order[i]]].key) {
						either.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_DISTINCT_FROM,
						                                                 KeyReference(order[i], outputs, column),
						                                                 KeyReference(order[j], outputs, column)));
					}
				}
				conditions.push_back(All(ExpressionType::CONJUNCTION_OR, std::move(either)));
			}
		}
		for (idx_t i = 0; i < edge_order.size(); ++i) {
			const auto closure = edge_order[i];
			if (!factors[closure].closure) {
				continue;
			}
			const auto shape = Shape(path, closure);
			if (!shape.traverses) {
				continue;
			}
			const auto tables = TrackedTables(closure, shape);
			for (auto position : order) {
				if (!factors[position].closure && absl::c_linear_search(tables, path[position])) {
					conditions.push_back(Not(Call("list_contains", ClosureList(closure, path[position]),
					                              KeyStruct(position, path, outputs))));
				}
			}
			for (idx_t j = i + 1; j < edge_order.size(); ++j) {
				const auto other = edge_order[j];
				if (!factors[other].closure) {
					continue;
				}
				const auto other_shape = Shape(path, other);
				if (!other_shape.traverses) {
					continue;
				}
				for (auto table : TrackedTables(other, other_shape)) {
					if (absl::c_linear_search(tables, table)) {
						conditions.push_back(
						    Not(Call("list_has_any", ClosureList(closure, table), ClosureList(other, table))));
					}
				}
			}
		}
	}

	std::unique_ptr<ParsedExpression> ClosureList(idx_t closure, idx_t table) const {
		return std::make_unique<ColumnRefExpression>(Numbered("l", table), factors[closure].alias);
	}

	std::unique_ptr<ParsedExpression> Coincide(const std::vector<idx_t> &path, idx_t first, idx_t last) const {
		if (first == last) {
			return ConstantExpression::Boolean(true);
		}
		std::unique_ptr<ParsedExpression> length;
		for (idx_t i = first; i < last; ++i) {
			if (!factors[edge_order[i]].closure) {
				return nullptr;
			}
			auto part = ClosureLength(edge_order[i], path);
			length = length ? Call("+", std::move(length), std::move(part)) : std::move(part);
		}
		return Equal(std::move(length), BigInt(0));
	}

	bool Spanning() const {
		return ref.path_patterns[0].mode == GraphPathMode::SIMPLE &&
		       absl::c_all_of(edge_order, [&](idx_t edge) { return factors[edge].closure; });
	}

	bool SameVertex(const Identity &identity) const {
		auto &left = key_sources[identity.left].vertex;
		auto &right = key_sources[identity.right].vertex;
		return (left.IsValid() && left.GetIndex() == identity.right) ||
		       (right.IsValid() && right.GetIndex() == identity.left);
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
		node->from_table = Table(element);
		return Scan(std::move(node), factors[position].alias);
	}

	static std::unique_ptr<TableRef> Table(const PropertyGraphElement &element) {
		auto table = std::make_unique<BaseTableRef>();
		table->SetQualifiedName(element.table);
		return std::move(table);
	}

	std::unique_ptr<TableRef> Scan(std::unique_ptr<QueryNode> node, const Identifier &alias) {
		std::vector<LogicalType> types;
		return Scan(std::move(node), alias, types);
	}

	std::unique_ptr<TableRef> Scan(std::unique_ptr<QueryNode> node, const Identifier &alias, std::vector<LogicalType> &types) {
		auto statement = std::make_unique<SelectStatement>();
		statement->node = std::move(node);
		auto subquery = std::make_unique<SubqueryRef>(std::move(statement), alias);
		if (!binder) {
			return std::move(subquery);
		}
		auto element_binder = Binder::CreateBinder(context, binder);
		element_binder->BindStoredDefinition();
		if (!binder->ActsAs().IsSystem()) {
			element_binder->acting.privileges = binder->acting.current_user;
		}
		auto bound = element_binder->Bind(static_cast<TableRef &>(*subquery));
		types = bound.types;
		for (auto &binding : element_binder->bind_context.GetBindingsList()) {
			binding->SetHidden();
		}
		return std::make_unique<BoundRefWrapper>(std::move(bound), std::move(element_binder));
	}

	std::unique_ptr<QueryNode> PathQuery(const std::vector<idx_t> &path) {
		current = &path;
		key_sources.assign(factors.size(), {});
		std::vector<std::vector<ElementOutput>> needed(factors.size());
		auto generated_before = generated;
		BuildPath(path, needed);
		generated = generated_before;
		ChooseKeySources(path, needed);
		std::vector<std::vector<ElementOutput>> outputs(factors.size());
		auto node = BuildPath(path, outputs);
		std::unique_ptr<TableRef> from;
		auto add = [&](std::unique_ptr<TableRef> next) {
			if (!from) {
				from = std::move(next);
				return;
			}
			auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
			join->left = std::move(from);
			join->right = std::move(next);
			from = std::move(join);
		};
		for (idx_t i = 0; i < factors.size(); ++i) {
			if (factors[i].closure) {
				const auto shape = Shape(path, i);
				if (shape.traverses) {
					add(ClosureRef(i, path, shape));
				}
				continue;
			}
			auto element = ElementRef(i, elements[path[i]], outputs[i]);
			auto &source = key_sources[i];
			if (!source.endpoint && !source.vertex.IsValid() && !source.closure.IsValid()) {
				add(std::move(element));
			}
		}
		node->from_table = std::move(from);
		return std::move(node);
	}

	std::vector<std::unique_ptr<ParsedExpression>> OwnConditions(idx_t vertex, const std::vector<idx_t> &path) {
		std::vector<std::unique_ptr<ParsedExpression>> result;
		for (auto &condition : factors[vertex].where_clauses) {
			result.push_back(condition->Copy());
		}
		auto &variable = factors[vertex].variable;
		if (!variable.empty() && (vertex == vertex_order.front() || vertex == vertex_order.back())) {
			for (idx_t i = 0; i < wheres.size(); ++i) {
				if (prefilters[i] && RefersOnlyTo(*wheres[i], variable)) {
					result.push_back(wheres[i]->Copy());
				}
			}
		}
		for (auto &condition : result) {
			InlineProperties(condition, vertex, path);
		}
		return result;
	}

	bool RefersOnlyTo(const ParsedExpression &expression, const Identifier &variable) const {
		if (auto found = PropertyVariable(expression)) {
			return *found == variable;
		}
		bool result = true;
		ParsedExpressionIterator::EnumerateChildren(
		    expression, [&](const ParsedExpression &child) { result = result && RefersOnlyTo(child, variable); });
		return result;
	}

	static Identifier Numbered(std::string_view prefix, idx_t index) {
		return Identifier(absl::StrCat(prefix, index));
	}

	static std::unique_ptr<ParsedExpression> TypedNull(const std::vector<LogicalType> &types, idx_t index) {
		if (index < types.size()) {
			return std::make_unique<CastExpression>(types[index], ConstantExpression::Null());
		}
		return ConstantExpression::Null();
	}

	static std::unique_ptr<ParsedExpression> Same(bool null_safe, std::unique_ptr<ParsedExpression> left,
	                                         std::unique_ptr<ParsedExpression> right) {
		return std::make_unique<ComparisonExpression>(null_safe ? ExpressionType::COMPARE_NOT_DISTINCT_FROM
		                                                 : ExpressionType::COMPARE_EQUAL,
		                                       std::move(left), std::move(right));
	}

	static std::unique_ptr<ParsedExpression> Not(std::unique_ptr<ParsedExpression> condition) {
		return std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_NOT, std::move(condition));
	}

	static std::unique_ptr<ParsedExpression> Case(std::unique_ptr<ParsedExpression> when, std::unique_ptr<ParsedExpression> then,
	                                         std::unique_ptr<ParsedExpression> otherwise) {
		auto result = std::make_unique<CaseExpression>();
		auto &check = result->CaseChecksMutable().emplace_back();
		check.when_expr = std::move(when);
		check.then_expr = std::move(then);
		result->ElseMutable() = std::move(otherwise);
		return std::move(result);
	}

	static std::unique_ptr<ParsedExpression> WalkStruct(const Identifier &walks, std::string_view prefix, idx_t offset,
	                                               idx_t width) {
		std::vector<FunctionArgument> fields;
		for (idx_t k = 0; k < width; ++k) {
			fields.emplace_back(Numbered("k", k), std::make_unique<ColumnRefExpression>(Numbered(prefix, offset + k), walks));
		}
		return FunctionExpression::Builtin(Identifier("struct_pack"), std::move(fields));
	}

	std::unique_ptr<ParsedExpression> KeyStruct(idx_t position, const std::vector<idx_t> &path,
	                                       std::vector<std::vector<ElementOutput>> &outputs) {
		std::vector<FunctionArgument> fields;
		auto &key = elements[path[position]].key;
		for (idx_t i = 0; i < key.size(); ++i) {
			fields.emplace_back(Numbered("k", i), KeyReference(position, outputs, key[i]));
		}
		return FunctionExpression::Builtin(Identifier("struct_pack"), std::move(fields));
	}

	std::vector<idx_t> TrackedTables(idx_t closure, const ClosureShape &shape) const {
		const auto mode = ref.path_patterns[0].mode;
		std::vector<idx_t> result;
		if (mode == GraphPathMode::WALK) {
			return result;
		}
		for (auto &step : factors[closure].steps) {
			if (!shape.within[step.start] || !shape.within[step.end]) {
				continue;
			}
			for (auto table : mode == GraphPathMode::TRAIL ? step.edges : step.vertices) {
				if (!absl::c_linear_search(result, table)) {
					result.push_back(table);
				}
			}
		}
		absl::c_sort(result);
		return result;
	}

	static std::unique_ptr<ParsedExpression> Ref(Identifier column, const Identifier &table) {
		return std::make_unique<ColumnRefExpression>(std::move(column), table);
	}

	template <typename... Arguments>
	static std::unique_ptr<ParsedExpression> Call(std::string_view name, Arguments... arguments) {
		std::vector<std::unique_ptr<ParsedExpression>> children;
		(children.push_back(std::move(arguments)), ...);
		return FunctionExpression::Builtin(Identifier(name), std::move(children));
	}

	static std::unique_ptr<ParsedExpression> Equal(std::unique_ptr<ParsedExpression> left, std::unique_ptr<ParsedExpression> right) {
		return std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, std::move(left), std::move(right));
	}

	static std::unique_ptr<ParsedExpression> Coalesce(std::unique_ptr<ParsedExpression> value, std::unique_ptr<ParsedExpression> other) {
		return std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(value), std::move(other));
	}

	static std::unique_ptr<ParsedExpression> NotExists(std::unique_ptr<SelectNode> node) {
		auto statement = std::make_unique<SelectStatement>();
		statement->node = std::move(node);
		auto exists = std::make_unique<SubqueryExpression>();
		exists->GetSubqueryTypeMutable() = SubqueryType::EXISTS;
		exists->SubqueryMutable() = std::move(statement);
		return std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_NOT, std::move(exists));
	}

	static std::unique_ptr<TableRef> Named(const Identifier &name, const Identifier &alias, bool recurring) {
		auto table = std::make_unique<BaseTableRef>();
		if (recurring) {
			table->SetQualifiedName(Identifier(), Identifier("recurring"), name);
		} else {
			table->SetQualifiedName(QualifiedName(name));
		}
		table->alias = alias;
		return std::move(table);
	}

	static std::unique_ptr<TableRef> Derived(std::unique_ptr<QueryNode> node, const Identifier &alias) {
		auto statement = std::make_unique<SelectStatement>();
		statement->node = std::move(node);
		return std::make_unique<SubqueryRef>(std::move(statement), alias);
	}

	static std::unique_ptr<TableRef> DerivedAs(std::unique_ptr<QueryNode> node, std::vector<Identifier> columns,
	                                      const Identifier &alias) {
		auto result = Derived(std::move(node), alias);
		result->column_name_alias = std::move(columns);
		return result;
	}

	static std::unique_ptr<TableRef> Join(std::unique_ptr<TableRef> left, std::unique_ptr<TableRef> right,
	                                 std::vector<std::unique_ptr<ParsedExpression>> conditions, JoinType type) {
		auto join = std::make_unique<JoinRef>(JoinRefType::REGULAR);
		join->left = std::move(left);
		join->right = std::move(right);
		join->condition = All(ExpressionType::CONJUNCTION_AND, std::move(conditions));
		join->type = type;
		return std::move(join);
	}

	static std::vector<Identifier> PairColumns(const ClosureSpec &spec) {
		std::vector<Identifier> result;
		for (idx_t k = 0; k < spec.width; ++k) {
			result.push_back(Numbered("a", k));
		}
		if (spec.tagged) {
			result.emplace_back("t");
		}
		for (idx_t s = 0; s < spec.slots; ++s) {
			result.push_back(Numbered("v", s));
		}
		return result;
	}

	static std::vector<std::unique_ptr<ParsedExpression>> Columns(const std::vector<Identifier> &names, const Identifier &table) {
		std::vector<std::unique_ptr<ParsedExpression>> result;
		for (auto &name : names) {
			result.push_back(Ref(name, table));
		}
		return result;
	}

	static std::vector<std::unique_ptr<ParsedExpression>> SeedPair(const ClosureSpec &spec, const Identifier &seeds) {
		std::vector<std::unique_ptr<ParsedExpression>> result;
		for (idx_t k = 0; k < spec.width; ++k) {
			result.push_back(Ref(Numbered("k", k), seeds));
		}
		if (spec.tagged) {
			result.push_back(ConstantExpression::Integer(NumericCast<int64_t>(spec.origin)));
		}
		const auto offset = spec.offsets[spec.origin];
		for (idx_t s = 0; s < spec.slots; ++s) {
			if (s >= offset && s < offset + spec.width) {
				result.push_back(Ref(Numbered("k", s - offset), seeds));
			} else {
				result.push_back(TypedNull(spec.slot_types, s));
			}
		}
		return result;
	}

	static std::vector<std::unique_ptr<ParsedExpression>> NextPair(const ClosureSpec &spec, const Identifier &walks,
	                                                     const Identifier &edges) {
		std::vector<std::unique_ptr<ParsedExpression>> result;
		for (idx_t k = 0; k < spec.width; ++k) {
			result.push_back(Ref(Numbered("a", k), walks));
		}
		if (spec.tagged) {
			result.push_back(Ref(Identifier("qt"), edges));
		}
		for (idx_t s = 0; s < spec.slots; ++s) {
			result.push_back(Ref(Numbered("q", s), edges));
		}
		return result;
	}

	static std::vector<std::unique_ptr<ParsedExpression>> Extends(const ClosureSpec &spec, const Identifier &walks,
	                                                    const Identifier &edges) {
		std::vector<std::unique_ptr<ParsedExpression>> result;
		if (spec.tagged) {
			result.push_back(Equal(Ref(Identifier("pt"), edges), Ref(Identifier("t"), walks)));
		}
		for (idx_t s = 0; s < spec.slots; ++s) {
			result.push_back(Same(spec.mixed, Ref(Numbered("p", s), edges), Ref(Numbered("v", s), walks)));
		}
		if (spec.limit.IsValid()) {
			result.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_LESSTHAN,
			                                                 Ref(Identifier("len"), walks),
			                                                 BigInt(NumericCast<int64_t>(spec.limit.GetIndex()))));
		}
		return result;
	}

	static std::vector<std::unique_ptr<ParsedExpression>> SamePair(const ClosureSpec &spec, const Identifier &state,
	                                                     std::vector<std::unique_ptr<ParsedExpression>> pair) {
		const auto columns = PairColumns(spec);
		const auto first_slot = spec.width + (spec.tagged ? 1 : 0);
		std::vector<std::unique_ptr<ParsedExpression>> result;
		for (idx_t i = 0; i < columns.size(); ++i) {
			result.push_back(Same(spec.mixed && i >= first_slot, Ref(columns[i], state), std::move(pair[i])));
		}
		return result;
	}

	static std::unique_ptr<ParsedExpression> EmptyPayload(const ClosureSpec &spec) {
		std::vector<FunctionArgument> fields;
		for (idx_t i = 0; i < spec.payloads; ++i) {
			auto list = Call("list_value");
			if (i < spec.payload_types.size()) {
				list = std::make_unique<CastExpression>(LogicalType::LIST(spec.payload_types[i]), std::move(list));
			}
			fields.emplace_back(Numbered("x", i), std::move(list));
		}
		return FunctionExpression::Builtin(Identifier("struct_pack"), std::move(fields));
	}

	static std::unique_ptr<ParsedExpression> NextPayload(const ClosureSpec &spec, const Identifier &walks,
	                                                const Identifier &edges) {
		std::vector<FunctionArgument> fields;
		for (idx_t i = 0; i < spec.payloads; ++i) {
			auto list = Call("struct_extract", Ref(Identifier("g"), walks), ConstantExpression::String(absl::StrCat("x", i)));
			auto value = Ref(Numbered("x", i), edges);
			fields.emplace_back(Numbered("x", i), spec.backward ? Call("list_prepend", std::move(value), std::move(list))
			                                                    : Call("list_append", std::move(list), std::move(value)));
		}
		return FunctionExpression::Builtin(Identifier("struct_pack"), std::move(fields));
	}

	static void Recurse(SelectNode &holder, const Identifier &name, std::vector<Identifier> columns, idx_t keys,
	                    std::unique_ptr<QueryNode> seed, std::unique_ptr<QueryNode> step) {
		auto recursive = std::make_unique<RecursiveCTENode>();
		recursive->ctename = name;
		recursive->union_all = !keys;
		recursive->aliases = columns;
		recursive->left = std::move(seed);
		recursive->right = std::move(step);
		auto info = std::make_unique<CommonTableExpressionInfo>();
		for (idx_t i = 0; i < keys; ++i) {
			recursive->key_targets.push_back(std::make_unique<ColumnRefExpression>(columns[i]));
			info->key_targets.push_back(std::make_unique<ColumnRefExpression>(columns[i]));
		}
		info->aliases = std::move(columns);
		info->query_node = std::move(recursive);
		holder.cte_map.map.insert(Identifier(name), std::move(info));
	}

	std::vector<LogicalType> KeyTypes(idx_t vertex) {
		auto keys = std::make_unique<SelectNode>();
		for (auto &column : elements[vertex].key) {
			keys->select_list.push_back(std::make_unique<ColumnRefExpression>(column));
		}
		keys->from_table = Table(elements[vertex]);
		std::vector<LogicalType> result;
		Scan(std::move(keys), Fresh(), result);
		return result;
	}

	void LayOutSlots(ClosureSpec &spec, const ClosureShape &shape) {
		spec.offsets.assign(elements.size(), 0);
		std::vector<std::vector<LogicalType>> groups;
		std::vector<idx_t> starts;
		for (idx_t i = 0; i < elements.size(); ++i) {
			if (!shape.within[i]) {
				continue;
			}
			auto types = binder ? KeyTypes(i) : std::vector<LogicalType>();
			auto found = binder ? absl::c_find(groups, types) : groups.end();
			if (found == groups.end()) {
				starts.push_back(spec.slots);
				spec.slots += elements[i].key.size();
				for (idx_t k = 0; k < types.size(); ++k) {
					spec.slot_types.push_back(types[k]);
				}
				groups.push_back(std::move(types));
				found = groups.end() - 1;
			}
			spec.offsets[i] = starts[found - groups.begin()];
		}
		spec.mixed = groups.size() > 1;
	}

	std::unique_ptr<TableRef> Seeds(const ClosureSpec &spec, const std::vector<idx_t> &path, const Identifier &alias) {
		auto &vertex = elements[spec.origin];
		auto node = std::make_unique<SelectNode>();
		for (idx_t k = 0; k < spec.width; ++k) {
			node->select_list.push_back(std::make_unique<ColumnRefExpression>(vertex.key[k]));
			node->select_list.back()->SetAlias(Numbered("k", k));
		}
		auto conditions = OwnConditions(spec.seed, path);
		if (!conditions.empty()) {
			node->where_clause = All(ExpressionType::CONJUNCTION_AND, std::move(conditions));
		}
		node->from_table = Table(vertex);
		return Scan(std::move(node), alias);
	}

	std::unique_ptr<TableRef> Edges(ClosureSpec &spec, const ClosureShape &shape, const Identifier &alias) {
		auto &factor = factors[spec.closure];
		std::vector<std::unique_ptr<QueryNode>> uses;
		const auto along = factor.kind != GraphElementPatternKind::EDGE_LEFT;
		const auto within =
		    spec.mode == GraphPathMode::SIMPLE && !spec.spanning ? GraphPathMode::ACYCLIC : spec.mode;
		auto use = [&](bool reversed) {
			const auto steps = Fresh();
			const std::string_view from = reversed ? "q" : "p";
			const std::string_view to = reversed ? "p" : "q";
			auto node = std::make_unique<SelectNode>();
			auto add = [&](Identifier source, Identifier name) {
				node->select_list.push_back(Ref(std::move(source), steps));
				node->select_list.back()->SetAlias(std::move(name));
			};
			std::vector<std::unique_ptr<ParsedExpression>> differs;
			auto differ = [&](Identifier left, Identifier right) {
				differs.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_DISTINCT_FROM,
				                                                  Ref(std::move(left), steps),
				                                                  Ref(std::move(right), steps)));
			};
			if (spec.tagged) {
				add(Identifier(absl::StrCat(from, "t")), Identifier("pt"));
				add(Identifier(absl::StrCat(to, "t")), Identifier("qt"));
				differ(Identifier("pt"), Identifier("qt"));
			}
			for (idx_t s = 0; s < spec.slots; ++s) {
				add(Numbered(from, s), Numbered("p", s));
				add(Numbered(to, s), Numbered("q", s));
				differ(Numbered("p", s), Numbered("q", s));
			}
			for (idx_t i = 0; i < spec.payloads; ++i) {
				add(Numbered("x", i), Numbered("x", i));
			}
			for (auto table : spec.tables) {
				if (spec.mode == GraphPathMode::TRAIL) {
					add(Numbered("trk", table), Numbered("trk", table));
					continue;
				}
				node->select_list.push_back(Call("list_concat", Ref(Numbered("mid", table), steps),
				                                 Ref(Numbered(reversed ? "beg" : "end", table), steps)));
				node->select_list.back()->SetAlias(Numbered("new", table));
				if (spec.interior) {
					add(Numbered("mid", table), Numbered("mid", table));
				}
			}
			if (reversed && factor.kind == GraphElementPatternKind::EDGE_ANY) {
				node->where_clause = All(ExpressionType::CONJUNCTION_OR, std::move(differs));
			}
			node->from_table = Derived(StepRelation(factor, shape.within, within, spec), steps);
			uses.push_back(std::move(node));
		};
		if (factor.kind == GraphElementPatternKind::EDGE_ANY || along != spec.backward) {
			use(false);
		}
		if (factor.kind == GraphElementPatternKind::EDGE_ANY || along == spec.backward) {
			use(true);
		}
		std::vector<LogicalType> types;
		auto result = Scan(Union(std::move(uses)), alias, types);
		if (binder && spec.payload_types.empty() && spec.list_types.empty()) {
			const auto payloads = types.begin() + NumericCast<int64_t>((spec.tagged ? 2 : 0) + 2 * spec.slots);
			const auto lists = payloads + NumericCast<int64_t>(spec.payloads);
			spec.payload_types.assign(payloads, lists);
			spec.list_types.assign(lists, types.end());
		}
		return result;
	}

	std::unique_ptr<TableRef> Counts(const ClosureSpec &spec, const Identifier &name, const Identifier &alias) {
		auto node = std::make_unique<SelectNode>();
		GroupingSet grouping;
		for (auto &column : PairColumns(spec)) {
			grouping.insert(ProjectionIndex(node->select_list.size()));
			node->groups.group_expressions.push_back(std::make_unique<ColumnRefExpression>(column));
			node->select_list.push_back(std::make_unique<ColumnRefExpression>(column));
		}
		node->groups.grouping_sets.push_back(std::move(grouping));
		node->select_list.push_back(Call("count_star"));
		node->select_list.back()->SetAlias(Identifier("cnt"));
		node->from_table = Named(name, Fresh(), true);
		return Derived(std::move(node), alias);
	}

	Identifier OneClosure(ClosureSpec &spec, const ClosureShape &shape, const std::vector<idx_t> &path, SelectNode &holder) {
		const auto name = Fresh();
		const auto walks = Fresh();
		const auto edges = Fresh();
		const auto seen = Fresh();
		const auto seeds = Fresh();
		auto columns = PairColumns(spec);
		const auto keys = columns.size();
		columns.emplace_back("len");
		if (spec.payloads) {
			columns.emplace_back("g");
		}

		auto extend = [&](std::unique_ptr<TableRef> walked, bool recursive) {
			auto node = std::make_unique<SelectNode>();
			auto product = std::make_unique<JoinRef>(JoinRefType::CROSS);
			product->left = std::move(walked);
			product->right = Edges(spec, shape, edges);
			node->from_table = std::move(product);
			GroupingSet grouping;
			for (auto &key : NextPair(spec, walks, edges)) {
				grouping.insert(ProjectionIndex(node->select_list.size()));
				node->groups.group_expressions.push_back(key->Copy());
				node->select_list.push_back(std::move(key));
			}
			node->groups.grouping_sets.push_back(std::move(grouping));
			node->select_list.push_back(Call("+", Call("min", Ref(Identifier("len"), walks)), BigInt(1)));
			if (spec.payloads) {
				node->select_list.push_back(Call("any_value", NextPayload(spec, walks, edges)));
			}
			auto conditions = Extends(spec, walks, edges);
			if (recursive) {
				auto unseen = std::make_unique<SelectNode>();
				unseen->select_list.push_back(ConstantExpression::Integer(1));
				unseen->from_table = Named(name, seen, true);
				unseen->where_clause =
				    All(ExpressionType::CONJUNCTION_AND, SamePair(spec, seen, NextPair(spec, walks, edges)));
				conditions.push_back(NotExists(std::move(unseen)));
			}
			node->where_clause = All(ExpressionType::CONJUNCTION_AND, std::move(conditions));
			return node;
		};
		auto step = extend(Named(name, walks, false), true);

		auto first = std::make_unique<SelectNode>();
		first->from_table = Seeds(spec, path, seeds);
		first->select_list = SeedPair(spec, seeds);
		first->select_list.push_back(BigInt(0));
		if (spec.payloads) {
			first->select_list.push_back(EmptyPayload(spec));
		}
		std::unique_ptr<QueryNode> seed = std::move(first);
		for (idx_t i = 0; i < spec.lower; ++i) {
			seed = extend(DerivedAs(std::move(seed), columns, walks), false);
		}
		Recurse(holder, name, std::move(columns), keys, std::move(seed), std::move(step));
		return name;
	}

	Identifier CountedClosure(ClosureSpec &spec, const ClosureShape &shape, const std::vector<idx_t> &path,
	                          SelectNode &holder, idx_t limit) {
		const auto name = Fresh();
		const auto walks = Fresh();
		const auto edges = Fresh();
		const auto counts = Fresh();
		const auto candidates = Fresh();
		const auto seeds = Fresh();
		const Identifier rank("rk");
		const Identifier length("len");
		const Identifier payload("g");
		auto columns = PairColumns(spec);
		columns.push_back(rank);
		const auto keys = columns.size();
		columns.push_back(length);
		if (spec.payloads) {
			columns.push_back(payload);
		}

		auto extend = [&](std::unique_ptr<TableRef> walked, bool recursive) {
			auto found = std::make_unique<SelectNode>();
			auto window = std::make_unique<WindowExpression>("", "", "row_number");
			window->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
			window->WindowEndMutable() = WindowBoundary::CURRENT_ROW_RANGE;
			auto pair = NextPair(spec, walks, edges);
			for (idx_t i = 0; i < pair.size(); ++i) {
				window->PartitionsMutable().push_back(pair[i]->Copy());
				pair[i]->SetAlias(columns[i]);
				found->select_list.push_back(std::move(pair[i]));
			}
			auto from = Join(std::move(walked), Edges(spec, shape, edges), Extends(spec, walks, edges), JoinType::INNER);
			if (recursive) {
				found->select_list.push_back(
				    Call("+", Coalesce(Ref(Identifier("cnt"), counts), BigInt(0)), std::move(window)));
				from = Join(std::move(from), Counts(spec, name, counts),
				            SamePair(spec, counts, NextPair(spec, walks, edges)), JoinType::LEFT);
			} else {
				found->select_list.push_back(std::move(window));
			}
			found->select_list.back()->SetAlias(rank);
			found->select_list.push_back(Call("+", Ref(length, walks), BigInt(1)));
			found->select_list.back()->SetAlias(length);
			if (spec.payloads) {
				found->select_list.push_back(NextPayload(spec, walks, edges));
				found->select_list.back()->SetAlias(payload);
			}
			found->from_table = std::move(from);
			auto node = std::make_unique<SelectNode>();
			node->select_list = Columns(columns, candidates);
			node->from_table = Derived(std::move(found), candidates);
			node->where_clause = std::make_unique<ComparisonExpression>(
			    ExpressionType::COMPARE_LESSTHANOREQUALTO, Ref(rank, candidates), BigInt(NumericCast<int64_t>(limit)));
			return node;
		};
		auto step = extend(Named(name, walks, false), true);

		auto first = std::make_unique<SelectNode>();
		first->from_table = Seeds(spec, path, seeds);
		first->select_list = SeedPair(spec, seeds);
		first->select_list.push_back(BigInt(1));
		first->select_list.push_back(BigInt(0));
		if (spec.payloads) {
			first->select_list.push_back(EmptyPayload(spec));
		}
		std::unique_ptr<QueryNode> seed = std::move(first);
		for (idx_t i = 0; i < spec.lower; ++i) {
			seed = extend(DerivedAs(std::move(seed), columns, walks), false);
		}
		Recurse(holder, name, std::move(columns), keys, std::move(seed), std::move(step));
		return name;
	}

	Identifier GroupedClosure(ClosureSpec &spec, const ClosureShape &shape, const std::vector<idx_t> &path,
	                          SelectNode &holder, idx_t limit) {
		const Identifier length("len");
		const auto pairs = PairColumns(spec);
		const auto lengths = Fresh();
		{
			const auto walks = Fresh();
			const auto edges = Fresh();
			const auto counts = Fresh();
			const auto candidates = Fresh();
			const auto seeds = Fresh();
			auto columns = pairs;
			columns.emplace_back("grp");
			const auto keys = columns.size();
			columns.push_back(length);
			auto extend = [&](std::unique_ptr<TableRef> walked, bool recursive) {
				auto found = std::make_unique<SelectNode>();
				auto pair = NextPair(spec, walks, edges);
				for (idx_t i = 0; i < pair.size(); ++i) {
					pair[i]->SetAlias(pairs[i]);
					found->select_list.push_back(std::move(pair[i]));
				}
				found->select_list.push_back(Call("+", Ref(length, walks), BigInt(1)));
				found->select_list.back()->SetAlias(length);
				found->modifiers.push_back(std::make_unique<DistinctModifier>());
				found->from_table =
				    Join(std::move(walked), Edges(spec, shape, edges), Extends(spec, walks, edges), JoinType::INNER);

				auto node = std::make_unique<SelectNode>();
				node->select_list = Columns(pairs, candidates);
				if (!recursive) {
					node->select_list.push_back(BigInt(1));
					node->select_list.push_back(Ref(length, candidates));
					node->from_table = Derived(std::move(found), candidates);
					return node;
				}
				node->select_list.push_back(Call("+", Coalesce(Ref(Identifier("cnt"), counts), BigInt(0)), BigInt(1)));
				node->select_list.push_back(Ref(length, candidates));
				node->from_table = Join(Derived(std::move(found), candidates), Counts(spec, lengths, counts),
				                        SamePair(spec, counts, Columns(pairs, candidates)), JoinType::LEFT);
				node->where_clause = std::make_unique<ComparisonExpression>(
				    ExpressionType::COMPARE_LESSTHAN, Coalesce(Ref(Identifier("cnt"), counts), BigInt(0)),
				    BigInt(NumericCast<int64_t>(limit)));
				return node;
			};
			auto step = extend(Named(lengths, walks, false), true);

			auto first = std::make_unique<SelectNode>();
			first->from_table = Seeds(spec, path, seeds);
			first->select_list = SeedPair(spec, seeds);
			first->select_list.push_back(BigInt(1));
			first->select_list.push_back(BigInt(0));
			std::unique_ptr<QueryNode> seed = std::move(first);
			for (idx_t i = 0; i < spec.lower; ++i) {
				seed = extend(DerivedAs(std::move(seed), columns, walks), false);
			}
			Recurse(holder, lengths, std::move(columns), keys, std::move(seed), std::move(step));
		}
		const auto name = Fresh();
		const auto walks = Fresh();
		const auto edges = Fresh();
		const auto allowed = Fresh();
		const auto seeds = Fresh();
		auto columns = pairs;
		columns.push_back(length);
		if (spec.payloads) {
			columns.emplace_back("g");
		}
		auto extend = [&](std::unique_ptr<TableRef> walked, bool recursive) {
			auto node = std::make_unique<SelectNode>();
			auto product = std::make_unique<JoinRef>(JoinRefType::CROSS);
			product->left = std::move(walked);
			product->right = Edges(spec, shape, edges);
			auto conditions = Extends(spec, walks, edges);
			if (recursive) {
				auto triple = std::make_unique<JoinRef>(JoinRefType::CROSS);
				triple->left = std::move(product);
				triple->right = Named(lengths, allowed, false);
				node->from_table = std::move(triple);
				for (auto &condition : SamePair(spec, allowed, NextPair(spec, walks, edges))) {
					conditions.push_back(std::move(condition));
				}
				conditions.push_back(Equal(Ref(length, allowed), Call("+", Ref(length, walks), BigInt(1))));
			} else {
				node->from_table = std::move(product);
			}
			node->select_list = NextPair(spec, walks, edges);
			node->select_list.push_back(Call("+", Ref(length, walks), BigInt(1)));
			if (spec.payloads) {
				node->select_list.push_back(NextPayload(spec, walks, edges));
			}
			node->where_clause = All(ExpressionType::CONJUNCTION_AND, std::move(conditions));
			return node;
		};
		auto step = extend(Named(name, walks, false), true);

		auto first = std::make_unique<SelectNode>();
		first->from_table = Seeds(spec, path, seeds);
		first->select_list = SeedPair(spec, seeds);
		first->select_list.push_back(BigInt(0));
		if (spec.payloads) {
			first->select_list.push_back(EmptyPayload(spec));
		}
		std::unique_ptr<QueryNode> seed = std::move(first);
		for (idx_t i = 0; i < spec.lower; ++i) {
			seed = extend(DerivedAs(std::move(seed), columns, walks), false);
		}
		Recurse(holder, name, std::move(columns), 0, std::move(seed), std::move(step));
		return name;
	}

	Identifier RestrictedClosure(ClosureSpec &spec, const ClosureShape &shape, const std::vector<idx_t> &path,
	                             SelectNode &holder) {
		const Identifier length("len");
		const auto name = Fresh();
		const auto walks = Fresh();
		const auto edges = Fresh();
		const auto seeds = Fresh();
		auto columns = PairColumns(spec);
		columns.push_back(length);
		if (spec.payloads) {
			columns.emplace_back("g");
		}
		for (auto table : spec.tables) {
			columns.push_back(Numbered("l", table));
		}

		auto started = [&] {
			return std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_GREATERTHAN, Ref(length, walks), BigInt(0));
		};
		auto extend = [&](std::unique_ptr<TableRef> walked) {
			auto step = std::make_unique<SelectNode>();
			auto product = std::make_unique<JoinRef>(JoinRefType::CROSS);
			product->left = std::move(walked);
			product->right = Edges(spec, shape, edges);
			step->from_table = std::move(product);
			step->select_list = NextPair(spec, walks, edges);
			step->select_list.push_back(Call("+", Ref(length, walks), BigInt(1)));
			if (spec.payloads) {
				step->select_list.push_back(NextPayload(spec, walks, edges));
			}
			auto conditions = Extends(spec, walks, edges);
			for (auto table : spec.tables) {
				const auto visited = Numbered("l", table);
				const auto found = Numbered(spec.mode == GraphPathMode::TRAIL ? "trk" : "new", table);
				conditions.push_back(Not(Call("list_has_any", Ref(visited, walks), Ref(found, edges))));
				if (spec.mode == GraphPathMode::TRAIL) {
					step->select_list.push_back(Call("list_concat", Ref(visited, walks), Ref(found, edges)));
				} else {
					auto next = Ref(visited, walks);
					if (shape.within[table]) {
						std::vector<std::unique_ptr<ParsedExpression>> passed;
						passed.push_back(started());
						if (spec.tagged) {
							passed.push_back(Equal(Ref(Identifier("t"), walks),
							                       ConstantExpression::Integer(NumericCast<int64_t>(table))));
						}
						next = Call("list_concat", std::move(next),
						            Case(All(ExpressionType::CONJUNCTION_AND, std::move(passed)),
						                 Call("list_value",
						                      WalkStruct(walks, "v", spec.offsets[table], elements[table].key.size())),
						                 Call("list_value")));
					}
					if (spec.interior) {
						next = Call("list_concat", std::move(next), Ref(Numbered("mid", table), edges));
					}
					step->select_list.push_back(std::move(next));
				}
			}
			if (spec.mode != GraphPathMode::TRAIL && absl::c_linear_search(spec.tables, spec.origin)) {
				if (!spec.spanning) {
					conditions.push_back(Not(Call("list_contains", Ref(Numbered("new", spec.origin), edges),
					                              WalkStruct(walks, "a", 0, spec.width))));
				} else if (spec.interior) {
					conditions.push_back(Not(Call("list_contains", Ref(Numbered("mid", spec.origin), edges),
					                              WalkStruct(walks, "a", 0, spec.width))));
				}
			}
			if (spec.spanning) {
				std::vector<std::unique_ptr<ParsedExpression>> closed;
				closed.push_back(started());
				std::vector<std::unique_ptr<ParsedExpression>> loop;
				if (spec.tagged) {
					closed.push_back(Equal(Ref(Identifier("t"), walks),
					                       ConstantExpression::Integer(NumericCast<int64_t>(spec.origin))));
					loop.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_DISTINCT_FROM,
					                                               Ref(Identifier("pt"), edges),
					                                               Ref(Identifier("qt"), edges)));
				}
				for (idx_t k = 0; k < spec.width; ++k) {
					closed.push_back(
					    Equal(Ref(Numbered("v", spec.offsets[spec.origin] + k), walks), Ref(Numbered("a", k), walks)));
				}
				for (idx_t s = 0; s < spec.slots; ++s) {
					loop.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_DISTINCT_FROM,
					                                               Ref(Numbered("p", s), edges),
					                                               Ref(Numbered("q", s), edges)));
				}
				conditions.push_back(Not(All(ExpressionType::CONJUNCTION_AND, std::move(closed))));
				loop.push_back(Equal(Ref(length, walks), BigInt(0)));
				conditions.push_back(All(ExpressionType::CONJUNCTION_OR, std::move(loop)));
			}
			step->where_clause = All(ExpressionType::CONJUNCTION_AND, std::move(conditions));
			return step;
		};
		auto step = extend(Named(name, walks, false));

		auto first = std::make_unique<SelectNode>();
		first->from_table = Seeds(spec, path, seeds);
		first->select_list = SeedPair(spec, seeds);
		first->select_list.push_back(BigInt(0));
		if (spec.payloads) {
			first->select_list.push_back(EmptyPayload(spec));
		}
		for (idx_t i = 0; i < spec.tables.size(); ++i) {
			auto empty = Call("list_value");
			const auto type = i * (spec.interior ? 2 : 1);
			if (type < spec.list_types.size()) {
				empty = std::make_unique<CastExpression>(spec.list_types[type], std::move(empty));
			}
			first->select_list.push_back(std::move(empty));
		}
		std::unique_ptr<QueryNode> seed = std::move(first);
		for (idx_t i = 0; i < spec.lower; ++i) {
			seed = extend(DerivedAs(std::move(seed), columns, walks));
		}
		Recurse(holder, name, std::move(columns), 0, std::move(seed), std::move(step));
		return name;
	}

	std::unique_ptr<TableRef> ClosureRef(idx_t closure, const std::vector<idx_t> &path, const ClosureShape &shape) {
		auto &factor = factors[closure];
		auto &prefix = ref.path_patterns[0];
		const auto near = NearVertex(closure);
		const auto far = FarVertex(closure);
		ClosureSpec spec;
		spec.closure = closure;
		spec.backward = OwnConditions(near, path).empty() && !OwnConditions(far, path).empty();
		spec.seed = spec.backward ? far : near;
		spec.origin = path[spec.seed];
		spec.target = path[spec.backward ? near : far];
		spec.width = elements[spec.origin].key.size();
		spec.tagged = shape.tagged;
		spec.payloads = factor.payloads.size();
		spec.mode = prefix.mode;
		spec.spanning = Spanning();
		spec.interior = prefix.mode != GraphPathMode::WALK && prefix.mode != GraphPathMode::TRAIL &&
		                absl::c_any_of(factor.steps, [](const StepShape &step) { return step.vertices.size() > 2; });
		spec.lower = factor.lower;
		spec.limit = factor.limit;
		spec.tables = TrackedTables(closure, shape);
		LayOutSlots(spec, shape);

		auto result = std::make_unique<SelectNode>();
		const auto name = [&] {
			if (prefix.mode != GraphPathMode::WALK || prefix.search == GraphPathSearch::ALL) {
				return RestrictedClosure(spec, shape, path, *result);
			}
			switch (prefix.search) {
			case GraphPathSearch::ALL_SHORTEST:
			case GraphPathSearch::SHORTEST_GROUP:
				return GroupedClosure(spec, shape, path, *result, prefix.search_count);
			default:
				return prefix.search_count > 1 ? CountedClosure(spec, shape, path, *result, prefix.search_count)
				                               : OneClosure(spec, shape, path, *result);
			}
		}();
		const auto walks = Fresh();
		auto side = [&](std::string_view alias, bool start) {
			const auto width = start ? spec.width : elements[spec.target].key.size();
			for (idx_t k = 0; k < width; ++k) {
				result->select_list.push_back(
				    Ref(start ? Numbered("a", k) : Numbered("v", spec.offsets[spec.target] + k), walks));
				result->select_list.back()->SetAlias(Numbered(alias, k));
			}
		};
		side("n", !spec.backward);
		side("f", spec.backward);
		result->select_list.push_back(Ref(Identifier("len"), walks));
		for (idx_t i = 0; i < spec.payloads; ++i) {
			result->select_list.push_back(
			    Call("struct_extract", Ref(Identifier("g"), walks), ConstantExpression::String(absl::StrCat("x", i))));
			result->select_list.back()->SetAlias(Numbered("g", i));
		}
		for (auto table : spec.tables) {
			result->select_list.push_back(Ref(Numbered("l", table), walks));
		}
		std::vector<std::unique_ptr<ParsedExpression>> reached;
		if (spec.tagged) {
			reached.push_back(
			    Equal(Ref(Identifier("t"), walks), ConstantExpression::Integer(NumericCast<int64_t>(spec.target))));
		}
		for (idx_t k = 0; k < elements[spec.target].key.size(); ++k) {
			reached.push_back(std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL,
			                                                Ref(Numbered("v", spec.offsets[spec.target] + k), walks)));
		}
		result->where_clause = All(ExpressionType::CONJUNCTION_AND, std::move(reached));
		result->from_table = Named(name, walks, false);
		return Derived(std::move(result), factor.alias);
	}

	void JoinClosure(idx_t closure, const std::vector<idx_t> &path, std::vector<std::vector<ElementOutput>> &outputs,
	                 std::vector<std::unique_ptr<ParsedExpression>> &conditions) {
		const auto near = NearVertex(closure);
		const auto far = FarVertex(closure);
		auto &near_key = elements[path[near]].key;
		auto &far_key = elements[path[far]].key;
		auto equal = [&](std::unique_ptr<ParsedExpression> left, std::unique_ptr<ParsedExpression> right) {
			conditions.push_back(
			    std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, std::move(left), std::move(right)));
		};
		if (!Shape(path, closure).traverses) {
			for (idx_t k = 0; near != far && k < near_key.size(); ++k) {
				equal(KeyReference(near, outputs, near_key[k]), KeyReference(far, outputs, far_key[k]));
			}
			return;
		}
		auto joined = [&](idx_t vertex) {
			auto &source = key_sources[vertex];
			return !source.endpoint && !source.vertex.IsValid() && source.closure.IsValid() &&
			       source.closure.GetIndex() == closure;
		};
		for (idx_t k = 0; k < near_key.size(); ++k) {
			if (near == far) {
				equal(ClosureColumn(closure, true, k), ClosureColumn(closure, false, k));
			}
			if (!joined(near)) {
				equal(KeyReference(near, outputs, near_key[k]), ClosureColumn(closure, true, k));
			}
		}
		for (idx_t k = 0; near != far && !joined(far) && k < far_key.size(); ++k) {
			equal(KeyReference(far, outputs, far_key[k]), ClosureColumn(closure, false, k));
		}
	}

	std::unique_ptr<SelectNode> BuildPath(const std::vector<idx_t> &path, std::vector<std::vector<ElementOutput>> &outputs) {
		std::vector<std::unique_ptr<ParsedExpression>> conditions;
		for (idx_t i = 0; i < factors.size(); ++i) {
			auto &factor = factors[i];
			if (factor.closure) {
				JoinClosure(i, path, outputs, conditions);
				continue;
			}
			if (IsEdge(factor.kind)) {
				auto &edge = elements[path[i]];
				auto source = factor.source.GetIndex();
				auto destination = factor.destination.GetIndex();
				auto orientation = Orient(path, i);
				std::vector<std::unique_ptr<ParsedExpression>> either;
				bool unconditional = false;
				auto direction = [&](idx_t from, idx_t to) {
					std::vector<std::unique_ptr<ParsedExpression>> both;
					EndpointCondition(i, edge.source, from, outputs, both);
					EndpointCondition(i, edge.destination, to, outputs, both);
					if (both.empty()) {
						unconditional = true;
						return;
					}
					either.push_back(All(ExpressionType::CONJUNCTION_AND, std::move(both)));
				};
				if (orientation.forward) {
					direction(source, destination);
				}
				if (orientation.reverse) {
					direction(destination, source);
				}
				D_ASSERT(unconditional || !either.empty());
				if (!unconditional) {
					conditions.push_back(All(ExpressionType::CONJUNCTION_OR, std::move(either)));
				}
			}
			for (auto &where : factor.where_clauses) {
				auto copy = where->Copy();
				ReplaceProperties(copy, path, outputs);
				conditions.push_back(std::move(copy));
			}
		}
		for (auto &identity : identities) {
			if (SameVertex(identity)) {
				continue;
			}
			for (auto &column : elements[path[identity.left]].key) {
				conditions.push_back(std::make_unique<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
				                                                     KeyReference(identity.left, outputs, column),
				                                                     KeyReference(identity.right, outputs, column)));
			}
		}
		for (auto &extra : extras) {
			auto condition = extra->Copy();
			ReplaceProperties(condition, path, outputs);
			conditions.push_back(std::move(condition));
		}
		RestrictPath(path, outputs, conditions);
		std::vector<std::unique_ptr<ParsedExpression>> kept;
		for (idx_t i = 0; i < wheres.size(); ++i) {
			auto conjunct = wheres[i]->Copy();
			ReplaceProperties(conjunct, path, outputs);
			(selecting && !prefilters[i] ? kept : conditions).push_back(std::move(conjunct));
		}
		auto node = std::make_unique<SelectNode>();
		for (idx_t i = 0; i < columns.size(); ++i) {
			auto column = columns[i]->Copy();
			ReplaceProperties(column, path, outputs);
			column->SetAlias(names[i]);
			node->select_list.push_back(std::move(column));
		}
		if (selecting) {
			auto add = [&](std::unique_ptr<ParsedExpression> expression, const Identifier &name) {
				expression->SetAlias(name);
				node->select_list.push_back(std::move(expression));
			};
			auto &start = elements[path[vertex_order.front()]].key;
			for (idx_t i = 0; i < start.size(); ++i) {
				add(KeyReference(vertex_order.front(), outputs, start[i]), start_names[i]);
			}
			auto &end = elements[path[vertex_order.back()]].key;
			for (idx_t i = 0; i < end.size(); ++i) {
				add(KeyReference(vertex_order.back(), outputs, end[i]), end_names[i]);
			}
			const auto fixed = absl::c_count_if(edge_order, [&](idx_t edge) { return !factors[edge].closure; });
			auto length = BigInt(fixed);
			for (auto edge : edge_order) {
				if (factors[edge].closure) {
					auto part = ClosureLength(edge, path);
					if (factors[edge].step_edges != 1) {
						part = Call("*", std::move(part), BigInt(NumericCast<int64_t>(factors[edge].step_edges)));
					}
					length = Call("+", std::move(length), std::move(part));
				}
			}
			add(std::move(length), length_name);
			add(kept.empty() ? ConstantExpression::Boolean(true) : All(ExpressionType::CONJUNCTION_AND, std::move(kept)),
			    keep_name);
		}
		if (stepping) {
			auto add = [&](idx_t vertex, std::string_view prefix) {
				node->select_list.push_back(ConstantExpression::Integer(NumericCast<int64_t>(path[vertex])));
				node->select_list.back()->SetAlias(Identifier(absl::StrCat(prefix, "t")));
				auto &key = elements[path[vertex]].key;
				const auto offset = slot_offsets[path[vertex]];
				for (idx_t s = 0; s < slots; ++s) {
					if (s >= offset && s < offset + key.size()) {
						node->select_list.push_back(KeyReference(vertex, outputs, key[s - offset]));
					} else {
						node->select_list.push_back(TypedNull(slot_types, s));
					}
					node->select_list.back()->SetAlias(Numbered(prefix, s));
				}
			};
			add(vertex_order.front(), "p");
			add(vertex_order.back(), "q");
			auto list = [&](std::string_view prefix, idx_t table, const std::vector<idx_t> &members) {
				std::vector<std::unique_ptr<ParsedExpression>> values;
				for (auto member : members) {
					if (path[member] == table) {
						values.push_back(KeyStruct(member, path, outputs));
					}
				}
				node->select_list.push_back(FunctionExpression::Builtin(Identifier("list_value"), std::move(values)));
				node->select_list.back()->SetAlias(Numbered(prefix, table));
			};
			std::vector<idx_t> inner;
			for (idx_t i = 1; i + 1 < vertex_order.size(); ++i) {
				inner.push_back(vertex_order[i]);
			}
			for (auto table : tracked) {
				if (tracking == GraphPathMode::TRAIL) {
					list("trk", table, edge_order);
					continue;
				}
				list("beg", table, {vertex_order.front()});
				list("mid", table, inner);
				list("end", table, {vertex_order.back()});
			}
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

	bool ClosureConnects(const std::vector<idx_t> &path, idx_t closure) const {
		if (factors[closure].lower) {
			return Shape(path, closure).traverses;
		}
		return Reach(factors[closure].pairs, path[NearVertex(closure)], true)[path[FarVertex(closure)]];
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
			if (factor.closure ? !ClosureConnects(path, i) : !Connects(path, i)) {
				return false;
			}
		}
		return absl::c_none_of(identities, [&](const Identity &identity) {
			return identity.left <= position && identity.right <= position && path[identity.left] != path[identity.right];
		});
	}

	void Enumerate(std::vector<idx_t> &path, idx_t position, absl::FunctionRef<void(const std::vector<idx_t> &)> leaf) {
		if (++enumerated % ENUMERATE_INTERRUPT_INTERVAL == 0) {
			context.InterruptCheck();
		}
		if (position == factors.size()) {
			leaf(path);
			return;
		}
		if (factors[position].closure) {
			path[position] = 0;
			if (ConnectsChosen(path, position)) {
				Enumerate(path, position + 1, leaf);
			}
			return;
		}
		for (auto candidate : factors[position].candidates) {
			path[position] = candidate;
			if (ConnectsChosen(path, position)) {
				Enumerate(path, position + 1, leaf);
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
		for (idx_t i = 0; i < columns.size(); ++i) {
			auto column = columns[i]->Copy();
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
	std::vector<Group> groups;
	std::vector<GraphElementPattern> shape;
	std::vector<std::unique_ptr<ParsedExpression>> nested_wheres;
	std::vector<GraphElementPattern> pattern;
	std::vector<std::unique_ptr<ParsedExpression>> columns;
	std::vector<std::unique_ptr<ParsedExpression>> wheres;
	std::vector<std::unique_ptr<ParsedExpression>> extras;
	std::vector<bool> prefilters;
	std::vector<PathFactor> factors;
	std::vector<Identity> identities;
	std::vector<idx_t> vertex_order;
	std::vector<idx_t> edge_order;
	std::vector<KeySource> key_sources;
	optional_ptr<const std::vector<idx_t>> current;
	std::vector<Identifier> names;
	std::vector<Identifier> column_names;
	std::vector<Identifier> start_names;
	std::vector<Identifier> end_names;
	Identifier length_name;
	Identifier keep_name;
	std::vector<Renamed> originals;
	GraphPathMode tracking = GraphPathMode::WALK;
	std::vector<idx_t> tracked;
	std::vector<idx_t> slot_offsets;
	std::vector<LogicalType> slot_types;
	idx_t slots = 0;
	bool selecting = false;
	bool stepping = false;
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
