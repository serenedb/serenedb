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
#include <absl/container/btree_map.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <compare>
#include <cstdint>
#include <functional>
#include <iterator>
#include <memory>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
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
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/drop.hpp"
#include "server/parser/common_table_expression_info.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/marked_name.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/recursive_cte.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/graph_calls.hpp"
#include "server/planner/graph_table_resolution.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/routine_body.hpp"

namespace duckdb {
namespace {

using irs::utils::CopyOf;
using sdb::catalog::GraphElement;
using sdb::catalog::GraphElementLabel;
using sdb::catalog::GraphEndpoint;
using sdb::catalog::GraphLabel;
using sdb::catalog::GraphLabelProperty;
using sdb::catalog::GraphProperty;
using sdb::catalog::Oid;
using sdb::catalog::PropertyGraphDefinition;

constexpr idx_t kEnumerateInterruptInterval = 1024;
constexpr idx_t kMaxUnrolledLength = 8;
constexpr idx_t kMaxTableSequences = 64;

class FunctionFinder final : public ExpressionBinder {
 public:
  using ExpressionBinder::Aggregates;
  using ExpressionBinder::ExpressionBinder;
  using ExpressionBinder::IsAggregate;

  bool RunsOnce(const ParsedExpression& expression) {
    if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY ||
        (expression.GetExpressionClass() == ExpressionClass::FUNCTION &&
         IsVolatile(downCast<FunctionExpression>(expression)))) {
      return true;
    }
    bool found = false;
    ParsedExpressionIterator::EnumerateChildren(
      expression,
      [&](const ParsedExpression& child) { found = found || RunsOnce(child); });
    return found;
  }

 private:
  bool IsVolatile(const FunctionExpression& function) {
    const auto found = LookupMacroFunction(function);
    return found.kind == MacroFunctionKind::VOLATILE_FUNCTION ||
           absl::c_any_of(found.overloads, [&](const auto* overload) {
             return GetMacroBodyUse(*overload).is_volatile;
           });
  }
};

class GraphTablePlanner {
 public:
  GraphTablePlanner(Binder& binder, Binder& tables, std::string_view graph_name,
                    GraphCalls& calls, GraphTableRef& ref)
    : GraphTablePlanner{binder, tables, graph_name, calls, calls.Graph(), ref} {
  }

  std::unique_ptr<QueryNode> Plan() {
    auto rows = PlanCalls();
    if (_ref.IsCall()) {
      return WithShared(std::move(rows));
    }
    Prepare();
    auto paths = Queries([](const Route&) { return true; });
    if (!_groups.empty() && _binder.GetRecorder()) {
      BindEmptyQuery();
    }
    auto query = paths ? std::move(paths) : WithShared(EmptyQuery());
    return _rows.empty() ? std::move(query) : EachRow(std::move(query));
  }

  void Resolve() {
    _resolving = true;
    if (!_ref.IsCall()) {
      Plan();
    }
  }

  std::vector<Oid> TakeParts() {
    absl::c_move(_calls.TakeParts(), std::back_inserter(_parts));
    std::erase_if(_parts, [&](Oid part) { return _calls.FindResult(part); });
    irs::containers::SortUnique(_parts);
    return std::move(_parts);
  }

 private:
  using Route = std::vector<idx_t>;

  struct Connection {
    idx_t start = 0;
    idx_t end = 0;

    auto operator<=>(const Connection&) const = default;
  };

  struct KeyLayout {
    bool IsTagged() const noexcept { return tables.size() != 1; }

    std::vector<idx_t> tables;
    std::vector<idx_t> offsets;
    std::vector<LogicalType> slots;
    bool mixed = false;
  };

  struct StepShape {
    std::vector<idx_t> edges;
    std::vector<idx_t> vertices;
  };

  struct PathPattern {
    bool IsWalk() const noexcept {
      return mode == GraphPathMode::WALK && !trail;
    }

    Identifier variable;
    GraphPathSearch search = GraphPathSearch::ALL;
    GraphPathMode mode = GraphPathMode::WALK;
    bool trail = false;
    idx_t count = 1;
    std::vector<GraphElementPattern> elements;
    std::vector<std::unique_ptr<ParsedExpression>> conditions;
    std::vector<idx_t> vertex_order;
    std::vector<idx_t> edge_order;
  };

  struct Selection {
    idx_t path = 0;
    std::unique_ptr<GraphTableRef> query;
    Identifier variable;
    std::vector<Identifier> ends;
    std::vector<Identifier> inner;
    std::vector<Connection> pairs;
    std::vector<LogicalType> types;
    bool filtered = false;
    bool resolved = false;
  };

  struct Conjunct {
    std::unique_ptr<ParsedExpression> expression;
    std::vector<idx_t> selections;
  };

  struct Restriction {
    Identifier keys;
    Identifier alias;
    KeyLayout layout;
  };

  struct PathFactor {
    bool IsLink() const noexcept { return closure || selection.IsValid(); }

    void Require(const std::optional<GraphLabelExpression>& labels) {
      if (labels) {
        label_expressions.push_back(*labels);
      }
    }

    GraphElementPatternKind kind = GraphElementPatternKind::VERTEX;
    bool closure = false;
    optional_idx selection;
    idx_t path = 0;
    bool filtered = false;
    Identifier variable;
    Identifier alias;
    Identifier table;
    std::vector<GraphLabelExpression> label_expressions;
    std::vector<Oid> labels;
    std::vector<std::unique_ptr<ParsedExpression>> where_clauses;
    std::unique_ptr<ParsedExpression> cost;
    std::vector<Restriction> restrictions;
    optional_idx source;
    optional_idx destination;
    std::vector<idx_t> candidates;
    std::vector<GraphElementPattern> step;
    std::unique_ptr<ParsedExpression> step_where;
    std::vector<std::unique_ptr<ParsedExpression>> across;
    std::vector<std::unique_ptr<ParsedExpression>> across_join;
    std::vector<std::unique_ptr<ParsedExpression>> step_values;
    std::vector<std::unique_ptr<ParsedExpression>> outer_values;
    std::unique_ptr<ParsedExpression> step_cost;
    idx_t lower = 0;
    optional_idx limit;
    std::vector<StepShape> steps;
    std::vector<Connection> pairs;
    std::vector<std::unique_ptr<ParsedExpression>> payloads;
    std::vector<LogicalType> payload_types;
  };

  struct LinkState {
    bool ready = false;
    bool filtered = false;
    Identifier name;
    KeyLayout near;
    KeyLayout far;
    std::vector<Connection> connections;
    std::vector<idx_t> matched;
  };

  struct Start {
    std::vector<bool> active;
    bool filtered = false;
    bool complete = true;
  };

  struct Candidate {
    bool IsBetterThan(const Candidate& other) const noexcept {
      return filtered != other.filtered ? filtered
                                        : complete && !other.complete;
    }

    Start near;
    Start far;
    bool filtered = false;
    bool complete = false;
  };

  struct ElementOutput {
    Oid read = 0;
    Oid turned = 0;
    Identifier name;
    std::unique_ptr<ParsedExpression> expression;
  };

  using Outputs = std::vector<std::vector<ElementOutput>>;

  struct KeySource {
    idx_t edge = 0;
    const GraphEndpoint* endpoint = nullptr;
    optional_idx vertex;
    optional_idx link;
  };

  struct Orientation {
    bool forward;
    bool reverse;
  };

  struct Identity {
    idx_t left;
    idx_t right;
  };

  struct Group {
    idx_t path = 0;
    idx_t element = 0;
    std::vector<Identifier> variables;
    bool questioned = false;
    bool closure = false;
    bool filtered = false;
    idx_t min = 0;
    idx_t max = 0;
    idx_t count = 0;
    Identifier closure_variable;
    std::vector<std::unique_ptr<ParsedExpression>> payloads;
  };

  struct ClosureShape {
    std::vector<bool> within;
    std::vector<idx_t> tracked;
  };

  struct ClosureSpec {
    const PathFactor& factor;
    const ClosureShape& shape;
    const KeyLayout& start;
    const KeyLayout& walk;
    Identifier seeds;
    GraphPathMode mode;
    bool trail;
    bool weighted;
    bool backward;
    bool spanning;
    bool interior;
  };

  struct InputSpec {
    const GraphCall& call;
    const KeyLayout& vertices;
    const KeyLayout& edges;
    bool edge;
  };

  struct Result {
    KeyLayout layout;
    Identifier name;
  };

  struct ResultRead {
    bool operator==(const ResultRead&) const = default;

    idx_t position;
    idx_t call;
  };

  using Extension = absl::FunctionRef<std::unique_ptr<SelectNode>(
    std::unique_ptr<TableRef> walked, const Identifier* closure)>;

  using Items = absl::FunctionRef<void(SelectNode& node, Outputs& outputs)>;

  using Reader = absl::FunctionRef<std::unique_ptr<ParsedExpression>(
    std::unique_ptr<ParsedExpression>& value, const Group* group)>;

  enum class Part : uint8_t {
    TABLE,
    SELECTION,
    STEP,
    INPUT,
  };

  GraphTablePlanner(Binder& binder, Binder& tables, std::string_view graph_name,
                    GraphCalls& calls, const PropertyGraphDefinition& graph,
                    GraphTableRef& ref)
    : _binder{binder},
      _tables{tables},
      _context{binder.context},
      _graph_name{graph_name},
      _calls{calls},
      _graph{graph},
      _elements{graph.elements},
      _ref{ref} {}

  GraphTablePlanner(const GraphTablePlanner& parent,
                    const PropertyGraphDefinition& graph, GraphTableRef& ref,
                    Part part)
    : GraphTablePlanner{parent._binder, parent._tables, parent._graph_name,
                        parent._calls,  graph,          ref} {
    _root = parent._root;
    _part = part;
    _resolving = parent._resolving;
    _generated = parent._generated;
  }

  GraphTablePlanner(const GraphTablePlanner& parent, GraphTableRef& ref,
                    Part part, const ClosureSpec* spec = nullptr)
    : GraphTablePlanner{parent, parent._graph, ref, part} {
    _spec = spec;
  }

  GraphTablePlanner(const GraphTablePlanner& parent, GraphTableRef& ref,
                    const InputSpec& input)
    : GraphTablePlanner{parent, *input.call.graph, ref, Part::INPUT} {
    _input = &input;
  }

  template<typename... Parts>
  static Identifier Hidden(const Parts&... parts) {
    return GraphColumn(parts...);
  }

  template<typename... Parts>
  static std::unique_ptr<ParsedExpression> Of(std::string_view table,
                                              const Parts&... column) {
    return std::make_unique<ColumnRefExpression>(Hidden(column...),
                                                 Hidden(table));
  }

  static std::vector<std::unique_ptr<ParsedExpression>> Columns(
    std::string_view table, std::string_view prefix, idx_t first, idx_t count) {
    std::vector<std::unique_ptr<ParsedExpression>> columns;
    columns.reserve(count);
    for (idx_t i = 0; i < count; ++i) {
      columns.push_back(Of(table, prefix, first + i));
    }
    return columns;
  }

  static std::vector<std::unique_ptr<ParsedExpression>> Columns(
    std::string_view table, const std::vector<Identifier>& names) {
    std::vector<std::unique_ptr<ParsedExpression>> columns;
    columns.reserve(names.size());
    for (const auto& name : names) {
      columns.push_back(
        std::make_unique<ColumnRefExpression>(name, Hidden(table)));
    }
    return columns;
  }

  template<typename... Children>
  static std::vector<std::unique_ptr<ParsedExpression>> List(
    Children... children) {
    std::vector<std::unique_ptr<ParsedExpression>> list;
    list.reserve(sizeof...(children));
    (list.push_back(std::move(children)), ...);
    return list;
  }

  template<typename... Children>
  static std::unique_ptr<ParsedExpression> Call(std::string_view name,
                                                Children... children) {
    return FunctionExpression::Builtin(Identifier{name},
                                       List(std::move(children)...));
  }

  template<typename... Children>
  static std::unique_ptr<ParsedExpression> Aggregate(std::string_view name,
                                                     Children... children) {
    return FunctionExpression::Builtin(Identifier{name},
                                       List(std::move(children)...),
                                       sdb::catalog::Kind::Aggregate);
  }

  static std::unique_ptr<WindowExpression> Window(std::string_view name) {
    auto window = WindowExpression::Builtin(Identifier{name},
                                            sdb::catalog::Kind::WindowFunction);
    window->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
    window->WindowEndMutable() = WindowBoundary::CURRENT_ROW_RANGE;
    return window;
  }

  static std::unique_ptr<ParsedExpression> Either(
    std::vector<std::unique_ptr<ParsedExpression>> children) {
    if (children.size() == 1) {
      return std::move(children.front());
    }
    return std::make_unique<ConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR, std::move(children));
  }

  static std::unique_ptr<ParsedExpression> Equal(
    std::unique_ptr<ParsedExpression> left,
    std::unique_ptr<ParsedExpression> right) {
    return std::make_unique<ComparisonExpression>(
      ExpressionType::COMPARE_EQUAL, std::move(left), std::move(right));
  }

  static std::unique_ptr<ParsedExpression> Differ(
    std::unique_ptr<ParsedExpression> left,
    std::unique_ptr<ParsedExpression> right) {
    return std::make_unique<ComparisonExpression>(
      ExpressionType::COMPARE_DISTINCT_FROM, std::move(left), std::move(right));
  }

  static std::unique_ptr<ParsedExpression> Not(
    std::unique_ptr<ParsedExpression> condition) {
    return std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_NOT,
                                                std::move(condition));
  }

  static std::unique_ptr<ParsedExpression> IsNotNull(
    std::unique_ptr<ParsedExpression> value) {
    return std::make_unique<OperatorExpression>(
      ExpressionType::OPERATOR_IS_NOT_NULL, std::move(value));
  }

  static std::unique_ptr<ParsedExpression> Choose(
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

  static std::unique_ptr<ParsedExpression> OrZero(
    std::unique_ptr<ParsedExpression> value) {
    return std::make_unique<OperatorExpression>(
      ExpressionType::OPERATOR_COALESCE, std::move(value), BigInt(0));
  }

  static std::unique_ptr<ParsedExpression> BigInt(idx_t value) {
    return std::make_unique<CastExpression>(
      LogicalType::BIGINT,
      ConstantExpression::Integer(NumericCast<int64_t>(value)));
  }

  static std::unique_ptr<ParsedExpression> Tag(idx_t element) {
    return ConstantExpression::Integer(NumericCast<int64_t>(element));
  }

  static std::unique_ptr<ParsedExpression> NullOf(const LogicalType& type) {
    return std::make_unique<CastExpression>(type, ConstantExpression::Null());
  }

  static std::unique_ptr<ParsedExpression> ListOf(
    std::vector<std::unique_ptr<ParsedExpression>> values) {
    return FunctionExpression::Builtin(Identifier{"list_value"},
                                       std::move(values));
  }

  static std::unique_ptr<ParsedExpression> EmptyList(const LogicalType& type) {
    return std::make_unique<CastExpression>(LogicalType::LIST(type),
                                            ListOf({}));
  }

  static std::unique_ptr<ParsedExpression> Pack(
    std::string_view prefix,
    std::vector<std::unique_ptr<ParsedExpression>> values) {
    std::vector<FunctionArgument> fields;
    fields.reserve(values.size());
    for (idx_t i = 0; i < values.size(); ++i) {
      fields.emplace_back(Identifier{absl::StrCat(prefix, i)},
                          std::move(values[i]));
    }
    return FunctionExpression::Builtin(Identifier{"struct_pack"},
                                       std::move(fields));
  }

  static void Add(SelectNode& node, std::unique_ptr<ParsedExpression> item,
                  Identifier name) {
    item->SetAlias(std::move(name));
    node.select_list.push_back(std::move(item));
  }

  static void NameItems(SelectNode& node,
                        const std::vector<Identifier>& names) {
    SDB_ASSERT(node.select_list.size() == names.size());
    for (idx_t i = 0; i < names.size(); ++i) {
      node.select_list[i]->SetAlias(names[i]);
    }
  }

  static void GroupBy(SelectNode& node,
                      std::vector<std::unique_ptr<ParsedExpression>> keys) {
    GroupingSet grouping;
    for (auto& key : keys) {
      grouping.insert(ProjectionIndex{node.select_list.size()});
      node.groups.group_expressions.push_back(key->Copy());
      node.select_list.push_back(std::move(key));
    }
    node.groups.grouping_sets.push_back(std::move(grouping));
  }

  static std::unique_ptr<QueryNode> Union(
    std::vector<std::unique_ptr<QueryNode>> nodes, bool all = true) {
    if (nodes.size() == 1) {
      if (!all) {
        nodes.front()->modifiers.push_back(
          std::make_unique<DistinctModifier>());
      }
      return std::move(nodes.front());
    }
    return std::make_unique<SetOperationNode>(SetOperationType::UNION,
                                              std::move(nodes), all);
  }

  static std::unique_ptr<TableRef> Named(QualifiedName name,
                                         std::string_view alias) {
    auto table = std::make_unique<BaseTableRef>(std::move(name));
    table->alias = Hidden(alias);
    return table;
  }

  static std::unique_ptr<TableRef> SharedRef(const Identifier& name,
                                             const Identifier& alias) {
    auto table = std::make_unique<BaseTableRef>(QualifiedName{name});
    table->alias = alias;
    return table;
  }

  static std::unique_ptr<TableRef> Derived(std::unique_ptr<QueryNode> node,
                                           const Identifier& alias) {
    return std::make_unique<SubqueryRef>(
      std::make_unique<SelectStatement>(std::move(node)), alias);
  }

  static std::unique_ptr<TableRef> Join(
    std::unique_ptr<TableRef> left, std::unique_ptr<TableRef> right,
    std::vector<std::unique_ptr<ParsedExpression>> conditions, JoinType type) {
    auto join = std::make_unique<JoinRef>(JoinRefType::REGULAR);
    join->left = std::move(left);
    join->right = std::move(right);
    join->condition = ConjunctionExpression::Conjoin(std::move(conditions));
    join->type = type;
    return join;
  }

  void Prepare() {
    CheckPatterns();
    DeclareRows();
    NameColumns();
    if (_has_subquery) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("subqueries within GRAPH_TABLE reference are not supported"));
    }
    if (!_groups.empty()) {
      GatherAggregates();
    }
    if (_ref.rows.kind != GraphRowKind::MATCH || _numbered) {
      TakeRows();
    }
    if (_part == Part::TABLE) {
      DetachSelections();
    }
  }

  void Walk(absl::FunctionRef<void(std::vector<Route>)> each) {
    bool checked = _part != Part::TABLE || _resolving;
    do {
      auto patterns = Expand();
      if (!checked) {
        CheckColumnFunctions();
        checked = true;
      }
      BuildFactors(std::move(patterns));
      for (auto& factor : _factors) {
        ResolveFactor(factor);
      }
      std::vector<Route> routes;
      Route route(_factors.size());
      Enumerate(route, 0, routes);
      each(std::move(routes));
    } while (NextExpansion());
  }

  std::unique_ptr<QueryNode> Queries(
    absl::FunctionRef<bool(const Route&)> accepts) {
    std::vector<std::unique_ptr<QueryNode>> queries;
    Walk([&](std::vector<Route> routes) {
      std::erase_if(routes,
                    [&](const Route& route) { return !accepts(route); });
      PlanLinks(routes);
      for (const auto& route : routes) {
        queries.push_back(PathQuery(route));
      }
    });
    if (queries.empty()) {
      return nullptr;
    }
    return WithShared(Union(std::move(queries)));
  }

  std::unique_ptr<QueryNode> WithShared(std::unique_ptr<QueryNode> query) {
    query->cte_map = std::move(_shared);
    return query;
  }

  std::vector<idx_t> TablesOf(const GraphCall& call, bool edge) const {
    std::vector<idx_t> tables;
    for (idx_t i = 0; i < _elements.size(); ++i) {
      if (call.takes_part[i] && _elements[i].edge == edge) {
        tables.push_back(i);
      }
    }
    return tables;
  }

  static std::unique_ptr<ParsedExpression> Number(std::string_view table,
                                                  const KeyLayout& layout) {
    auto window = Window("row_number");
    for (auto& key : Columns(table, KeyColumns("k", layout))) {
      window->OrderByMutable().emplace_back(
        OrderType::ASCENDING, OrderByNullType::NULLS_LAST, std::move(key));
    }
    return window;
  }

  static void AddKeyOf(SelectNode& node, std::string_view table,
                       const KeyLayout& layout) {
    for (const auto& name : KeyColumns("k", layout)) {
      Add(node, std::make_unique<ColumnRefExpression>(name, Hidden(table)),
          name);
    }
  }

  static std::unique_ptr<ParsedExpression> SameKey(std::string_view table,
                                                   std::string_view side,
                                                   std::string_view keyed,
                                                   const KeyLayout& layout) {
    auto left = Columns(table, KeyColumns(side, layout));
    auto right = Columns(keyed, KeyColumns("k", layout));
    for (idx_t i = 0; i < left.size(); ++i) {
      left[i] = Same(layout.mixed, std::move(left[i]), std::move(right[i]));
    }
    return ConjunctionExpression::Conjoin(std::move(left));
  }

  static void AddNoKey(SelectNode& node, std::string_view side,
                       const KeyLayout& layout) {
    if (layout.IsTagged()) {
      Add(node, NullOf(LogicalType::INTEGER), Hidden(side, "t"));
    }
    for (idx_t s = 0; s < layout.slots.size(); ++s) {
      Add(node, NullOf(layout.slots[s]), Hidden(side, s));
    }
  }

  std::unique_ptr<TableRef> InputRows(const InputSpec& input) {
    GraphTableRef rows;
    auto& elements = rows.path_patterns.emplace_back().elements;
    const auto add_element = [&](GraphElementPatternKind kind,
                                 std::string_view name) {
      auto& element = elements.emplace_back();
      element.kind = kind;
      element.variable = Hidden(name);
    };
    const auto add_value = [&](const ParsedExpression& value, Identifier name) {
      rows.columns.push_back(value.Copy());
      rows.columns.back()->SetAlias(std::move(name));
    };
    if (input.edge) {
      add_element(GraphElementPatternKind::VERTEX, "a");
      add_element(GraphElementPatternKind::EDGE_RIGHT, "e");
      add_element(GraphElementPatternKind::VERTEX, "b");
      if (input.call.weight) {
        add_value(*input.call.weight, Hidden("weight"));
      }
    } else {
      add_element(GraphElementPatternKind::VERTEX, "v");
      const auto& values = input.call.inputs;
      for (idx_t i = 0; i < values.size(); ++i) {
        if (values[i]) {
          add_value(*values[i], Hidden("x", i));
        }
      }
    }
    GraphTablePlanner planner{*this, rows, input};
    planner.Prepare();
    auto query = planner.Queries([&](const Route& route) {
      const auto& path = planner._paths.front();
      const auto& order = input.edge ? path.edge_order : path.vertex_order;
      return static_cast<bool>(input.call.takes_part[route[order.front()]]);
    });
    if (!input.edge) {
      CheckConditions(input.call, planner.TypesOf(*planner.EmptyQuery()));
    }
    if (!query) {
      auto none = planner.EmptyQuery();
      AddNoKey(*none, "k", input.edge ? input.edges : input.vertices);
      if (input.edge) {
        AddNoKey(*none, "n", input.vertices);
        AddNoKey(*none, "f", input.vertices);
      }
      query = std::move(none);
    }
    _generated = planner._generated;
    return Derived(std::move(query), Hidden("rows"));
  }

  void CheckConditions(const GraphCall& call,
                       const std::vector<LogicalType>& types) const {
    const auto& function = call.Function();
    idx_t column = 0;
    for (idx_t i = 0; i < call.inputs.size(); ++i) {
      if (!call.inputs[i]) {
        continue;
      }
      const auto& type = types[column++];
      const auto& input = function.inputs.begin()[i];
      if (input.kind == GraphInputKind::PROPERTY ||
          type.id() == LogicalTypeId::BOOLEAN ||
          type.id() == LogicalTypeId::SQLNULL ||
          type.id() == LogicalTypeId::UNKNOWN) {
        continue;
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("argument ", input.name, " of ", function.name,
                " must be type boolean, not type ",
                sdb::catalog::TypeName(_binder.GetLookup(), type)),
        ERR_HINT("Pick vertices with a condition over their properties, such "
                 "as ",
                 input.name, " := id = 1."),
        CURSOR_POS(call.inputs[i]->GetQueryLocation().CursorPosition()));
    }
  }

  static std::unique_ptr<ParsedExpression> InputValue(const GraphCall& call,
                                                      idx_t number) {
    if (!call.inputs[number]) {
      return NullOf(LogicalType::BOOLEAN);
    }
    auto value = Of("rows", "x", number);
    const auto& input = call.Function().inputs.begin()[number];
    return input.kind == GraphInputKind::PROPERTY
             ? std::move(value)
             : Choose(std::move(value), ConstantExpression::Boolean(true),
                      ConstantExpression::Boolean(false));
  }

  Identifier ShareVertices(const InputSpec& input) {
    auto node = std::make_unique<SelectNode>();
    Add(*node, Number("rows", input.vertices), Hidden("v"));
    AddKeyOf(*node, "rows", input.vertices);
    for (idx_t i = 0; i < input.call.inputs.size(); ++i) {
      Add(*node, InputValue(input.call, i), Hidden("x", i));
    }
    node->from_table = InputRows(input);
    return Share(std::move(node), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
  }

  static std::unique_ptr<ParsedExpression> CheckedWeight() {
    auto weight = Of("rows", "weight");
    return Choose(
      Differ(Call("isnan", weight->Copy()), ConstantExpression::Boolean(false)),
      Call("error", ConstantExpression::String(
                      "the weight of an edge cannot be NULL or NaN")),
      std::move(weight));
  }

  Identifier ShareEdges(const InputSpec& input, const Identifier& vertices) {
    auto node = std::make_unique<SelectNode>();
    Add(*node, Number("rows", input.edges), Hidden("e"));
    Add(*node, Of("near", "v"), Hidden("src"));
    Add(*node, Of("far", "v"), Hidden("dst"));
    Add(*node,
        input.call.weight
          ? CheckedWeight()
          : std::make_unique<CastExpression>(LogicalType::DOUBLE,
                                             ConstantExpression::Integer(1)),
        Hidden("weight"));
    AddKeyOf(*node, "rows", input.edges);
    auto from = InputRows(input);
    const auto join = [&](std::string_view side, std::string_view alias) {
      from = Join(std::move(from), Named(QualifiedName{vertices}, alias),
                  List(SameKey("rows", side, alias, input.vertices)),
                  JoinType::INNER);
    };
    join("n", "near");
    join("f", "far");
    node->from_table = std::move(from);
    return Share(std::move(node), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
  }

  std::unique_ptr<ParsedExpression> KeyedId(std::string_view table,
                                            const KeyLayout& layout) const {
    auto choice = std::make_unique<CaseExpression>();
    for (const auto number : layout.tables) {
      const auto& element = _elements[number];
      auto key =
        Columns(table, "k", layout.offsets[number], element.key.size());
      auto& check = choice->CaseChecksMutable().emplace_back();
      check.when_expr = layout.IsTagged()
                          ? Equal(Of(table, "k", "t"), Tag(number))
                          : IsNotNull(key.front()->Copy());
      check.then_expr = JsonId(element, std::move(key));
    }
    if (layout.tables.empty()) {
      return NullOf(LogicalType::JSON());
    }
    choice->ElseMutable() = ConstantExpression::Null();
    return choice;
  }

  std::unique_ptr<SelectNode> ResultRows(const InputSpec& input,
                                         const Identifier& vertices,
                                         const Identifier& edges,
                                         const Identifier& rows) const {
    const auto& function = input.call.Function();
    const auto& results =
      input.call.definition->signature->As<sdb::catalog::FunctionDefinition>()
        .result;
    const auto element = [&](bool edge, std::string_view alias) {
      return Named(QualifiedName{edge ? edges : vertices}, alias);
    };
    const auto number = [](bool edge) { return edge ? "e" : "v"; };
    auto node = std::make_unique<SelectNode>();
    auto from = Named(QualifiedName{rows}, "rows");
    const auto column = [](std::string_view name) {
      return std::make_unique<ColumnRefExpression>(Identifier{name},
                                                   Hidden("rows"));
    };
    const bool gives_properties = function.GivesProperties();
    if (gives_properties) {
      const bool edge = input.call.GivesTo(true);
      from =
        Join(element(edge, "elements"), std::move(from),
             List(Equal(Of("elements", number(edge)), column(number(edge)))),
             JoinType::INNER);
      AddKeyOf(*node, "elements", edge ? input.edges : input.vertices);
    }
    for (idx_t i = 0; i < results.size(); ++i) {
      const auto& result = function.results.begin()[i];
      std::unique_ptr<ParsedExpression> value = column(result.Column());
      if (result.IsElement()) {
        const bool edge = result.type == GraphFunctionResult::kEdge;
        const auto alias = absl::StrCat("element", i);
        from = Join(std::move(from), element(edge, alias),
                    List(Equal(std::move(value), Of(alias, number(edge)))),
                    function.kind == GraphFunctionKind::PAIR ? JoinType::INNER
                                                             : JoinType::LEFT);
        value = KeyedId(alias, edge ? input.edges : input.vertices);
      } else {
        value =
          std::make_unique<CastExpression>(results[i].type, std::move(value));
      }
      Add(*node, std::move(value),
          gives_properties ? Hidden("r", i) : Identifier{result.name});
    }
    node->from_table = std::move(from);
    return node;
  }

  Identifier ShareBody(GraphCall& call, const Identifier& vertices,
                       const Identifier& edges) {
    const auto& body = *call.definition->body;
    auto placed = _binder.PlaceInBody(body, RoutineBody::Of(body).query->Copy(),
                                      std::move(call.arguments),
                                      /*takes_names=*/false,
                                      /*values_apart=*/true);
    if (placed.values) {
      Share(placed.values->alias, std::move(placed.values->subquery->node));
    }
    CommonTableExpressionMap read;
    const auto add = [&](std::string_view name, const Identifier& relation,
                         std::unique_ptr<SelectNode> node) {
      node->from_table = Named(QualifiedName{relation}, "rows");
      auto info = std::make_unique<CommonTableExpressionInfo>();
      info->query_node = std::move(node);
      info->materialized = CTEMaterialize::CTE_MATERIALIZE_NEVER;
      read.map.insert(Identifier{name}, std::move(info));
    };
    auto vertex = std::make_unique<SelectNode>();
    Add(*vertex, Of("rows", "v"), Identifier{"v"});
    idx_t number = 0;
    for (const auto& input : call.Function().inputs) {
      Add(*vertex, Of("rows", "x", number++), Identifier{input.name});
    }
    add("vertex", vertices, std::move(vertex));
    auto edge = std::make_unique<SelectNode>();
    for (const std::string_view column : {"e", "src", "dst", "weight"}) {
      Add(*edge, Of("rows", column), Identifier{column});
    }
    add("edge", edges, std::move(edge));
    placed.node->cte_map.PutFirst(std::move(read));
    return Share(std::move(placed.node));
  }

  std::unique_ptr<QueryNode> PlanCalls() {
    std::unique_ptr<QueryNode> rows;
    for (auto& call : _calls.Calls()) {
      const auto vertices = LayOut(TablesOf(call, false));
      const auto edges = LayOut(TablesOf(call, true));
      const auto& result = _results.emplace_back(Result{
        .layout = call.GivesTo(true) ? edges : vertices, .name = Fresh()});
      if (_resolving) {
        continue;
      }
      InputSpec input{
        .call = call, .vertices = vertices, .edges = edges, .edge = false};
      const auto vertex = ShareVertices(input);
      input.edge = true;
      const auto edge = ShareEdges(input, vertex);
      const auto body = ShareBody(call, vertex, edge);
      auto query = ResultRows(input, vertex, edge, body);
      if (call.Function().GivesProperties()) {
        Share(result.name, std::move(query));
      } else {
        rows = std::move(query);
      }
    }
    return rows;
  }

  void ResolveFactor(PathFactor& factor) {
    if (factor.closure) {
      ResolveSteps(factor);
    } else if (factor.selection.IsValid()) {
      ResolveSelection(factor);
    } else {
      ResolveCandidates(factor);
    }
  }

  std::vector<LogicalType> BindEmptyQuery() {
    for (auto& group : _groups) {
      group.count = group.closure ? 0 : 1;
    }
    BuildFactors(Expand());
    for (auto& factor : _factors) {
      if (factor.IsLink()) {
        ResolveFactor(factor);
      }
    }
    return TypesOf(*EmptyQuery());
  }

  std::vector<LogicalType> TypesOf(SelectNode& query) const {
    query.select_list.push_back(ConstantExpression::Boolean(true));
    auto types = Binder::CreateBinder(_context, &_binder)->Bind(query).types;
    types.pop_back();
    return types;
  }

  Connection EndsOf(const Route& path) const {
    const auto& vertices = _paths.front().vertex_order;
    return {.start = path[vertices.front()], .end = path[vertices.back()]};
  }

  std::unique_ptr<QueryNode> Select(std::unique_ptr<QueryNode> paths) const {
    const auto& pattern = _paths.front();
    auto window = Window([&] -> std::string_view {
      switch (pattern.search) {
        case GraphPathSearch::ALL_SHORTEST:
          return "rank";
        case GraphPathSearch::SHORTEST_GROUP:
          return "dense_rank";
        default:
          return "row_number";
      }
    }());
    auto selected = std::make_unique<SelectNode>();
    const auto key = [&](std::string_view side, const KeyLayout& layout) {
      for (const auto& name : KeyColumns(side, layout)) {
        auto column =
          std::make_unique<ColumnRefExpression>(name, Hidden("paths"));
        window->PartitionsMutable().push_back(column->Copy());
        Add(*selected, std::move(column), name);
      }
    };
    key("n", _ends.front().layout);
    key("f", _ends.back().layout);
    if (pattern.search != GraphPathSearch::ANY) {
      window->OrderByMutable().emplace_back(OrderType::ASCENDING,
                                            OrderByNullType::NULLS_LAST,
                                            Of("paths", "weight"));
    }
    for (const auto& name : _names) {
      Add(*selected,
          std::make_unique<ColumnRefExpression>(name, Hidden("paths")), name);
    }
    selected->from_table = Derived(std::move(paths), Hidden("paths"));
    selected->qualify = std::make_unique<ComparisonExpression>(
      ExpressionType::COMPARE_LESSTHANOREQUALTO, std::move(window),
      BigInt(pattern.count));
    return selected;
  }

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

  const GraphLabel* LabelNamed(const Identifier& name) const {
    const auto found = FindName(_graph.labels, name, &GraphLabel::name);
    return found ? &_graph.labels[found.position] : nullptr;
  }

  const GraphProperty& PropertyNamed(const Identifier& name) const {
    const auto found =
      FindListed(_graph.properties, name, &GraphProperty::name);
    return _graph.properties[found.position];
  }

  std::vector<Oid> GraphLabels() const {
    std::vector<const GraphLabel*> labels;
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

  const Identifier* FindAmong(const std::vector<Identifier>& names,
                              const ColumnRefExpression& reference) const {
    const auto& written = reference.ColumnNames().front();
    const auto* parameter =
      LambdaExpression::FindParameter(_lambda_parameters, written);
    const auto match = FindName(names, written);
    const bool is_other =
      match.name == written
        ? parameter && *parameter == written
        : parameter || _ref.reference || _binder.KnowsFurtherOut(reference);
    if (is_other) {
      return nullptr;
    }
    if (match.is_ambiguous) {
      ThrowAmbiguousName(written, reference.GetQueryLocation());
    }
    return match ? &names[match.position] : nullptr;
  }

  const Identifier* FindVariable(const ColumnRefExpression& reference) const {
    return FindAmong(_variables, reference);
  }

  static const Identifier* PropertyVariable(
    const ParsedExpression& expression) {
    if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
      return nullptr;
    }
    const auto& column = downCast<ColumnRefExpression>(expression);
    return column.resolved ? &column.ColumnNames()[0] : nullptr;
  }

  static const Identifier& PropertyName(const ParsedExpression& expression) {
    return downCast<ColumnRefExpression>(expression).ColumnNames()[1];
  }

  static const Identifier* ListedValue(const ParsedExpression& expression) {
    const auto& names = downCast<ColumnRefExpression>(expression).ColumnNames();
    return names.size() == 3 ? &names[2] : nullptr;
  }

  static std::unique_ptr<ParsedExpression> ListAlong(const Identifier& path,
                                                     std::string_view elements,
                                                     const Identifier& value) {
    auto list = ColumnRefExpression::Resolved(Hidden(elements), path);
    list->ColumnNamesMutable().push_back(value);
    return list;
  }

  static void ForEachVariable(const ParsedExpression& expression,
                              absl::FunctionRef<void(const Identifier&)> each) {
    if (expression.GetExpressionClass() == ExpressionClass::STAR) {
      each(downCast<StarExpression>(expression).RelationName());
    } else if (const auto* variable = PropertyVariable(expression)) {
      each(*variable);
    }
    ParsedExpressionIterator::EnumerateChildren(
      expression,
      [&](const ParsedExpression& child) { ForEachVariable(child, each); });
  }

  void Declare(const Identifier& variable) {
    if (!variable.empty() && !absl::c_linear_search(_variables, variable)) {
      _variables.push_back(variable);
    }
  }

  static bool Declares(const GraphElementPattern& element,
                       const Identifier& variable) {
    return element.variable == variable ||
           absl::c_any_of(element.path, [&](const GraphElementPattern& inner) {
             return inner.variable == variable;
           });
  }

  Group* FindGroup(const Identifier& variable) {
    const auto found = absl::c_find_if(_groups, [&](const Group& group) {
      return absl::c_linear_search(group.variables, variable);
    });
    return found == _groups.end() ? nullptr : &*found;
  }

  static ColumnRefExpression RelationOf(const StarExpression& star) {
    ColumnRefExpression relation{star.RelationName()};
    relation.SetQueryLocation(star.GetQueryLocation());
    return relation;
  }

  bool CountsGroup(FunctionExpression& function) {
    if (!Binder::CountedRelation(function)) {
      return false;
    }
    auto& star = downCast<StarExpression>(
      *function.GetArgumentsMutable()[0].GetExpressionMutable());
    const auto* variable = FindVariable(RelationOf(star));
    const auto* group = variable ? FindGroup(*variable) : nullptr;
    if (!group || group->questioned) {
      return false;
    }
    if (auto recorder = _binder.GetRecorder()) {
      recorder->Name(star.node, 0, *variable);
    }
    star.RelationNameMutable() = *variable;
    return true;
  }

  static void CheckLocal(const GraphElementPattern* local,
                         const Identifier& variable) {
    if (local && local->variable != variable) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("COST cannot refer to variable \"", variable,
                              "\" outside its edge pattern"));
    }
  }

  static bool IsComputed(const Identifier& name) {
    return absl::StartsWith(name, kHiddenColumn);
  }

  const GraphLabel& UseLabel(const Identifier& written) {
    const auto* found = LabelNamed(written);
    if (!found) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("label \"", written, "\" does not exist in property graph \"",
                _graph_name, "\""));
    }
    _parts.push_back(found->oid);
    return *found;
  }

  const GraphProperty& UseProperty(const ColumnRefExpression& column) {
    const auto& written = column.ColumnNames().back();
    const auto match =
      FindName(_graph.properties, written, &GraphProperty::name);
    if (match.is_ambiguous) {
      ThrowAmbiguousName(written, column.GetQueryLocation());
    }
    if (!match) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("property \"", written, "\" does not exist"));
    }
    const auto& property = _graph.properties[match.position];
    _parts.push_back(property.oid);
    return property;
  }

  void CheckNamesNoPath(const ColumnRefExpression& reference) const {
    if (FindAmong(_path_variables, reference)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("path variable \"", reference.ColumnNames().front(),
                "\" cannot be used outside of a function of paths"),
        ERR_HINT("The functions of paths are path_length, path_cost, vertices "
                 "and edges."));
    }
  }

  void ResolveProperty(ColumnRefExpression& column,
                       const GraphElementPattern* local, bool in_columns) {
    auto& names = column.ColumnNamesMutable();
    if (names.size() == 1) {
      CheckNamesNoPath(column);
    }
    const auto* variable = names.size() == 2 ? FindVariable(column) : nullptr;
    column.resolved = variable != nullptr;
    if (!variable) {
      if (!in_columns && FindAmong(_ref.rows.variables, column)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
          ERR_MSG("variable \"", names.front(), "\" of ONE ROW PER ",
                  magic_enum::enum_name(_ref.rows.kind),
                  " can be used only in COLUMNS"));
      }
      return;
    }
    CheckLocal(local, *variable);
    names = {*variable, Identifier{UseProperty(column).name}};
    if (auto recorder = _binder.GetRecorder()) {
      recorder->Name(column.node, 1, names[0]);
      recorder->Name(column.node, 0, names[1]);
    }
    if (column.GetAlias().empty()) {
      column.SetAlias(names[1]);
    }
  }

  bool ResolveRowFunction(std::unique_ptr<ParsedExpression>& expression,
                          bool in_columns) {
    const auto& function = downCast<FunctionExpression>(*expression);
    const auto& name = function.GetQualifiedName();
    if (!name.schema.empty() || !function.GetArguments().empty()) {
      return false;
    }
    const bool numbers = absl::EqualsIgnoreCase(name.name, "matchnum");
    if (!numbers && !absl::EqualsIgnoreCase(name.name, "path_name")) {
      return false;
    }
    const std::string_view called = numbers ? "matchnum" : "path_name";
    if (!in_columns) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(called, " can be used only in COLUMNS"));
    }
    if (!numbers) {
      CheckIterates(called);
    }
    _numbered |= numbers;
    if (auto recorder = _binder.GetRecorder()) {
      recorder->FoundInTree(function.node);
    }
    auto value = ColumnRefExpression::Resolved(
      Hidden(numbers ? "match" : "name"), Hidden("rows"));
    value->SetAlias(expression->GetAlias().empty() ? Identifier{called}
                                                   : expression->GetAlias());
    expression = std::move(value);
    return true;
  }

  void CheckIterates(std::string_view function) const {
    if (_ref.rows.kind == GraphRowKind::MATCH) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(function, " needs ONE ROW PER VERTEX or ONE ROW PER STEP"));
    }
  }

  optional_idx RowVariable(const Identifier& variable) const {
    const auto found = absl::c_find(_ref.rows.variables, variable);
    return found == _ref.rows.variables.end()
             ? optional_idx{}
             : optional_idx{
                 static_cast<idx_t>(found - _ref.rows.variables.begin())};
  }

  bool ResolveFunction(std::unique_ptr<ParsedExpression>& expression,
                       const GraphElementPattern* local, bool in_columns) {
    struct ElementFunction {
      std::string_view name;
      std::string_view value;
      bool of_path = false;
      bool lists = false;
    };
    static constexpr std::array kFunctions{
      ElementFunction{"element_id", "id"},
      ElementFunction{"element_number", "number"},
      ElementFunction{"path_length", "length", true},
      ElementFunction{"path_cost", "cost", true},
      ElementFunction{"vertices", "vertices", true, true},
      ElementFunction{"edges", "edges", true, true},
    };
    if (ResolveRowFunction(expression, in_columns)) {
      return true;
    }
    const auto& function = downCast<FunctionExpression>(*expression);
    const auto& name = function.GetQualifiedName();
    const auto& arguments = function.GetArguments();
    if (!name.schema.empty() || arguments.size() != 1 ||
        arguments[0].GetExpression().GetExpressionClass() !=
          ExpressionClass::COLUMN_REF) {
      return false;
    }
    const auto found =
      absl::c_find_if(kFunctions, [&](const ElementFunction& candidate) {
        return absl::EqualsIgnoreCase(candidate.name, name.name);
      });
    const auto& argument =
      downCast<ColumnRefExpression>(arguments[0].GetExpression());
    if (found == kFunctions.end() || argument.IsQualified()) {
      return false;
    }
    const auto* variable =
      FindAmong(found->of_path ? _path_variables : _variables, argument);
    if (!variable) {
      if (FindAmong(found->of_path ? _variables : _path_variables, argument)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
          ERR_MSG(found->name, " needs ",
                  found->of_path ? "a path variable" : "an element variable",
                  ", and \"", argument.GetColumnName(), "\" is ",
                  found->of_path ? "an element variable" : "a path variable"));
      }
      return false;
    }
    CheckLocal(local, *variable);
    if (found->value == "number") {
      CheckIterates(found->name);
      if (!RowVariable(*variable).IsValid()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
          ERR_MSG(found->name, " needs a variable of ONE ROW PER ",
                  magic_enum::enum_name(_ref.rows.kind), ", and \"", *variable,
                  "\" is a variable of the pattern"));
      }
    }
    if (auto recorder = _binder.GetRecorder()) {
      recorder->Name(argument.node, 0, *variable);
      recorder->FoundInTree(function.node);
    }
    auto value = found->lists ? ListAlong(*variable, found->value, Hidden("id"))
                              : ColumnRefExpression::Resolved(
                                  Hidden(found->value), *variable);
    value->SetAlias(expression->GetAlias().empty() ? Identifier{found->name}
                                                   : expression->GetAlias());
    expression = std::move(value);
    return true;
  }

  static bool IsName(const FunctionArgument& argument) {
    const auto& expression = argument.GetExpression();
    return expression.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
           !downCast<ColumnRefExpression>(expression).IsQualified();
  }

  const Identifier* ElementIn(const FunctionArgument& argument) const {
    return IsName(argument) ? FindVariable(downCast<ColumnRefExpression>(
                                argument.GetExpression()))
                            : nullptr;
  }

  bool NamesEdge(const Identifier& variable) const {
    if (const auto row = RowVariable(variable); row.IsValid()) {
      return row.GetIndex() == 1;
    }
    const auto names = [&](const GraphElementPattern& element) {
      return element.IsEdge() && element.variable == variable;
    };
    return absl::c_any_of(_paths, [&](const PathPattern& path) {
      return absl::c_any_of(
        path.elements, [&](const GraphElementPattern& element) {
          return names(element) || absl::c_any_of(element.path, names);
        });
    });
  }

  static std::unique_ptr<ParsedExpression> SameElement(
    const Identifier& element, const Identifier& other,
    std::string_view value = "id") {
    return Equal(ColumnRefExpression::Resolved(Hidden("id"), element),
                 ColumnRefExpression::Resolved(Hidden(value), other));
  }

  std::unique_ptr<ParsedExpression> PredicateOf(
    const FunctionExpression& function, const GraphElementPattern* local) {
    const auto& arguments = function.GetArguments();
    const auto is = [&](std::string_view name) {
      return absl::EqualsIgnoreCase(function.FunctionName(), name);
    };
    const auto element = [&](size_t at) -> const Identifier& {
      const auto* variable = ElementIn(arguments[at]);
      if (!variable) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                        ERR_MSG("\"", arguments[at].ToString(),
                                "\" is not an element variable"));
      }
      CheckLocal(local, *variable);
      if (auto recorder = _binder.GetRecorder()) {
        recorder->Name(arguments[at].GetExpression().node, 0, *variable);
      }
      return *variable;
    };
    const auto test = [&](std::string_view kind, const auto& part) {
      if (auto recorder = _binder.GetRecorder()) {
        recorder->Name(arguments[1].GetExpression().node, 0,
                       Identifier{part.name});
      }
      return ColumnRefExpression::Resolved(Hidden(kind, part.oid), element(0));
    };
    if (is(kIsLabeled) && arguments.size() == 1) {
      return SameElement(element(0), element(0));
    }
    if (is(kIsLabeled) && arguments.size() == 2 &&
        arguments[1].GetExpression().GetExpressionClass() ==
          ExpressionClass::CONSTANT) {
      const auto& label =
        downCast<ConstantExpression>(arguments[1].GetExpression());
      return test("labeled", UseLabel(Identifier{label.GetLiteral().text}));
    }
    if (is(kPropertyExists)) {
      if (arguments.size() != 2 || !IsName(arguments[1])) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG(kPropertyExists,
                                " needs an element variable and the name of a "
                                "property"));
      }
      return test("exists", UseProperty(downCast<ColumnRefExpression>(
                              arguments[1].GetExpression())));
    }
    if ((is(kIsSourceOf) || is(kIsDestinationOf)) && arguments.size() == 2) {
      const auto& vertex = element(0);
      const auto& edge = element(1);
      if (NamesEdge(vertex) || !NamesEdge(edge)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
          ERR_MSG("IS SOURCE OF and IS DESTINATION OF need a vertex variable "
                  "on the left and an edge variable on the right"));
      }
      return SameElement(vertex, edge,
                         is(kIsSourceOf) ? "source" : "destination");
    }
    const bool same = is("same");
    if (!same && !is("all_different")) {
      return nullptr;
    }
    if (arguments.size() < 2) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(same ? "same" : "all_different",
                              " needs at least two element variables"));
    }
    std::vector<std::unique_ptr<ParsedExpression>> pairs;
    for (size_t i = 1; i != arguments.size(); ++i) {
      for (size_t j = same ? i - 1 : 0; j != i; ++j) {
        auto pair = SameElement(element(j), element(i));
        pairs.push_back(same ? std::move(pair) : Not(std::move(pair)));
      }
    }
    return ConjunctionExpression::Conjoin(std::move(pairs));
  }

  bool ResolvePredicate(std::unique_ptr<ParsedExpression>& expression,
                        const GraphElementPattern* local) {
    const auto& function = downCast<FunctionExpression>(*expression);
    const auto& arguments = function.GetArguments();
    if (!function.GetQualifiedName().schema.empty() || arguments.empty() ||
        !ElementIn(arguments.front())) {
      return false;
    }
    auto predicate = PredicateOf(function, local);
    if (!predicate) {
      return false;
    }
    if (auto recorder = _binder.GetRecorder()) {
      recorder->FoundInTree(function.node);
    }
    predicate->SetAlias(expression->GetAlias().empty() && !function.IsOperator()
                          ? Identifier{absl::AsciiStrToLower(
                              function.FunctionName().GetIdentifierName())}
                          : expression->GetAlias());
    expression = std::move(predicate);
    return true;
  }

  void ResolveReferences(std::unique_ptr<ParsedExpression>& expression,
                         const GraphElementPattern* local, bool in_columns) {
    if (_part != Part::TABLE) {
      return;
    }
    bool counts = false;
    switch (expression->GetExpressionClass()) {
      case ExpressionClass::SUBQUERY:
        _has_subquery = true;
        return;
      case ExpressionClass::POSITIONAL_REFERENCE:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("positional references within GRAPH_TABLE "
                                "reference are not supported"));
      case ExpressionClass::COLUMN_REF:
        ResolveProperty(downCast<ColumnRefExpression>(*expression), local,
                        in_columns);
        return;
      case ExpressionClass::LAMBDA: {
        auto& lambda = downCast<LambdaExpression>(*expression);
        _lambda_parameters.push_back(lambda.ParameterNames());
        ResolveReferences(lambda.RightMutable(), local, in_columns);
        _lambda_parameters.pop_back();
        return;
      }
      case ExpressionClass::STAR:
        if (in_columns) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("\"*\" is not supported here"));
        }
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("\"*\" not allowed here"));
      case ExpressionClass::FUNCTION:
        if (ResolveFunction(expression, local, in_columns) ||
            ResolvePredicate(expression, local)) {
          return;
        }
        counts =
          !local && CountsGroup(downCast<FunctionExpression>(*expression));
        break;
      default:
        break;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        if (!counts || child->GetExpressionClass() != ExpressionClass::STAR) {
          ResolveReferences(child, local, in_columns);
        }
      });
  }

  static void Normalize(
    const std::vector<GraphElementPattern>& source,
    std::vector<GraphElementPattern>& target,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions,
    bool quantified) {
    for (const auto& element : source) {
      if (quantified && element.IsQuantified()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("a quantifier within a quantified path pattern "
                                "is not supported"));
      }
      if (element.kind != GraphElementPatternKind::NESTED_PATH) {
        target.push_back(element.Copy());
        continue;
      }
      if (!element.IsQuantified()) {
        Normalize(element.path, target, conditions, quantified);
        if (element.where_clause) {
          Split(element.where_clause->Copy(), conditions);
        }
        continue;
      }
      GraphElementPattern nested{
        .kind = GraphElementPatternKind::NESTED_PATH,
        .questioned = element.questioned,
        .min_count = element.min_count,
        .max_count = element.max_count,
      };
      std::vector<std::unique_ptr<ParsedExpression>> inner;
      Normalize(element.path, nested.path, inner, true);
      if (element.where_clause) {
        inner.push_back(element.where_clause->Copy());
      }
      nested.where_clause = ConjunctionExpression::Conjoin(std::move(inner));
      target.push_back(std::move(nested));
    }
  }

  void CheckQuantifier(idx_t path_number, idx_t position) {
    const auto& path = _paths[path_number];
    const auto& element = path.elements[position];
    if (element.kind == GraphElementPatternKind::VERTEX) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("a vertex pattern cannot have a quantifier"));
    }
    const bool nested = element.kind == GraphElementPatternKind::NESTED_PATH;
    if (nested && absl::c_none_of(element.path, [](const auto& inner) {
          return inner.IsEdge();
        })) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("a quantified path pattern must contain an edge pattern"));
    }
    const bool bounded = element.max_count.IsValid();
    if (!bounded && path.search == GraphPathSearch::ALL && path.IsWalk()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("a quantifier without an upper bound needs a path search "
                "prefix such as ANY SHORTEST or a path mode such as TRAIL"));
    }
    if (bounded &&
        element.max_count.GetIndex() < element.min_count.GetIndex()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("the upper bound of a quantifier cannot be less "
                              "than its lower bound"));
    }
    auto& group = _groups.emplace_back();
    group.path = path_number;
    group.element = position;
    group.questioned = element.questioned;
    group.closure = !Unrolls(path, position);
    if (!group.closure) {
      group.min = element.min_count.GetIndex();
      group.max = element.max_count.GetIndex();
      group.count = group.min;
    }
    const auto declare = [&](const Identifier& variable) {
      if (!variable.empty() &&
          !absl::c_linear_search(group.variables, variable)) {
        group.variables.push_back(variable);
      }
    };
    declare(element.variable);
    for (const auto& inner : element.path) {
      declare(inner.variable);
    }
    for (const auto& variable : group.variables) {
      if (UsedElsewhere(variable, path_number, position)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("element variable \"", variable, "\" of a quantified ",
                  nested ? "path" : "edge",
                  " pattern cannot be used in another element pattern"));
      }
    }
  }

  bool Unrolls(const PathPattern& path, idx_t position) {
    const auto& element = path.elements[position];
    if (!element.max_count.IsValid() ||
        element.max_count.GetIndex() > kMaxUnrolledLength) {
      return false;
    }
    const auto sequences = TableSequences(path, position);
    if (sequences > kMaxTableSequences && !element.questioned) {
      return false;
    }
    _sequences = std::max<idx_t>(sequences, 1);
    return true;
  }

  idx_t TableSequences(const PathPattern& path, idx_t position) {
    const auto& element = path.elements[position];
    const bool nested = element.kind == GraphElementPatternKind::NESTED_PATH;
    PathFactor factor;
    const auto add = [&](const GraphElementPattern& written) {
      factor.step.push_back({.kind = written.kind,
                             .variable = written.variable,
                             .labels = written.labels});
    };
    if (nested) {
      absl::c_for_each(element.path, add);
    } else {
      add(element);
    }
    ResolveSteps(factor);
    std::vector<idx_t> reached(_elements.size());
    for (const auto table : VertexTables(path, position - 1)) {
      reached[table] = _sequences;
    }
    const auto ends = VertexTables(path, position + 1);
    idx_t sequences = 0;
    for (idx_t length = 0;; ++length) {
      if (length >= element.min_count.GetIndex()) {
        for (const auto table : ends) {
          sequences += reached[table];
        }
      }
      if (length == element.max_count.GetIndex()) {
        return sequences;
      }
      std::vector<idx_t> next(_elements.size());
      for (const auto& pair : factor.pairs) {
        next[pair.end] = std::min(next[pair.end] + reached[pair.start],
                                  kMaxTableSequences + 1);
      }
      reached = std::move(next);
    }
  }

  std::vector<idx_t> VertexTables(const PathPattern& path,
                                  idx_t position) const {
    PathFactor vertex;
    if (position < path.elements.size() &&
        path.elements[position].kind == GraphElementPatternKind::VERTEX) {
      vertex.Require(path.elements[position].labels);
    }
    ResolveCandidates(vertex);
    return std::move(vertex.candidates);
  }

  bool UsedElsewhere(const Identifier& variable, idx_t path_number,
                     optional_idx position) const {
    for (idx_t p = 0; p < _paths.size(); ++p) {
      const auto& elements = _paths[p].elements;
      for (idx_t i = 0; i < elements.size(); ++i) {
        const bool own =
          p == path_number && (!position.IsValid() || position == i);
        if (!own && Declares(elements[i], variable)) {
          return true;
        }
      }
    }
    return false;
  }

  static bool IsLink(const GraphElementPattern& element) {
    return element.IsEdge() || element.IsQuantified();
  }

  static std::vector<GraphElementPattern> Connected(
    std::vector<GraphElementPattern> elements) {
    std::vector<GraphElementPattern> path;
    path.reserve(elements.size() + 2);
    for (auto& element : elements) {
      if (IsLink(element) && (path.empty() || IsLink(path.back()))) {
        path.emplace_back();
      }
      path.push_back(std::move(element));
    }
    if (path.empty() || IsLink(path.back())) {
      path.emplace_back();
    }
    return path;
  }

  void ResolveElement(GraphElementPattern& element) {
    if (element.labels) {
      element.labels->VisitNames([&](Identifier& label) {
        Identifier name{UseLabel(label).name};
        if (auto recorder = _binder.GetRecorder()) {
          recorder->NameInList(_ref.node, QualifiedColumnName{label},
                               QualifiedColumnName{name});
        }
        label = std::move(name);
      });
    }
    if (element.cost) {
      ResolveReferences(element.cost, &element, false);
      if (!_resolving) {
        CheckPlainExpression(_binder, *element.cost, "COST");
      }
    }
    if (element.where_clause) {
      ResolveReferences(element.where_clause, nullptr, false);
    }
  }

  static void KeepOwnConditions(
    GraphElementPattern& element,
    std::vector<std::unique_ptr<ParsedExpression>>& others) {
    if (element.where_clause) {
      element.where_clause = TakeWithin(std::move(element.where_clause), others,
                                        [&](const Identifier& variable) {
                                          return variable == element.variable;
                                        });
    }
  }

  static std::unique_ptr<ParsedExpression> TakeWithin(
    std::unique_ptr<ParsedExpression> condition,
    std::vector<std::unique_ptr<ParsedExpression>>& others,
    absl::FunctionRef<bool(const Identifier&)> within) {
    std::vector<std::unique_ptr<ParsedExpression>> conjuncts;
    Split(std::move(condition), conjuncts);
    const auto rest = absl::c_stable_partition(
      conjuncts, [&](const std::unique_ptr<ParsedExpression>& conjunct) {
        return absl::c_all_of(VariablesOf(*conjunct), within);
      });
    std::move(rest, conjuncts.end(), std::back_inserter(others));
    conjuncts.erase(rest, conjuncts.end());
    return ConjunctionExpression::Conjoin(std::move(conjuncts));
  }

  void ResolvePath(idx_t path_number) {
    auto& path = _paths[path_number];
    for (auto& condition : path.conditions) {
      ResolveReferences(condition, nullptr, false);
    }
    for (idx_t i = 0; i < path.elements.size(); ++i) {
      auto& element = path.elements[i];
      if (element.IsQuantified()) {
        ResolveRepeated(path_number, i);
      } else {
        ResolveElement(element);
        KeepOwnConditions(element, path.conditions);
      }
    }
  }

  void ResolveRepeated(idx_t path_number, idx_t position) {
    auto& element = _paths[path_number].elements[position];
    std::vector<std::unique_ptr<ParsedExpression>> conditions;
    const auto resolve = [&](GraphElementPattern& part) {
      ResolveElement(part);
      if (part.where_clause) {
        CheckRepeated(path_number, position, *part.where_clause);
      }
    };
    resolve(element);
    if (element.kind == GraphElementPatternKind::NESTED_PATH) {
      for (auto& part : element.path) {
        resolve(part);
        KeepOwnConditions(part, conditions);
      }
      if (element.where_clause) {
        conditions.push_back(std::move(element.where_clause));
      }
    } else {
      KeepOwnConditions(element, conditions);
      if (conditions.empty()) {
        return;
      }
      GraphElementPattern nested{
        .kind = GraphElementPatternKind::NESTED_PATH,
        .questioned = std::exchange(element.questioned, false),
        .min_count = std::exchange(element.min_count, {}),
        .max_count = std::exchange(element.max_count, {}),
      };
      nested.path.push_back(std::move(element));
      element = std::move(nested);
    }
    element.where_clause =
      ConjunctionExpression::Conjoin(std::move(conditions));
  }

  void CheckRepeated(idx_t path_number, idx_t position,
                     const ParsedExpression& condition) {
    if (!_resolving &&
        ExpressionBinder{_binder, _context}.HasAggregate(condition)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_GROUPING_ERROR),
                      ERR_MSG("aggregate functions are not allowed in a WHERE "
                              "clause inside a quantified pattern"));
    }
    CheckCondition(_paths[path_number], condition);
    ForEachVariable(condition, [&](const Identifier& variable) {
      const auto* group = FindGroup(variable);
      const bool other =
        group && (group->path != path_number || group->element != position);
      if (other || absl::c_linear_search(_path_variables, variable)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("a WHERE clause inside a quantified pattern cannot refer to "
                  "variable \"",
                  variable, "\""),
          ERR_DETAIL("It can refer to the elements of its own pattern and to "
                     "elements without a quantifier."));
      }
    });
  }

  void DeclarePath(const Identifier& variable) {
    if (variable.empty()) {
      return;
    }
    if (absl::c_linear_search(_path_variables, variable)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
        ERR_MSG("path variable \"", variable, "\" specified more than once"));
    }
    if (absl::c_linear_search(_variables, variable)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
                      ERR_MSG("path variable \"", variable,
                              "\" has the name of an element variable"));
    }
    _path_variables.push_back(variable);
  }

  static bool HasCost(const std::vector<GraphElementPattern>& path) {
    return absl::c_any_of(path, [](const GraphElementPattern& element) {
      return element.cost || HasCost(element.path);
    });
  }

  static void CheckCosts(const PathPattern& path) {
    const bool cheapest = path.search == GraphPathSearch::ANY_CHEAPEST;
    if (cheapest == HasCost(path.elements)) {
      return;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(cheapest ? "ANY CHEAPEST needs the COST of an edge pattern"
                       : "COST needs the path search prefix ANY CHEAPEST"));
  }

  void DeclareRows() {
    const auto& rows = _ref.rows;
    for (const auto& variable : rows.variables) {
      if (absl::c_linear_search(_variables, variable) ||
          absl::c_linear_search(_path_variables, variable)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
          ERR_MSG("variable \"", variable, "\" specified more than once"));
      }
      _variables.push_back(variable);
    }
    for (size_t i = 0; i != rows.paths.size(); ++i) {
      const auto& written = rows.paths[i];
      const auto match = FindName(_path_variables, written);
      if (match.is_ambiguous) {
        ThrowAmbiguousName(written, _ref.query_location);
      }
      if (!match) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
          ERR_MSG("path variable \"", written, "\" does not exist"));
      }
      const auto& variable = _path_variables[match.position];
      const auto path = PathNamed(variable).GetIndex();
      if (absl::c_linear_search(_row_paths, path)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
          ERR_MSG("path variable \"", variable, "\" specified more than once"));
      }
      if (auto recorder = _binder.GetRecorder()) {
        recorder->Name(_ref.node, i, variable);
      }
      _row_paths.push_back(path);
    }
    if (rows.kind == GraphRowKind::MATCH || !rows.paths.empty()) {
      return;
    }
    for (idx_t p = 0; p < _paths.size(); ++p) {
      auto& variable = _paths[p].variable;
      if (variable.empty()) {
        if (_paths.size() > 1) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("ONE ROW PER ", magic_enum::enum_name(rows.kind),
                    " over several path patterns needs a path variable for "
                    "each of them"),
            ERR_HINT("Name the path patterns, or list the paths to read in an "
                     "IN clause."));
        }
        variable = Fresh();
      }
      _row_paths.push_back(p);
    }
  }

  bool HasDifferentEdges() const {
    return _ref.match_mode == GraphMatchMode::DIFFERENT_EDGES;
  }

  void CheckMatchMode() const {
    if (HasDifferentEdges() && _paths.size() > 1 &&
        absl::c_any_of(_paths, [](const PathPattern& path) {
          return path.search != GraphPathSearch::ALL;
        })) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("DIFFERENT EDGES with a path search prefix needs a single "
                "path pattern"));
    }
  }

  void CheckPatterns() {
    _paths.reserve(_ref.path_patterns.size());
    for (const auto& written : _ref.path_patterns) {
      auto& path = _paths.emplace_back();
      const auto& own = written.prefix;
      const auto& kept = _ref.keep;
      const auto& chosen = kept.search == GraphPathSearch::ALL ? own : kept;
      const auto mode = std::max(own.mode, kept.mode);
      path.variable = written.variable;
      path.search = chosen.search;
      path.count = chosen.count;
      if (path.search == GraphPathSearch::SHORTEST && path.count == 1) {
        path.search = GraphPathSearch::ANY_SHORTEST;
      }
      path.mode = mode == GraphPathMode::TRAIL ? GraphPathMode::WALK : mode;
      path.trail = own.mode == GraphPathMode::TRAIL ||
                   kept.mode == GraphPathMode::TRAIL || HasDifferentEdges();
      std::vector<GraphElementPattern> elements;
      Normalize(written.elements, elements, path.conditions, false);
      path.elements = Connected(std::move(elements));
    }
    CheckMatchMode();
    for (const auto& path : _paths) {
      for (const auto& element : path.elements) {
        Declare(element.variable);
        for (const auto& inner : element.path) {
          Declare(inner.variable);
        }
      }
    }
    for (idx_t p = 0; p < _paths.size(); ++p) {
      DeclarePath(_paths[p].variable);
      for (idx_t i = 0; i < _paths[p].elements.size(); ++i) {
        if (_paths[p].elements[i].IsQuantified()) {
          CheckQuantifier(p, i);
        }
      }
    }
    for (idx_t p = 0; p < _paths.size(); ++p) {
      if (_part == Part::TABLE) {
        ResolvePath(p);
        CheckCosts(_paths[p]);
      }
      for (const auto& condition : _paths[p].conditions) {
        CheckCondition(_paths[p], *condition);
        FilterGroups(p, *condition);
      }
    }
    if (_ref.where_clause) {
      auto where = _ref.where_clause->Copy();
      ResolveReferences(where, nullptr, false);
      if (_part == Part::SELECTION) {
        FilterGroups(0, *where);
      }
      std::vector<std::unique_ptr<ParsedExpression>> conjuncts;
      Split(std::move(where), conjuncts);
      _conjuncts.reserve(conjuncts.size());
      for (auto& conjunct : conjuncts) {
        _conjuncts.push_back({.expression = std::move(conjunct)});
      }
    }
  }

  static void CheckCondition(const PathPattern& path,
                             const ParsedExpression& condition) {
    ForEachVariable(condition, [&](const Identifier& variable) {
      if (variable == path.variable) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("path variable \"", variable,
                  "\" cannot be used inside its own path pattern"));
      }
      if (path.search != GraphPathSearch::ALL &&
          absl::c_none_of(path.elements, [&](const auto& element) {
            return Declares(element, variable);
          })) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("a WHERE clause inside a path pattern with a path search "
                  "prefix cannot refer to variable \"",
                  variable, "\" of another path pattern"));
      }
    });
  }

  void FilterGroups(idx_t path_number, const ParsedExpression& condition) {
    ForEachVariable(condition, [&](const Identifier& variable) {
      auto* group = FindGroup(variable);
      if (group && group->path == path_number) {
        FilterBy(*group, variable);
      }
    });
  }

  void FilterBy(Group& group, const Identifier& variable) const {
    const auto& path = _paths[group.path];
    if (path.IsWalk() && !path.elements[group.element].max_count.IsValid()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("element variable \"", variable,
                "\" is bound by a quantifier without an upper bound and cannot "
                "be used in a WHERE clause inside the path pattern"),
        ERR_HINT("Give the quantifier an upper bound or use a path mode such "
                 "as TRAIL."));
    }
    group.filtered = true;
  }

  bool IsClosure(idx_t path_number) const {
    const auto own = [&](const Group& group) {
      return group.path == path_number;
    };
    const auto group = absl::c_find_if(_groups, own);
    return _paths[path_number].elements.size() == 3 &&
           absl::c_count_if(_groups, own) == 1 && group->closure &&
           !group->filtered && group->element == 1;
  }

  bool FindsOnePathPerPair(idx_t path_number) const {
    const auto& path = _paths[path_number];
    return path.IsWalk() && path.count == 1 &&
           (path.search == GraphPathSearch::ANY ||
            path.search == GraphPathSearch::ANY_SHORTEST ||
            path.search == GraphPathSearch::ANY_CHEAPEST) &&
           IsClosure(path_number);
  }

  static const GraphElementPattern* OnlyEdge(const GraphElementPattern& group) {
    if (group.IsEdge()) {
      return &group;
    }
    const auto is_edge = [](const auto& element) { return element.IsEdge(); };
    return absl::c_count_if(group.path, is_edge) == 1
             ? &*absl::c_find_if(group.path, is_edge)
             : nullptr;
  }

  const Identifier& VariableOf(GraphElementPattern& element) {
    if (element.variable.empty()) {
      element.variable = Fresh();
    }
    return element.variable;
  }

  void DropImpliedMode(idx_t path_number) {
    auto& path = _paths[path_number];
    const bool acyclic = path.mode == GraphPathMode::ACYCLIC;
    if (acyclic && !(HasDifferentEdges() && _paths.size() > 1)) {
      path.trail = false;
    }
    if (path.IsWalk() || path.search == GraphPathSearch::ALL ||
        path.count != 1 || !IsClosure(path_number)) {
      return;
    }
    const auto& group = path.elements[1];
    const auto* edge = OnlyEdge(group);
    const auto min = group.min_count.GetIndex();
    if (!edge || min > 1) {
      return;
    }
    if (min == 1 && acyclic) {
      _conjuncts.push_back(
        {.expression = Not(SameElement(VariableOf(path.elements.front()),
                                       VariableOf(path.elements.back())))});
    } else if (min == 1 && path.trail &&
               edge->kind == GraphElementPatternKind::EDGE_ANY) {
      return;
    }
    path.mode = GraphPathMode::WALK;
    path.trail = false;
  }

  bool SelectsPaths(idx_t path_number) const {
    const auto& path = _paths[path_number];
    return path.search != GraphPathSearch::ALL &&
           absl::c_any_of(path.elements, IsLink) &&
           !FindsOnePathPerPair(path_number);
  }

  static void Split(std::unique_ptr<ParsedExpression> expression,
                    std::vector<std::unique_ptr<ParsedExpression>>& conjuncts) {
    if (expression->GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
      conjuncts.push_back(std::move(expression));
      return;
    }
    for (auto& child :
         downCast<ConjunctionExpression>(*expression).GetChildrenMutable()) {
      Split(std::move(child), conjuncts);
    }
  }

  static std::vector<Identifier> VariablesOf(
    const ParsedExpression& expression) {
    std::vector<Identifier> variables;
    ForEachVariable(expression, [&](const Identifier& variable) {
      if (!absl::c_linear_search(variables, variable)) {
        variables.push_back(variable);
      }
    });
    return variables;
  }

  void DetachSelections() {
    for (idx_t p = 0; p < _paths.size(); ++p) {
      DropImpliedMode(p);
      if (SelectsPaths(p)) {
        Detach(p);
      }
    }
    if (_selections.empty()) {
      return;
    }
    FunctionFinder finder{_binder, _context};
    const auto extract = [&](std::unique_ptr<ParsedExpression>& expression) {
      Extract(expression, finder,
              [&](std::unique_ptr<ParsedExpression>& value,
                  const Group* group) -> std::unique_ptr<ParsedExpression> {
                auto* selection = group
                                    ? SelectionOf(group->path)
                                    : SelectionWith(*PropertyVariable(*value));
                return selection
                         ? ReadFrom(selection->query->columns,
                                    selection->variable, std::move(value))
                         : nullptr;
              });
    };
    for (auto& conjunct : _conjuncts) {
      if (!finder.RunsOnce(*conjunct.expression)) {
        MoveInside(conjunct);
      }
      extract(conjunct.expression);
    }
    for (auto& path : _paths) {
      absl::c_for_each(path.conditions, extract);
      for (auto& element : path.elements) {
        if (element.where_clause) {
          extract(element.where_clause);
        }
      }
    }
    absl::c_for_each(_items, extract);
    std::erase_if(_groups, [&](const Group& group) {
      return SelectionOf(group.path) != nullptr;
    });
  }

  void Detach(idx_t path_number) {
    auto& path = _paths[path_number];
    auto& selection = _selections.emplace_back();
    selection.path = path_number;
    selection.variable = Fresh();
    const auto end = [&](GraphElementPattern& written) {
      selection.ends.push_back(VariableOf(written));
      GraphElementPattern vertex;
      vertex.variable = written.variable;
      vertex.labels = written.labels;
      return vertex;
    };
    std::vector<GraphElementPattern> elements;
    elements.push_back(end(path.elements.front()));
    elements.push_back({.kind = GraphElementPatternKind::EDGE_RIGHT,
                        .variable = selection.variable});
    elements.push_back(end(path.elements.back()));
    std::swap(path.elements, elements);
    const auto keep = [&](const Identifier& variable) {
      if (variable.empty() || absl::c_linear_search(selection.ends, variable) ||
          absl::c_linear_search(selection.inner, variable)) {
        return;
      }
      if (UsedElsewhere(variable, path_number, {})) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("element variable \"", variable,
                  "\" cannot be used in another path pattern"),
          ERR_DETAIL("Only the first and the last vertex of a path pattern "
                     "with a path search prefix can be shared with other "
                     "path patterns."));
      }
      selection.inner.push_back(variable);
    };
    selection.filtered = !path.conditions.empty();
    for (const auto& element : elements) {
      selection.filtered |= element.where_clause != nullptr;
      keep(element.variable);
      for (const auto& inner : element.path) {
        selection.filtered |= inner.where_clause != nullptr;
        keep(inner.variable);
      }
    }
    keep(path.variable);
    selection.query = std::make_unique<GraphTableRef>();
    selection.query->match_mode = MatchModeOf(std::exchange(path.trail, false));
    selection.query->path_patterns.push_back({
      .variable = std::exchange(path.variable, {}),
      .prefix = {.search = std::exchange(path.search, GraphPathSearch::ALL),
                 .mode = std::exchange(path.mode, GraphPathMode::WALK),
                 .count = std::exchange(path.count, 1)},
      .elements = std::move(elements),
    });
    selection.query->where_clause =
      ConjunctionExpression::Conjoin(std::exchange(path.conditions, {}));
  }

  Selection* SelectionOf(idx_t path_number) {
    const auto found =
      absl::c_find_if(_selections, [&](const Selection& selection) {
        return selection.path == path_number;
      });
    return found == _selections.end() ? nullptr : &*found;
  }

  Selection* SelectionWith(const Identifier& variable) {
    const auto found =
      absl::c_find_if(_selections, [&](const Selection& selection) {
        return absl::c_linear_search(selection.inner, variable);
      });
    return found == _selections.end() ? nullptr : &*found;
  }

  void MoveInside(Conjunct& conjunct) {
    const auto variables = VariablesOf(*conjunct.expression);
    if (variables.empty()) {
      return;
    }
    for (idx_t i = 0; i < _selections.size(); ++i) {
      auto& selection = _selections[i];
      if (absl::c_any_of(variables, [&](const Identifier& variable) {
            return !absl::c_linear_search(selection.ends, variable);
          })) {
        continue;
      }
      auto& where = selection.query->where_clause;
      auto copy = conjunct.expression->Copy();
      where = where ? ConjunctionExpression::Conjoin(std::move(where),
                                                     std::move(copy))
                    : std::move(copy);
      selection.filtered = true;
      conjunct.selections.push_back(i);
    }
  }

  void Extract(std::unique_ptr<ParsedExpression>& expression,
               FunctionFinder& finder, Reader read) {
    const auto replaced = [&](const Group* group) {
      auto alias = expression->GetAlias();
      auto value = read(expression, group);
      if (!value) {
        return false;
      }
      value->SetAlias(std::move(alias));
      expression = std::move(value);
      return true;
    };
    switch (expression->GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        if (PropertyVariable(*expression)) {
          replaced(nullptr);
        }
        return;
      case ExpressionClass::LAMBDA: {
        auto& lambda = downCast<LambdaExpression>(*expression);
        _lambda_parameters.push_back(lambda.ParameterNames());
        Extract(lambda.RightMutable(), finder, read);
        _lambda_parameters.pop_back();
        return;
      }
      case ExpressionClass::FUNCTION: {
        const auto& function = downCast<FunctionExpression>(*expression);
        const auto* group =
          finder.IsAggregate(function) ? ReferencedGroup(function) : nullptr;
        if (group && replaced(group)) {
          return;
        }
        break;
      }
      default:
        break;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        Extract(child, finder, read);
      });
  }

  std::unique_ptr<ParsedExpression> ReadFrom(
    std::vector<std::unique_ptr<ParsedExpression>>& columns,
    const Identifier& table, std::unique_ptr<ParsedExpression> value) const {
    if (value->GetExpressionClass() == ExpressionClass::FUNCTION) {
      CheckPayload(downCast<FunctionExpression>(*value));
    }
    const auto index = Listed(columns, std::move(value));
    columns[index]->SetAlias(Hidden("x", index));
    return ColumnRefExpression::Resolved(Hidden("x", index), table);
  }

  std::unique_ptr<ParsedExpression> ReadPaths(
    absl::FunctionRef<std::unique_ptr<ParsedExpression>(const Identifier& path)>
      value_of) {
    std::vector<std::unique_ptr<ParsedExpression>> values;
    values.reserve(_row_paths.size());
    for (const auto path : _row_paths) {
      values.push_back(value_of(_paths[path].variable));
    }
    if (values.size() == 1) {
      return ReadFrom(_items, Hidden("rows"), std::move(values.front()));
    }
    return Call("list_extract",
                ReadFrom(_items, Hidden("rows"), ListOf(std::move(values))),
                Of("rows", "path"));
  }

  std::unique_ptr<ParsedExpression> PathLengths() {
    return ReadPaths([](const Identifier& path) {
      return ColumnRefExpression::Resolved(Hidden("length"), path);
    });
  }

  std::unique_ptr<ParsedExpression> ReadStep(idx_t row_variable,
                                             const Identifier& name) {
    const bool edge = row_variable == 1;
    const bool second = row_variable == 2;
    auto step = Of("rows", "step");
    if (name == Hidden("number")) {
      auto number = Call("+", Call("*", step->Copy(), BigInt(2)),
                         BigInt(static_cast<idx_t>(second)));
      if (!edge && !second) {
        return Call("-", std::move(number), BigInt(1));
      }
      return Choose(std::make_unique<ComparisonExpression>(
                      ExpressionType::COMPARE_LESSTHANOREQUALTO,
                      std::move(step), PathLengths()),
                    std::move(number), NullOf(LogicalType::BIGINT));
    }
    auto values = ReadPaths([&](const Identifier& path) {
      return ListAlong(path, edge ? "edges" : "vertices", name);
    });
    return Call(
      "list_extract", std::move(values),
      second ? Call("+", std::move(step), BigInt(1)) : std::move(step));
  }

  void CheckRowProperty(const ParsedExpression& reference, bool edge) const {
    const auto& name = PropertyName(reference);
    if (IsComputed(name) ||
        absl::c_any_of(_elements, [&](const GraphElement& element) {
          return element.edge == edge &&
                 ElementProperty(element, PropertyNamed(name).oid);
        })) {
      return;
    }
    ThrowNoProperty(name, *PropertyVariable(reference));
  }

  std::unique_ptr<ParsedExpression> ReadRow(
    std::unique_ptr<ParsedExpression> value) {
    if (const auto* variable = PropertyVariable(*value)) {
      const auto& name = PropertyName(*value);
      if (*variable == Hidden("rows")) {
        return name == Hidden("match")
                 ? std::move(value)
                 : ReadPaths([](const Identifier& path) {
                     return IsComputed(path) ? NullOf(LogicalType::VARCHAR)
                                             : ConstantExpression::String(
                                                 path.GetIdentifierName());
                   });
      }
      if (const auto row = RowVariable(*variable); row.IsValid()) {
        CheckRowProperty(*value, row.GetIndex() == 1);
        return ReadStep(row.GetIndex(), name);
      }
    }
    return ReadFrom(_items, Hidden("rows"), std::move(value));
  }

  void TakeRows() {
    FunctionFinder finder{_binder, _context};
    _rows = std::exchange(_items, {});
    _row_names = std::exchange(_names, {});
    for (auto& row : _rows) {
      Extract(row, finder,
              [&](std::unique_ptr<ParsedExpression>& value, const Group*) {
                return ReadRow(std::move(value));
              });
      SelectAllRows(*row);
    }
    if (_ref.rows.kind != GraphRowKind::MATCH) {
      _row_count = PathLengths();
    } else if (_items.empty()) {
      ReadFrom(_items, Hidden("rows"), ConstantExpression::Boolean(true));
    }
    for (const auto& item : _items) {
      _names.push_back(item->GetAlias());
    }
  }

  std::unique_ptr<QueryNode> EachRow(std::unique_ptr<QueryNode> matches) {
    const auto number_to = [](std::unique_ptr<ParsedExpression> last) {
      return Call("unnest", Call("range", BigInt(1),
                                 Call("+", std::move(last), BigInt(1))));
    };
    const auto add = [&](std::string_view name,
                         std::unique_ptr<ParsedExpression> value) {
      auto node = std::make_unique<SelectNode>();
      for (const auto& column : _names) {
        Add(*node, ColumnRefExpression::Resolved(column, Hidden("rows")),
            column);
      }
      Add(*node, std::move(value), _names.emplace_back(Hidden(name)));
      node->from_table = Derived(std::move(matches), Hidden("rows"));
      matches = std::move(node);
    };
    if (_numbered) {
      add("match", Window("row_number"));
    }
    if (_row_paths.size() > 1) {
      add("path", number_to(BigInt(_row_paths.size())));
    }
    if (_row_count) {
      const bool steps = _ref.rows.kind == GraphRowKind::STEP;
      add("step",
          number_to(steps ? Call("greatest", std::move(_row_count), BigInt(1))
                          : Call("+", std::move(_row_count), BigInt(1))));
    }
    auto node = std::make_unique<SelectNode>();
    for (idx_t i = 0; i < _rows.size(); ++i) {
      Add(*node, std::move(_rows[i]), _row_names[i]);
    }
    node->from_table = Derived(std::move(matches), Hidden("rows"));
    return node;
  }

  idx_t Listed(std::vector<std::unique_ptr<ParsedExpression>>& list,
               std::unique_ptr<ParsedExpression> value) const {
    const auto found = absl::c_find_if(
      list, [&](const auto& existing) { return existing->Equals(*value); });
    const auto index = static_cast<idx_t>(found - list.begin());
    if (found == list.end()) {
      list.push_back(std::move(value));
    } else if (auto recorder = _binder.GetRecorder()) {
      recorder->SameAs(*value, **found);
    }
    return index;
  }

  static const StarExpression* StarIn(const ParsedExpression& expression) {
    if (expression.GetExpressionClass() == ExpressionClass::STAR) {
      const auto& star = downCast<StarExpression>(expression);
      return star.Expression() && !star.IsColumns() ? nullptr : &star;
    }
    const StarExpression* star = nullptr;
    if (!Binder::CountedRelation(expression)) {
      ParsedExpressionIterator::EnumerateChildren(
        expression, [&](const ParsedExpression& child) {
          star = star ? star : StarIn(child);
        });
    }
    return star;
  }

  void AddProperties(Binder& tables, const Identifier& variable) const {
    PathFactor element;
    if (NamesEdge(variable)) {
      element.kind = GraphElementPatternKind::EDGE_ANY;
    }
    const auto require = [&](const GraphElementPattern& pattern) {
      if (pattern.variable == variable) {
        element.Require(pattern.labels);
      }
    };
    for (const auto& path : _paths) {
      for (const auto& pattern : path.elements) {
        require(pattern);
        absl::c_for_each(pattern.path, require);
      }
    }
    ResolveCandidates(element);
    absl::c_sort(element.candidates);
    auto properties = sdb::catalog::ByOid(_graph.properties);
    std::vector<Identifier> names;
    std::vector<LogicalType> types;
    for (const auto candidate : element.candidates) {
      for (const auto& label : _elements[candidate].labels) {
        if (!absl::c_linear_search(element.labels, label.label)) {
          continue;
        }
        for (const auto& listed : label.properties) {
          if (const auto property = properties.extract(listed.property)) {
            names.emplace_back(property.mapped()->name);
            types.push_back(property.mapped()->type);
          }
        }
      }
    }
    tables.bind_context.AddGenericBinding(tables.GenerateTableIndex(), variable,
                                          names, types);
  }

  void ExpandStar(std::unique_ptr<ParsedExpression> item,
                  const StarExpression& star,
                  std::vector<std::unique_ptr<ParsedExpression>>& expanded) {
    const auto tables = Binder::CreateBinder(_context, &_binder);
    bool outside = false;
    if (star.RelationName().empty()) {
      bool found = false;
      for (const auto& variable : _variables) {
        const auto* group = FindGroup(variable);
        if (!group || group->questioned) {
          AddProperties(*tables, variable);
          found = true;
        }
      }
      if (!found) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("\"*\" needs an element variable that is not bound by a "
                  "quantifier"));
      }
    } else {
      const auto relation = RelationOf(star);
      CheckNamesNoPath(relation);
      const auto* variable = FindVariable(relation);
      outside = !variable;
      if (variable) {
        AddProperties(*tables, *variable);
      }
    }
    std::vector<ColumnSource> sources;
    auto i = expanded.size();
    tables->ExpandStarExpression(std::move(item), expanded, &sources);
    for (; outside && i < sources.size(); ++i) {
      if (expanded[i]->GetAlias().empty()) {
        expanded[i]->SetAlias(std::move(sources[i].name));
      }
    }
  }

  void ExpandStars() {
    if (absl::c_none_of(_items,
                        [](const auto& item) { return StarIn(*item); })) {
      return;
    }
    std::vector<std::unique_ptr<ParsedExpression>> expanded;
    for (auto& item : _items) {
      if (const auto* star = StarIn(*item)) {
        ExpandStar(std::move(item), *star, expanded);
      } else {
        expanded.push_back(std::move(item));
      }
    }
    if (expanded.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("COLUMNS has no columns: its \"*\" stands for no "
                              "property"));
    }
    _items = std::move(expanded);
    if (auto recorder = _binder.GetRecorder()) {
      for (const auto& item : _items) {
        recorder->Number(*item);
      }
      recorder->Arguments(_ref.node, CopyOf(_items));
    }
  }

  void NameColumns() {
    _items = CopyOf(_ref.columns);
    if (_part == Part::TABLE) {
      ExpandStars();
    }
    _names.reserve(_items.size());
    for (auto& item : _items) {
      ResolveReferences(item, nullptr, true);
      if (item->GetAlias().empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("complex graph table column must specify an "
                                "explicit column name"));
      }
      _names.push_back(item->GetAlias());
    }
  }

  void CheckColumnFunctions() {
    ExpressionBinder probe{_binder, _context};
    bool aggregate = false;
    bool window = false;
    bool set_returning = false;
    for (const auto& column : _rows.empty() ? _columns : _rows) {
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

  static Identifier Instance(const Identifier& variable, idx_t iteration) {
    return Identifier{
      absl::StrCat(kHiddenColumn, variable, "#", iteration + 1)};
  }

  static std::string_view Original(const Identifier& variable) {
    std::string_view name = variable;
    if (absl::ConsumePrefix(&name, kHiddenColumn)) {
      name = name.substr(0, name.rfind('#'));
    }
    return name;
  }

  static void Instantiate(ParsedExpression& expression, const Group& group,
                          idx_t iteration) {
    if (const auto* variable = PropertyVariable(expression);
        variable && absl::c_linear_search(group.variables, *variable)) {
      downCast<ColumnRefExpression>(expression).ColumnNamesMutable()[0] =
        Instance(*variable, iteration);
    }
    ParsedExpressionIterator::EnumerateChildren(
      expression,
      [&](ParsedExpression& child) { Instantiate(child, group, iteration); });
  }

  static void Instantiate(GraphElementPattern& element, const Group& group,
                          idx_t iteration) {
    element.questioned = false;
    element.min_count = optional_idx{};
    element.max_count = optional_idx{};
    if (!element.variable.empty()) {
      element.variable = Instance(element.variable, iteration);
    }
    if (element.where_clause) {
      Instantiate(*element.where_clause, group, iteration);
    }
    if (element.cost) {
      Instantiate(*element.cost, group, iteration);
    }
    for (auto& inner : element.path) {
      Instantiate(inner, group, iteration);
    }
  }

  Group* ReferencedGroup(const ParsedExpression& expression) {
    Group* referenced = nullptr;
    ForEachVariable(expression, [&](const Identifier& variable) {
      auto* group = FindGroup(variable);
      if (!group || group->questioned) {
        return;
      }
      if (referenced && referenced != group) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_GROUPING_ERROR),
                        ERR_MSG("an aggregate function cannot refer to more "
                                "than one quantified element variable"));
      }
      referenced = group;
    });
    return referenced;
  }

  void CheckPayload(const ParsedExpression& expression,
                    std::vector<identifier_set_t>& own_parameters) const {
    switch (expression.GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF: {
        const auto& column = downCast<ColumnRefExpression>(expression);
        if (!column.resolved &&
            !LambdaExpression::IsLambdaParameter(own_parameters, column) &&
            LambdaExpression::IsLambdaParameter(_lambda_parameters, column)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("an aggregate function over the element variables of a "
                    "quantified pattern cannot refer to the parameters of a "
                    "lambda around it"));
        }
        return;
      }
      case ExpressionClass::LAMBDA: {
        const auto& lambda = downCast<LambdaExpression>(expression);
        own_parameters.push_back(lambda.ParameterNames());
        CheckPayload(lambda.Right(), own_parameters);
        own_parameters.pop_back();
        return;
      }
      default:
        break;
    }
    ParsedExpressionIterator::EnumerateChildren(
      expression, [&](const ParsedExpression& child) {
        CheckPayload(child, own_parameters);
      });
  }

  void CheckPayload(const FunctionExpression& function) const {
    std::vector<identifier_set_t> own_parameters;
    CheckPayload(function, own_parameters);
  }

  static bool IsListed(const FunctionExpression& function, const Group& group) {
    const auto& arguments = function.GetArguments();
    return !function.Distinct() && !function.Filter() &&
           !function.ExportState() && function.OrderBy()->orders.empty() &&
           absl::c_all_of(
             arguments | std::views::drop(1),
             [](const FunctionArgument& argument) {
               return argument.GetExpression().GetExpressionClass() ==
                      ExpressionClass::CONSTANT;
             }) &&
           absl::c_all_of(
             VariablesOf(function), [&](const Identifier& variable) {
               return absl::c_linear_search(group.variables, variable);
             });
  }

  std::unique_ptr<ParsedExpression> AggregateRows(
    const FunctionExpression& function, const Group& group) const {
    std::vector<std::unique_ptr<ParsedExpression>> repeated;
    std::vector<std::unique_ptr<ParsedExpression>> outer;
    const auto read = [&](std::vector<std::unique_ptr<ParsedExpression>>& from,
                          const ParsedExpression& reference,
                          std::unique_ptr<ParsedExpression> value) {
      const Identifier name{reference.ToString()};
      from[Listed(from, std::move(value))]->SetAlias(name);
      return std::make_unique<ColumnRefExpression>(name, Hidden("rows"));
    };
    auto aggregate = function.Copy();
    if (Binder::CountedRelation(*aggregate)) {
      auto& counted =
        downCast<FunctionExpression>(*aggregate).GetArgumentsMutable()[0];
      const auto& star = counted.GetExpression();
      counted = FunctionArgument(
        read(repeated, star, Call("range", Aggregate("count", star.Copy()))));
    }
    ReplaceReferences(aggregate, [&](const ParsedExpression& reference) {
      return absl::c_linear_search(group.variables,
                                   *PropertyVariable(reference))
               ? read(repeated, reference,
                      Aggregate("array_agg", reference.Copy()))
               : read(outer, reference, reference.Copy());
    });
    auto node = std::make_unique<SelectNode>();
    node->select_list.push_back(std::move(aggregate));
    auto subquery = SubqueryExpression::Scalar(std::move(node));
    subquery->GetChildMutable() =
      ListOf(List(ListOf(std::move(repeated)), ListOf(std::move(outer))));
    subquery->SetAlias(function.GetAlias());
    return subquery;
  }

  static void SelectRows(SubqueryExpression& subquery) {
    auto rows = std::make_unique<SelectNode>();
    const auto inputs = std::exchange(subquery.GetChildMutable(), nullptr);
    bool repeated = true;
    for (auto& values :
         downCast<FunctionExpression>(*inputs).GetArgumentsMutable()) {
      for (auto& argument :
           downCast<FunctionExpression>(*values.GetExpressionMutable())
             .GetArgumentsMutable()) {
        auto& value = argument.GetExpressionMutable();
        auto name = value->GetAlias();
        Add(*rows,
            repeated ? Call("unnest", std::move(value)) : std::move(value),
            std::move(name));
      }
      repeated = false;
    }
    rows->from_table = std::make_unique<EmptyTableRef>();
    downCast<SelectNode>(*subquery.SubqueryMutable()->node).from_table =
      Derived(std::move(rows), Hidden("rows"));
  }

  static void SelectAllRows(ParsedExpression& expression) {
    ParsedExpressionIterator::EnumerateChildren(
      expression, [](ParsedExpression& child) { SelectAllRows(child); });
    if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
      SelectRows(downCast<SubqueryExpression>(expression));
    }
  }

  void GatherAggregates(std::unique_ptr<ParsedExpression>& expression,
                        FunctionFinder& finder, bool in_lambda) {
    if (expression->GetExpressionClass() == ExpressionClass::FUNCTION) {
      const auto& function = downCast<FunctionExpression>(*expression);
      const auto* group =
        finder.Aggregates(function) ? ReferencedGroup(function) : nullptr;
      if (group &&
          !(finder.IsAggregate(function) && IsListed(function, *group))) {
        if (in_lambda) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG("this form of an aggregate function over the element "
                    "variables of a quantified pattern is not supported in a "
                    "lambda"),
            ERR_DETAIL("In a lambda it cannot have DISTINCT, FILTER, ORDER BY "
                       "or a second argument that is not a constant, and "
                       "cannot refer to element variables outside the "
                       "pattern."));
        }
        expression = AggregateRows(function, *group);
      }
      if (group) {
        return;
      }
    }
    in_lambda |= expression->GetExpressionClass() == ExpressionClass::LAMBDA;
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        GatherAggregates(child, finder, in_lambda);
      });
  }

  void GatherAggregates() {
    FunctionFinder finder{_binder, _context};
    const auto gather = [&](std::unique_ptr<ParsedExpression>& expression) {
      GatherAggregates(expression, finder, false);
    };
    absl::c_for_each(_items, gather);
    for (auto& conjunct : _conjuncts) {
      gather(conjunct.expression);
    }
    for (auto& path : _paths) {
      absl::c_for_each(path.conditions, gather);
    }
  }

  idx_t Payload(Group& group, const ParsedExpression& argument) const {
    auto payload = argument.Copy();
    Instantiate(*payload, group, 0);
    return Listed(group.payloads, std::move(payload));
  }

  std::unique_ptr<ParsedExpression> NoneOf(
    const ParsedExpression& value) const {
    auto none = value.Copy();
    ReplaceReferences(none, [&](const ParsedExpression& reference) {
      return NullOf(TypeOf(reference));
    });
    return Choose(ConstantExpression::Boolean(false),
                  Call("list_value", std::move(none)), Call("list_value"));
  }

  std::unique_ptr<ParsedExpression> AggregateOverGroup(
    const FunctionExpression& function, Group& group) {
    const auto& aggregate = *_binder.FindFunctions(function).function;
    if (auto recorder = _binder.GetRecorder()) {
      recorder->Found(function.node, aggregate);
    }
    if (Binder::CountedRelation(function)) {
      if (group.closure) {
        return ColumnRefExpression::Resolved(Hidden("len"),
                                             group.closure_variable);
      }
      return BigInt(group.count);
    }
    if (group.closure) {
      CheckPayload(function);
    }
    const auto& arguments = function.GetArguments();
    const auto& aggregated = arguments[0].GetExpression();
    std::unique_ptr<ParsedExpression> list;
    if (group.closure) {
      list = ColumnRefExpression::Resolved(
        Hidden("g", Payload(group, aggregated)), group.closure_variable);
    } else if (group.count != 0) {
      std::vector<std::unique_ptr<ParsedExpression>> values;
      values.reserve(group.count);
      for (idx_t iteration = 0; iteration < group.count; ++iteration) {
        Instantiate(*values.emplace_back(aggregated.Copy()), group, iteration);
      }
      list = ListOf(std::move(values));
    } else {
      list = NoneOf(aggregated);
    }
    auto call =
      List(std::move(list),
           ConstantExpression::String(std::string{aggregate.header.name}));
    for (size_t i = 1; i < arguments.size(); ++i) {
      call.push_back(arguments[i].GetExpression().Copy());
    }
    return FunctionExpression::Builtin(Identifier{"list_aggregate"},
                                       std::move(call));
  }

  optional_idx PathNamed(const Identifier& variable) const {
    const auto found = absl::c_find_if(_paths, [&](const PathPattern& path) {
      return !path.variable.empty() && path.variable == variable;
    });
    return found == _paths.end()
             ? optional_idx{}
             : optional_idx{static_cast<idx_t>(found - _paths.begin())};
  }

  static std::unique_ptr<ParsedExpression> StepList(
    const ParsedExpression& list) {
    return ListAlong(Hidden("step"),
                     PropertyName(list) == Hidden("edges") ? "edges" : "ends",
                     *ListedValue(list));
  }

  void ListElements(idx_t path_number, const ParsedExpression& reference) {
    if (!ListedValue(reference)) {
      return;
    }
    for (auto& group : _groups) {
      if (group.path == path_number && group.closure) {
        Payload(group, *StepList(reference));
      }
    }
  }

  void ExpandProperty(std::unique_ptr<ParsedExpression>& reference) {
    const auto* variable = PropertyVariable(*reference);
    if (!variable) {
      return;
    }
    if (const auto path = PathNamed(*variable); path.IsValid()) {
      ListElements(path.GetIndex(), *reference);
      return;
    }
    const auto* group = FindGroup(*variable);
    if (!group) {
      return;
    }
    if (!group->questioned) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_GROUPING_ERROR),
                      ERR_MSG("element variable \"", *variable,
                              "\" is bound by a quantifier and must be used "
                              "in an aggregate function"));
    }
    if (group->count != 0) {
      Instantiate(*reference, *group, 0);
      return;
    }
    auto null = NullOf(TypeOf(*reference));
    null->SetAlias(reference->GetAlias());
    reference = std::move(null);
  }

  void ExpandReferences(std::unique_ptr<ParsedExpression>& expression,
                        FunctionFinder& finder) {
    switch (expression->GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        ExpandProperty(expression);
        return;
      case ExpressionClass::LAMBDA: {
        auto& lambda = downCast<LambdaExpression>(*expression);
        _lambda_parameters.push_back(lambda.ParameterNames());
        ExpandReferences(lambda.RightMutable(), finder);
        _lambda_parameters.pop_back();
        return;
      }
      case ExpressionClass::FUNCTION: {
        const auto& function = downCast<FunctionExpression>(*expression);
        auto* group =
          finder.IsAggregate(function) ? ReferencedGroup(function) : nullptr;
        if (group) {
          auto value = AggregateOverGroup(function, *group);
          value->SetAlias(expression->GetAlias());
          expression = std::move(value);
        }
        break;
      }
      default:
        break;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        ExpandReferences(child, finder);
      });
  }

  std::unique_ptr<ParsedExpression> Expanded(
    const ParsedExpression& expression) {
    auto expanded = expression.Copy();
    if (!_groups.empty()) {
      FunctionFinder finder{_binder, _context};
      ExpandReferences(expanded, finder);
    }
    return expanded;
  }

  std::vector<std::vector<GraphElementPattern>> Expand() {
    std::vector<std::vector<GraphElementPattern>> patterns;
    patterns.reserve(_paths.size());
    _extras.clear();
    auto group = _groups.begin();
    for (idx_t p = 0; p < _paths.size(); ++p) {
      patterns.push_back(ExpandPath(p, group));
    }
    _columns.clear();
    for (const auto& item : _items) {
      _columns.push_back(Expanded(*item));
    }
    _wheres.clear();
    for (const auto& conjunct : _conjuncts) {
      _wheres.push_back(Expanded(*conjunct.expression));
    }
    for (const auto& path : _paths) {
      for (const auto& condition : path.conditions) {
        _extras.push_back(Expanded(*condition));
      }
    }
    return patterns;
  }

  std::vector<GraphElementPattern> ExpandPath(
    idx_t path_number, std::vector<Group>::iterator& group) {
    std::vector<GraphElementPattern> pattern;
    const auto& elements = _paths[path_number].elements;
    for (idx_t i = 0; i < elements.size(); ++i) {
      const auto& element = elements[i];
      if (group == _groups.end() || group->path != path_number ||
          group->element != i) {
        pattern.push_back(element.Copy());
        continue;
      }
      group->payloads.clear();
      const bool nested = element.kind == GraphElementPatternKind::NESTED_PATH;
      for (idx_t iteration = 0; iteration < group->count; ++iteration) {
        auto copy = element.Copy();
        Instantiate(copy, *group, iteration);
        if (!nested) {
          pattern.push_back(std::move(copy));
          continue;
        }
        absl::c_move(copy.path, std::back_inserter(pattern));
        if (copy.where_clause) {
          Split(std::move(copy.where_clause), _extras);
        }
      }
      if (group->closure) {
        GraphElementPattern closure{
          .kind = GraphElementPatternKind::NESTED_PATH,
          .variable = Fresh(),
          .min_count = element.min_count,
          .max_count = element.max_count,
        };
        auto copy = element.Copy();
        Instantiate(copy, *group, 0);
        if (nested) {
          closure.where_clause = std::move(copy.where_clause);
          closure.path = std::move(copy.path);
        } else {
          closure.path.push_back(std::move(copy));
        }
        group->closure_variable = closure.variable;
        pattern.push_back(std::move(closure));
      }
      ++group;
    }
    return Connected(std::move(pattern));
  }

  bool NextExpansion() {
    for (auto& group : _groups) {
      if (group.count < group.max) {
        ++group.count;
        return true;
      }
      group.count = group.min;
    }
    return false;
  }

  static void Link(optional_idx& end, idx_t vertex) {
    if (end.IsValid() && end.GetIndex() != vertex) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
                      ERR_MSG("an edge cannot connect more than two vertices "
                              "even in a cyclic pattern"));
    }
    end = vertex;
  }

  idx_t FactorFor(const GraphElementPattern& element,
                  GraphElementPatternKind kind) {
    const auto found = absl::c_find_if(_factors, [&](const PathFactor& factor) {
      return !element.variable.empty() && factor.variable == element.variable;
    });
    if (found == _factors.end()) {
      auto& factor = _factors.emplace_back();
      factor.kind = kind;
      factor.variable = element.variable;
      factor.Require(element.labels);
      return _factors.size() - 1;
    }
    if (found->kind != kind) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("element patterns with same variable name \"",
                              Original(element.variable),
                              "\" but different element pattern types"));
    }
    found->Require(element.labels);
    return static_cast<idx_t>(found - _factors.begin());
  }

  void BuildFactors(std::vector<std::vector<GraphElementPattern>> patterns) {
    _factors.clear();
    _identities.clear();
    for (idx_t p = 0; p < _paths.size(); ++p) {
      _paths[p].vertex_order.clear();
      _paths[p].edge_order.clear();
      BuildFactors(p, patterns[p]);
    }
    for (idx_t i = 0; i < _ends.size(); ++i) {
      const auto& order = _paths.front().vertex_order;
      if (!_ends[i].keys.empty()) {
        auto& restriction = _factors[i == 0 ? order.front() : order.back()]
                              .restrictions.emplace_back(_ends[i]);
        restriction.alias = Fresh();
      }
    }
    for (auto& factor : _factors) {
      factor.alias = Fresh();
      factor.table = Fresh();
    }
  }

  void BuildFactors(idx_t path_number,
                    std::vector<GraphElementPattern>& pattern) {
    auto& path = _paths[path_number];
    optional_idx previous;
    for (auto& element : pattern) {
      const auto kind = element.kind == GraphElementPatternKind::NESTED_PATH
                          ? GraphElementPatternKind::EDGE_RIGHT
                          : element.kind;
      const auto position = FactorFor(element, kind);
      auto& factor = _factors[position];
      const auto selection =
        absl::c_find_if(_selections, [&](const Selection& candidate) {
          return candidate.variable == element.variable;
        });
      if (selection != _selections.end()) {
        factor.selection = static_cast<idx_t>(selection - _selections.begin());
      } else if (element.IsQuantified()) {
        factor.closure = true;
        factor.path = path_number;
        factor.step = std::move(element.path);
        if (element.where_clause) {
          TakeStepConditions(factor, std::move(element.where_clause));
        }
        TakeStepCosts(factor);
        factor.lower = element.min_count.GetIndex();
        factor.limit = element.max_count;
        const auto group =
          absl::c_find_if(_groups, [&](const Group& candidate) {
            return candidate.closure_variable == element.variable;
          });
        factor.filtered = group->filtered;
        factor.payloads = std::move(group->payloads);
      } else {
        if (element.where_clause) {
          factor.where_clauses.push_back(std::move(element.where_clause));
        }
        if (element.cost) {
          factor.cost = std::move(element.cost);
        }
      }
      if (!previous.IsValid()) {
        path.vertex_order.push_back(position);
        previous = position;
        continue;
      }
      auto& before = _factors[previous.GetIndex()];
      if (IsEdge(kind)) {
        path.edge_order.push_back(position);
        Link(kind == GraphElementPatternKind::EDGE_LEFT ? factor.destination
                                                        : factor.source,
             previous.GetIndex());
      } else if (IsEdge(before.kind)) {
        path.vertex_order.push_back(position);
        Link(before.kind == GraphElementPatternKind::EDGE_LEFT
               ? before.source
               : before.destination,
             position);
      } else if (previous.GetIndex() != position) {
        _identities.push_back({.left = previous.GetIndex(), .right = position});
      }
      previous = position;
    }
  }

  static bool HasElement(const std::vector<GraphElementPattern>& path,
                         const Identifier& variable) {
    return absl::c_any_of(path, [&](const GraphElementPattern& element) {
      return element.variable == variable;
    });
  }

  void TakeStepConditions(PathFactor& factor,
                          std::unique_ptr<ParsedExpression> where) const {
    factor.step_where = TakeWithin(std::move(where), factor.across,
                                   [&](const Identifier& variable) {
                                     return HasElement(factor.step, variable);
                                   });
    for (const auto& condition : factor.across) {
      auto& join = factor.across_join.emplace_back(condition->Copy());
      ReplaceReferences(join, [&](const ParsedExpression& reference) {
        const bool inside =
          HasElement(factor.step, *PropertyVariable(reference));
        const auto value = Listed(
          inside ? factor.step_values : factor.outer_values, reference.Copy());
        return inside ? Of("edges", "r", value) : Of("walks", "w", value);
      });
    }
  }

  void TakeStepCosts(PathFactor& factor) const {
    for (auto& element : factor.step) {
      if (element.cost) {
        const auto value = Listed(factor.step_values, std::move(element.cost));
        factor.step_cost =
          Sum(std::move(factor.step_cost), EdgeCost(Of("edges", "r", value)));
      }
    }
  }

  static void ReplaceReferences(
    std::unique_ptr<ParsedExpression>& expression,
    absl::FunctionRef<
      std::unique_ptr<ParsedExpression>(const ParsedExpression& reference)>
      replacement) {
    if (PropertyVariable(*expression)) {
      auto alias = expression->GetAlias();
      expression = replacement(*expression);
      expression->SetAlias(std::move(alias));
      return;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        ReplaceReferences(child, replacement);
      });
  }

  Identifier Fresh() {
    return Identifier{absl::StrCat(kHiddenColumn, "graph", ++_generated)};
  }

  Identifier Output(std::vector<ElementOutput>& list, Oid read, Oid turned,
                    const ParsedExpression& expression) {
    const auto found =
      absl::c_find_if(list, [&](const ElementOutput& existing) {
        return existing.read == read && existing.turned == turned;
      });
    if (found != list.end()) {
      return found->name;
    }
    auto name = Fresh();
    list.push_back({read, turned, name, expression.Copy()});
    return name;
  }

  void ResolveCandidates(PathFactor& factor) const {
    const auto accepted = [&](const auto& has_label) {
      return absl::c_all_of(factor.label_expressions,
                            [&](const GraphLabelExpression& expression) {
                              return expression.Accepts(has_label);
                            });
    };
    const bool edge = IsEdge(factor.kind);
    std::vector<Oid> named;
    for (const auto& expression : factor.label_expressions) {
      expression.VisitNames([&](const Identifier& name) {
        const auto label = LabelNamed(name)->oid;
        if (absl::c_none_of(_elements, [&](const GraphElement& element) {
              return element.edge == edge && LabelIn(element, label);
            })) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
            ERR_MSG("no property graph element of type \"",
                    edge ? "edge" : "vertex", "\" has label \"", name,
                    "\" associated with it in property graph \"", _graph_name,
                    "\""));
        }
        named.push_back(label);
      });
    }
    const bool any = accepted([](const Identifier&) { return false; });
    for (const auto label : any ? GraphLabels() : std::move(named)) {
      bool found = false;
      for (idx_t i = 0; i < _elements.size(); ++i) {
        const auto& element = _elements[i];
        if (element.edge != edge || !LabelIn(element, label) ||
            !accepted([&](const Identifier& name) {
              return LabelIn(element, LabelNamed(name)->oid) != nullptr;
            })) {
          continue;
        }
        found = true;
        if (!absl::c_linear_search(factor.candidates, i)) {
          factor.candidates.push_back(i);
        }
      }
      if (found) {
        factor.labels.push_back(label);
      }
    }
  }

  static GraphMatchMode MatchModeOf(bool trail) {
    return trail ? GraphMatchMode::DIFFERENT_EDGES
                 : GraphMatchMode::REPEATABLE_ELEMENTS;
  }

  static std::unique_ptr<GraphTableRef> StepOf(const PathFactor& factor,
                                               GraphPathMode mode, bool trail) {
    auto step = std::make_unique<GraphTableRef>();
    step->match_mode = MatchModeOf(trail);
    step->path_patterns.push_back({.variable = Hidden("step"),
                                   .prefix = {.mode = mode},
                                   .elements = CopyOf(factor.step)});
    step->where_clause = CopyOf(factor.step_where);
    const auto add = [&](std::string_view name, const auto& values) {
      for (idx_t i = 0; i < values.size(); ++i) {
        step->columns.push_back(values[i]->Copy());
        step->columns.back()->SetAlias(Hidden(name, i));
      }
    };
    add("x", factor.payloads);
    add("r", factor.step_values);
    return step;
  }

  void ResolveSelection(PathFactor& factor) {
    auto& selection = _selections[factor.selection.GetIndex()];
    if (!selection.resolved) {
      GraphTablePlanner planner{*this, *selection.query, Part::SELECTION};
      planner.Prepare();
      planner.Walk([&](const std::vector<Route>& routes) {
        for (const auto& route : routes) {
          selection.pairs.push_back(planner.EndsOf(route));
        }
        irs::containers::SortUnique(selection.pairs);
      });
      if (_resolving) {
        selection.types.assign(selection.query->columns.size(),
                               LogicalType::SQLNULL);
      } else if (!selection.query->columns.empty() || _binder.GetRecorder()) {
        selection.types = planner.BindEmptyQuery();
      }
      _generated = planner._generated;
      selection.resolved = true;
    }
    factor.pairs = selection.pairs;
    factor.payload_types = selection.types;
    factor.candidates.push_back(0);
  }

  void ResolveSteps(PathFactor& factor) {
    const auto step = StepOf(factor, GraphPathMode::WALK, false);
    GraphTablePlanner planner{*this, *step, Part::STEP};
    planner.Prepare();
    planner.Walk([&](const std::vector<Route>& routes) {
      const auto& taken = planner._paths.front();
      for (const auto& route : routes) {
        const auto chosen = [&](const std::vector<idx_t>& order) {
          std::vector<idx_t> elements;
          elements.reserve(order.size());
          for (const auto position : order) {
            elements.push_back(route[position]);
          }
          return elements;
        };
        factor.steps.push_back({.edges = chosen(taken.edge_order),
                                .vertices = chosen(taken.vertex_order)});
      }
    });
    if (_resolving) {
      factor.payload_types.assign(factor.payloads.size(), LogicalType::SQLNULL);
    } else if (!factor.payloads.empty() || _binder.GetRecorder()) {
      factor.payload_types = TypesOf(*planner.EmptyQuery());
      factor.payload_types.resize(factor.payloads.size());
    }
    _generated = planner._generated;
    for (const auto& shape : factor.steps) {
      factor.pairs.push_back(
        {.start = shape.vertices.front(), .end = shape.vertices.back()});
    }
    factor.candidates.push_back(0);
  }

  std::vector<bool> Reach(const std::vector<Connection>& pairs, idx_t origin,
                          bool forward) const {
    std::vector<bool> reached(_elements.size());
    reached[origin] = true;
    for (bool grown = true; grown;) {
      grown = false;
      for (const auto& pair : pairs) {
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

  idx_t NearVertex(idx_t link) const {
    return _factors[link].source.GetIndex();
  }

  idx_t FarVertex(idx_t link) const {
    return _factors[link].destination.GetIndex();
  }

  Connection LinkEnds(idx_t link, const Route& route) const {
    return {.start = route[NearVertex(link)], .end = route[FarVertex(link)]};
  }

  std::vector<bool> Between(idx_t closure, const Connection& ends) const {
    const auto& pairs = _factors[closure].pairs;
    auto within = Reach(pairs, ends.start, true);
    const auto to = Reach(pairs, ends.end, false);
    for (idx_t i = 0; i < within.size(); ++i) {
      within[i] = within[i] && to[i];
    }
    return within;
  }

  bool HasStep(idx_t closure, const std::vector<bool>& within) const {
    return absl::c_any_of(_factors[closure].pairs, [&](const auto& pair) {
      return within[pair.start] && within[pair.end];
    });
  }

  const PathPattern& PathOf(const PathFactor& factor) const {
    return _paths[factor.path];
  }

  std::vector<idx_t> TrackedTables(const PathFactor& factor,
                                   const ClosureShape& shape) const {
    const auto& pattern = PathOf(factor);
    std::vector<idx_t> tables;
    for (const auto& step : factor.steps) {
      if (!shape.within[step.vertices.front()] ||
          !shape.within[step.vertices.back()]) {
        continue;
      }
      if (pattern.mode != GraphPathMode::WALK) {
        absl::c_copy(step.vertices, std::back_inserter(tables));
      }
      if (pattern.trail) {
        absl::c_copy(step.edges, std::back_inserter(tables));
      }
    }
    irs::containers::SortUnique(tables);
    return tables;
  }

  idx_t FactorOf(const Identifier& variable) const {
    const auto found = absl::c_find_if(_factors, [&](const PathFactor& factor) {
      return factor.variable == variable;
    });
    SDB_ASSERT(found != _factors.end());
    return static_cast<idx_t>(found - _factors.begin());
  }

  bool LabelHasProperty(Oid label, Oid property) const {
    return absl::c_any_of(_elements, [&](const GraphElement& element) {
      const auto* element_label = LabelIn(element, label);
      return element_label && PropertyIn(*element_label, property);
    });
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

  std::vector<LogicalType> KeyTypes(const GraphElement& element) const {
    std::vector<LogicalType> types;
    types.reserve(element.key.size());
    for (const auto column : element.key) {
      types.push_back(ColumnType(element, column));
    }
    return types;
  }

  LogicalType PackedKeyType(const GraphElement& element) const {
    child_list_t<LogicalType> fields;
    fields.reserve(element.key.size());
    for (auto& type : KeyTypes(element)) {
      fields.emplace_back(Identifier{absl::StrCat("k", fields.size())},
                          std::move(type));
    }
    return LogicalType::STRUCT(std::move(fields));
  }

  static std::unique_ptr<ParsedExpression> EmptyValue(const PathFactor& factor,
                                                      const Identifier& name) {
    if (name == Hidden("len")) {
      return BigInt(0);
    }
    if (name == Hidden("cost")) {
      return NoCost();
    }
    const std::string_view kind = factor.closure ? "g" : "x";
    idx_t payload = 0;
    while (name != Hidden(kind, payload)) {
      ++payload;
    }
    const auto& type = factor.payload_types[payload];
    return factor.closure ? EmptyList(type) : NullOf(type);
  }

  bool Traverses(idx_t link) const { return _traversed[link]; }

  std::unique_ptr<ParsedExpression> LinkValue(idx_t link,
                                              const Identifier& name) const {
    const auto& factor = _factors[link];
    if (Traverses(link)) {
      return std::make_unique<ColumnRefExpression>(name, factor.alias);
    }
    return EmptyValue(factor, name);
  }

  std::unique_ptr<ParsedExpression> ClosureLength(idx_t closure) const {
    return LinkValue(closure, Hidden("len"));
  }

  static std::unique_ptr<ParsedExpression> Sum(
    std::unique_ptr<ParsedExpression> left,
    std::unique_ptr<ParsedExpression> right) {
    return left ? Call("+", std::move(left), std::move(right))
                : std::move(right);
  }

  static std::unique_ptr<ParsedExpression> NoCost() {
    return std::make_unique<CastExpression>(LogicalType::DOUBLE,
                                            ConstantExpression::Integer(0));
  }

  std::unique_ptr<ParsedExpression> LengthOf(const PathPattern& pattern) const {
    const auto fixed = absl::c_count_if(
      pattern.edge_order, [&](idx_t edge) { return !_factors[edge].closure; });
    std::unique_ptr<ParsedExpression> length;
    for (const auto edge : pattern.edge_order) {
      const auto& factor = _factors[edge];
      if (!factor.closure) {
        continue;
      }
      const auto edges = absl::c_count_if(
        factor.step, [](const auto& element) { return element.IsEdge(); });
      auto part = ClosureLength(edge);
      if (edges != 1) {
        part = Call("*", std::move(part), BigInt(edges));
      }
      length = Sum(std::move(length), std::move(part));
    }
    return length && fixed == 0
             ? std::move(length)
             : Sum(std::move(length), BigInt(static_cast<idx_t>(fixed)));
  }

  static std::unique_ptr<ParsedExpression> EdgeCost(
    std::unique_ptr<ParsedExpression> value) {
    return Call("__internal_edge_cost", std::move(value));
  }

  std::unique_ptr<ParsedExpression> CostOf(const PathPattern& pattern,
                                           const std::vector<idx_t>& path,
                                           Outputs& outputs) {
    std::unique_ptr<ParsedExpression> cost;
    for (const auto edge : pattern.edge_order) {
      const auto& factor = _factors[edge];
      if (factor.closure) {
        if (factor.step_cost) {
          cost = Sum(std::move(cost), LinkValue(edge, Hidden("cost")));
        }
      } else if (factor.cost) {
        auto own = factor.cost->Copy();
        ReplaceProperties(own, path, outputs);
        cost = Sum(std::move(cost), EdgeCost(std::move(own)));
      }
    }
    return cost ? std::move(cost) : NoCost();
  }

  std::unique_ptr<ParsedExpression> ElementId(idx_t position,
                                              const std::vector<idx_t>& path,
                                              Outputs& outputs) {
    return JsonId(_elements[path[position]], KeyOf(position, path, outputs));
  }

  std::unique_ptr<ParsedExpression> JsonId(
    const GraphElement& element,
    std::vector<std::unique_ptr<ParsedExpression>> key) const {
    std::vector<std::unique_ptr<ParsedExpression>> fields;
    fields.reserve(key.size() * 2);
    for (size_t i = 0; i != key.size(); ++i) {
      fields.push_back(ConstantExpression::String(
        ColumnName(element, element.key[i]).GetIdentifierName()));
      fields.push_back(std::move(key[i]));
    }
    return Call("json_object", ConstantExpression::String("table"),
                ConstantExpression::String(std::string{element.alias}),
                ConstantExpression::String("key"),
                FunctionExpression::Builtin(Identifier{"json_object"},
                                            std::move(fields)));
  }

  std::unique_ptr<ParsedExpression> IsEnd(idx_t vertex, idx_t edge,
                                          const GraphEndpoint& endpoint,
                                          const std::vector<idx_t>& path,
                                          Outputs& outputs) {
    std::vector<std::unique_ptr<ParsedExpression>> conditions;
    for (size_t i = 0; i != endpoint.key.size(); ++i) {
      conditions.push_back(
        Equal(KeyReference(vertex, path, outputs, endpoint.references[i]),
              KeyReference(edge, path, outputs, endpoint.key[i])));
    }
    return ConjunctionExpression::Conjoin(std::move(conditions));
  }

  static const GraphEndpoint& EndNamed(const GraphElement& edge,
                                       const Identifier& name) {
    return name == Hidden("source") ? edge.source : edge.destination;
  }

  std::unique_ptr<ParsedExpression> EndId(idx_t edge, const Identifier& name,
                                          const std::vector<idx_t>& path,
                                          Outputs& outputs) {
    const auto source = _factors[edge].source.GetIndex();
    const auto destination = _factors[edge].destination.GetIndex();
    const auto orientation = Orient(path, edge);
    if (orientation.forward != orientation.reverse) {
      return ElementId(orientation.forward == (name == Hidden("source"))
                         ? source
                         : destination,
                       path, outputs);
    }
    return Choose(
      IsEnd(source, edge, EndNamed(_elements[path[edge]], name), path, outputs),
      ElementId(source, path, outputs), ElementId(destination, path, outputs));
  }

  std::unique_ptr<ParsedExpression> KeysMatch(
    const ParsedExpression& expression, const std::vector<idx_t>& path,
    Outputs& outputs) {
    if (expression.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
      return nullptr;
    }
    const auto& comparison = downCast<ComparisonExpression>(expression);
    const auto is_element = [&](const ParsedExpression& side) {
      const auto* variable = PropertyVariable(side);
      return variable && !PathNamed(*variable).IsValid() &&
             !_factors[FactorOf(*variable)].IsLink();
    };
    if (!is_element(comparison.Left()) || !is_element(comparison.Right()) ||
        PropertyName(comparison.Left()) != Hidden("id")) {
      return nullptr;
    }
    const auto left = FactorOf(*PropertyVariable(comparison.Left()));
    const auto right = FactorOf(*PropertyVariable(comparison.Right()));
    const auto& element = _elements[path[left]];
    const auto& other = _elements[path[right]];
    const auto& name = PropertyName(comparison.Right());
    if (name == Hidden("source") || name == Hidden("destination")) {
      const auto& endpoint = EndNamed(other, name);
      return endpoint.element == element.oid
               ? IsEnd(left, right, endpoint, path, outputs)
               : ConstantExpression::Boolean(false);
    }
    if (name != Hidden("id")) {
      return nullptr;
    }
    if (left == right || element.oid != other.oid) {
      return ConstantExpression::Boolean(left == right);
    }
    auto conditions = KeyOf(left, path, outputs);
    auto key = KeyOf(right, path, outputs);
    for (size_t i = 0; i != key.size(); ++i) {
      conditions[i] = Equal(std::move(conditions[i]), std::move(key[i]));
    }
    return ConjunctionExpression::Conjoin(std::move(conditions));
  }

  static bool Passes(const GraphElement& element, const Identifier& test) {
    return absl::c_any_of(element.labels, [&](const GraphElementLabel& label) {
      return test == Hidden("labeled", label.label) ||
             absl::c_any_of(
               label.properties, [&](const GraphLabelProperty& property) {
                 return test == Hidden("exists", property.property);
               });
    });
  }

  std::unique_ptr<ParsedExpression> ElementsOf(const PathPattern& pattern,
                                               const ParsedExpression& list,
                                               const std::vector<idx_t>& path,
                                               Outputs& outputs) {
    const auto& value = *ListedValue(list);
    const bool edges = PropertyName(list) == Hidden("edges");
    std::vector<std::unique_ptr<ParsedExpression>> parts;
    std::vector<std::unique_ptr<ParsedExpression>> run;
    const auto finish = [&] {
      if (!run.empty()) {
        parts.push_back(ListOf(std::exchange(run, {})));
      }
    };
    if (PropertyName(list) == Hidden("vertices")) {
      run.push_back(
        ElementValue(pattern.vertex_order.front(), value, path, outputs));
    }
    for (idx_t i = 0; i < pattern.edge_order.size(); ++i) {
      const auto edge = pattern.edge_order[i];
      auto& factor = _factors[edge];
      if (!factor.closure) {
        run.push_back(ElementValue(edges ? edge : pattern.vertex_order[i + 1],
                                   value, path, outputs));
        continue;
      }
      finish();
      const auto payload = Listed(factor.payloads, StepList(list));
      parts.push_back(Call("flatten", LinkValue(edge, Hidden("g", payload))));
    }
    finish();
    if (parts.empty()) {
      return EmptyList(TypeOf(value));
    }
    return parts.size() == 1 ? std::move(parts.front())
                             : FunctionExpression::Builtin(
                                 Identifier{"list_concat"}, std::move(parts));
  }

  std::unique_ptr<ParsedExpression> PathValue(idx_t path_number,
                                              const ParsedExpression& reference,
                                              const std::vector<idx_t>& path,
                                              Outputs& outputs) {
    const auto& pattern = _paths[path_number];
    const auto& name = PropertyName(reference);
    if (name == Hidden("length")) {
      return LengthOf(pattern);
    }
    if (name == Hidden("cost")) {
      if (pattern.search != GraphPathSearch::ANY_CHEAPEST) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("path_cost needs a path pattern with ANY CHEAPEST"));
      }
      return CostOf(pattern, path, outputs);
    }
    return ElementsOf(pattern, reference, path, outputs);
  }

  LogicalType TypeOf(const ParsedExpression& reference) const {
    const auto* listed = ListedValue(reference);
    return listed ? LogicalType::LIST(TypeOf(*listed))
                  : TypeOf(PropertyName(reference));
  }

  LogicalType TypeOf(const Identifier& name) const {
    if (!IsComputed(name)) {
      return PropertyNamed(name).type;
    }
    if (name == Hidden("id") || name == Hidden("source") ||
        name == Hidden("destination")) {
      return LogicalType::JSON();
    }
    if (name == Hidden("length")) {
      return LogicalType::BIGINT;
    }
    if (name == Hidden("cost")) {
      return LogicalType::DOUBLE;
    }
    return LogicalType::BOOLEAN;
  }

  std::unique_ptr<ParsedExpression> ValueOf(const ParsedExpression& reference,
                                            const std::vector<idx_t>& path,
                                            Outputs& outputs) {
    const auto& variable = *PropertyVariable(reference);
    const auto& name = PropertyName(reference);
    if (const auto number = PathNamed(variable); number.IsValid()) {
      return PathValue(number.GetIndex(), reference, path, outputs);
    }
    const auto position = FactorOf(variable);
    if (_factors[position].IsLink()) {
      return LinkValue(position, name);
    }
    return IsComputed(name)
             ? ElementValue(position, name, path, outputs)
             : PropertyReference(position, path, outputs, variable, name);
  }

  std::unique_ptr<ParsedExpression> ElementValue(idx_t position,
                                                 const Identifier& name,
                                                 const std::vector<idx_t>& path,
                                                 Outputs& outputs) {
    if (name == Hidden("id")) {
      return ElementId(position, path, outputs);
    }
    if (name == Hidden("source") || name == Hidden("destination")) {
      return EndId(position, name, path, outputs);
    }
    const auto& element = _elements[path[position]];
    if (IsComputed(name)) {
      return ConstantExpression::Boolean(Passes(element, name));
    }
    const auto& property = PropertyNamed(name);
    return PropertyValue(position, path, outputs, property,
                         ElementProperty(element, property.oid));
  }

  [[noreturn]] static void ThrowNoProperty(const Identifier& name,
                                           const Identifier& variable) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("property \"", name, "\" for element variable \"",
                            Original(variable), "\" not found"));
  }

  std::unique_ptr<ParsedExpression> PropertyReference(
    idx_t position, const std::vector<idx_t>& path, Outputs& outputs,
    const Identifier& variable, const Identifier& name) {
    const auto& factor = _factors[position];
    const auto& element = _elements[path[position]];
    const auto& graph_property = PropertyNamed(name);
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
    if (!property) {
      if (!associated) {
        ThrowNoProperty(name, variable);
      }
      property = ElementProperty(element, graph_property.oid);
    }
    return PropertyValue(position, path, outputs, graph_property, property);
  }

  std::unique_ptr<ParsedExpression> PropertyValue(
    idx_t position, const std::vector<idx_t>& path, Outputs& outputs,
    const GraphProperty& graph_property, const GraphLabelProperty* property) {
    if (!property) {
      return NullOf(graph_property.type);
    }
    if (!property->expression) {
      return ResultValue(position, graph_property.oid);
    }
    const auto& factor = _factors[position];
    const auto& element = _elements[path[position]];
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
    const auto output = Output(outputs[position], graph_property.oid,
                               graph_property.oid, *expression);
    return std::make_unique<ColumnRefExpression>(output, factor.alias);
  }

  std::unique_ptr<ParsedExpression> ResultValue(idx_t position, Oid property) {
    const auto& result = *_calls.FindResult(property);
    const ResultRead read{.position = position, .call = result.call};
    if (!absl::c_linear_search(_result_reads, read)) {
      _result_reads.push_back(read);
    }
    return std::make_unique<ColumnRefExpression>(Hidden("r", result.column),
                                                 ResultAlias(read));
  }

  Identifier ResultAlias(const ResultRead& read) const {
    return Identifier{
      absl::StrCat(_factors[read.position].alias, "_result", read.call)};
  }

  const Result& ResultOf(const ResultRead& read) const {
    return _root->_results[read.call];
  }

  void ReplaceProperties(std::unique_ptr<ParsedExpression>& expression,
                         const std::vector<idx_t>& path, Outputs& outputs) {
    if (auto matched = KeysMatch(*expression, path, outputs)) {
      matched->SetAlias(expression->GetAlias());
      expression = std::move(matched);
      return;
    }
    if (PropertyVariable(*expression)) {
      auto value = ValueOf(*expression, path, outputs);
      value->SetAlias(expression->GetAlias());
      expression = std::move(value);
      return;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        ReplaceProperties(child, path, outputs);
      });
    if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
      SelectRows(downCast<SubqueryExpression>(*expression));
    }
  }

  std::unique_ptr<ParsedExpression> KeyReference(idx_t position,
                                                 const std::vector<idx_t>& path,
                                                 Outputs& outputs, Oid column) {
    const auto& source = _key_sources[position];
    if (source.endpoint) {
      const auto& references = source.endpoint->references;
      const auto found = absl::c_find(references, column);
      SDB_ASSERT(found != references.end());
      return EndReference(source.edge, *source.endpoint,
                          found - references.begin(), path, outputs);
    }
    if (source.vertex.IsValid()) {
      return KeyReference(source.vertex.GetIndex(), path, outputs, column);
    }
    if (source.link.IsValid()) {
      const auto link = source.link.GetIndex();
      const auto table = path[position];
      const auto& key = _elements[table].key;
      const bool near = position == NearVertex(link);
      const auto& layout = near ? _links[link].near : _links[link].far;
      return std::make_unique<ColumnRefExpression>(
        Hidden(near ? "n" : "f", layout.offsets[table] +
                                   (absl::c_find(key, column) - key.begin())),
        _factors[link].alias);
    }
    return ColumnOutput(position, path, outputs, column, column);
  }

  std::unique_ptr<ParsedExpression> ColumnOutput(idx_t position,
                                                 const std::vector<idx_t>& path,
                                                 Outputs& outputs, Oid column,
                                                 Oid turned) {
    const ColumnRefExpression read{
      ColumnName(_elements[path[position]], column)};
    return std::make_unique<ColumnRefExpression>(
      Output(outputs[position], column, turned, read),
      _factors[position].alias);
  }

  std::unique_ptr<ParsedExpression> EndReference(idx_t edge,
                                                 const GraphEndpoint& endpoint,
                                                 size_t part,
                                                 const std::vector<idx_t>& path,
                                                 Outputs& outputs) {
    const auto& element = _elements[path[edge]];
    const auto& turned = !Turns(path, edge)             ? endpoint
                         : &endpoint == &element.source ? element.destination
                                                        : element.source;
    return ColumnOutput(edge, path, outputs, endpoint.key[part],
                        turned.key[part]);
  }

  bool Turns(const std::vector<idx_t>& path, idx_t edge) const {
    const auto orientation = Orient(path, edge);
    const auto& element = _elements[path[edge]];
    return orientation.forward && orientation.reverse &&
           element.source.references == element.destination.references &&
           absl::c_equal(element.source.key, element.destination.key,
                         [&](Oid source, Oid destination) {
                           return ColumnType(element, source) ==
                                  ColumnType(element, destination);
                         });
  }

  std::unique_ptr<ParsedExpression> TurnedEdges(const std::vector<idx_t>& path,
                                                idx_t edge) {
    if (!Turns(path, edge)) {
      return nullptr;
    }
    const auto& element = _elements[path[edge]];
    const auto& vertex = _elements[path[_factors[edge].source.GetIndex()]];
    const auto& source = element.source;
    std::vector<std::unique_ptr<ParsedExpression>> differs;
    for (size_t i = 0; i != source.key.size(); ++i) {
      const auto type = BoundComparisonExpression::BindComparison(
        _context, ColumnType(vertex, source.references[i]),
        ColumnType(element, source.key[i]), ExpressionType::COMPARE_EQUAL);
      const auto compared = [&](const GraphEndpoint& endpoint) {
        return std::make_unique<CastExpression>(
          type, std::make_unique<ColumnRefExpression>(
                  ColumnName(element, endpoint.key[i])));
      };
      differs.push_back(
        Not(Equal(compared(source), compared(element.destination))));
    }
    return Either(std::move(differs));
  }

  std::vector<std::unique_ptr<ParsedExpression>> KeyOf(
    idx_t position, const std::vector<idx_t>& path, Outputs& outputs) {
    const auto& key = _elements[path[position]].key;
    std::vector<std::unique_ptr<ParsedExpression>> references;
    references.reserve(key.size());
    for (const auto column : key) {
      references.push_back(KeyReference(position, path, outputs, column));
    }
    return references;
  }

  void EndpointCondition(
    idx_t edge, const GraphEndpoint& endpoint, idx_t vertex,
    const std::vector<idx_t>& path, Outputs& outputs,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions) {
    const auto& source = _key_sources[vertex];
    const bool promised = source.endpoint == &endpoint && source.edge == edge;
    if (promised && _spec && !_spec->walk.mixed) {
      return;
    }
    for (size_t i = 0; i != endpoint.key.size(); ++i) {
      auto key = EndReference(edge, endpoint, i, path, outputs);
      conditions.push_back(
        promised
          ? IsNotNull(std::move(key))
          : Equal(KeyReference(vertex, path, outputs, endpoint.references[i]),
                  std::move(key)));
    }
  }

  const GraphEndpoint* EndpointOf(const std::vector<idx_t>& path, idx_t edge,
                                  idx_t vertex) const {
    const auto orientation = Orient(path, edge);
    if (orientation.forward == orientation.reverse && !Turns(path, edge)) {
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

  static bool ReadsOnly(const std::vector<ElementOutput>& needed,
                        const std::vector<Oid>& columns) {
    return absl::c_all_of(needed, [&](const ElementOutput& output) {
      return absl::c_linear_search(columns, output.read);
    });
  }

  KeySource KeySourceOf(idx_t vertex, const std::vector<idx_t>& path,
                        const std::vector<bool>& active,
                        const std::vector<ElementOutput>& needed) const {
    KeySource promise;
    optional_idx link;
    bool promised = true;
    for (idx_t edge = 0; edge < _factors.size(); ++edge) {
      const auto& factor = _factors[edge];
      if (!active[edge] || !IsEdge(factor.kind) ||
          (factor.source.GetIndex() != vertex &&
           factor.destination.GetIndex() != vertex)) {
        continue;
      }
      if (factor.IsLink()) {
        if (!link.IsValid() && Traverses(edge)) {
          link = edge;
        }
        continue;
      }
      const auto* endpoint = EndpointOf(path, edge, vertex);
      promised =
        promised && endpoint &&
        HasKeyTypes(_elements[path[edge]], *endpoint, _elements[path[vertex]]);
      if (promised && !promise.endpoint) {
        promise = {.edge = edge, .endpoint = endpoint};
      }
    }
    if (promised && promise.endpoint &&
        ReadsOnly(needed, promise.endpoint->references)) {
      return promise;
    }
    if (link.IsValid() && ReadsOnly(needed, _elements[path[vertex]].key)) {
      return {.link = link};
    }
    return {};
  }

  bool ReadsKeyFrom(idx_t vertex, idx_t source) const {
    for (optional_idx at = vertex; at.IsValid();
         at = _key_sources[at.GetIndex()].vertex) {
      if (at.GetIndex() == source) {
        return true;
      }
    }
    return false;
  }

  void ChooseKeySources(const std::vector<idx_t>& path,
                        const std::vector<bool>& active,
                        const Outputs& needed) {
    for (idx_t vertex = 0; vertex < _factors.size(); ++vertex) {
      if (active[vertex] && !IsEdge(_factors[vertex].kind)) {
        _key_sources[vertex] =
          KeySourceOf(vertex, path, active, needed[vertex]);
      }
    }
    for (const auto& identity : _identities) {
      if (!active[identity.left] || !active[identity.right]) {
        continue;
      }
      const auto& key = _elements[path[identity.left]].key;
      auto& left = _key_sources[identity.left];
      auto& right = _key_sources[identity.right];
      if (!right.endpoint && !ReadsKeyFrom(identity.left, identity.right) &&
          ReadsOnly(needed[identity.right], key)) {
        right = {.vertex = identity.left};
      } else if (!left.endpoint && !left.vertex.IsValid() &&
                 ReadsOnly(needed[identity.left], key)) {
        left = {.vertex = identity.right};
      }
    }
  }

  bool SameVertex(const Identity& identity) const {
    return _key_sources[identity.left].vertex == optional_idx{identity.right} ||
           _key_sources[identity.right].vertex == optional_idx{identity.left};
  }

  std::unique_ptr<ParsedExpression> Coincide(const PathPattern& pattern,
                                             idx_t first, idx_t last) const {
    if (first == last) {
      return ConstantExpression::Boolean(true);
    }
    std::unique_ptr<ParsedExpression> length;
    for (idx_t i = first; i < last; ++i) {
      const auto edge = pattern.edge_order[i];
      if (!_factors[edge].closure) {
        return nullptr;
      }
      length = Sum(std::move(length), ClosureLength(edge));
    }
    return Equal(std::move(length), BigInt(0));
  }

  void RestrictElements(
    const PathPattern& pattern, bool edges, const std::vector<idx_t>& path,
    Outputs& outputs,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions) {
    const bool simple = !edges && pattern.mode == GraphPathMode::SIMPLE;
    const auto& order = edges ? pattern.edge_order : pattern.vertex_order;
    for (idx_t i = 0; i < order.size(); ++i) {
      for (idx_t j = i + 1; j < order.size(); ++j) {
        const auto left = order[i];
        const auto right = order[j];
        if (_factors[left].closure || _factors[right].closure ||
            (simple && i == 0 && j + 1 == order.size()) ||
            (left != right && path[left] != path[right])) {
          continue;
        }
        std::vector<std::unique_ptr<ParsedExpression>> either;
        if (!edges) {
          if (auto same = Coincide(pattern, i, j)) {
            either.push_back(std::move(same));
          }
          auto first = simple ? Coincide(pattern, 0, i) : nullptr;
          auto last = first ? Coincide(pattern, j, order.size() - 1) : nullptr;
          if (last) {
            either.push_back(ConjunctionExpression::Conjoin(
              List(std::move(first), std::move(last))));
          }
        }
        if (left == right) {
          either.push_back(ConstantExpression::Boolean(false));
        } else {
          for (const auto column : _elements[path[left]].key) {
            either.push_back(
              Differ(KeyReference(left, path, outputs, column),
                     KeyReference(right, path, outputs, column)));
          }
        }
        conditions.push_back(Either(std::move(either)));
      }
    }
  }

  void RestrictClosures(
    const PathPattern& pattern, bool edges, const std::vector<idx_t>& path,
    Outputs& outputs,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions) {
    const auto visited = [&](idx_t closure, idx_t table) {
      return std::make_unique<ColumnRefExpression>(Hidden("l", table),
                                                   _factors[closure].alias);
    };
    const auto& links = pattern.edge_order;
    const auto& order = edges ? links : pattern.vertex_order;
    for (idx_t i = 0; i < links.size(); ++i) {
      const auto closure = links[i];
      if (!Traverses(closure)) {
        continue;
      }
      const auto& shape = _shapes[closure];
      for (const auto position : order) {
        if (!_factors[position].closure &&
            absl::c_binary_search(shape.tracked, path[position])) {
          conditions.push_back(
            Not(Call("list_contains", visited(closure, path[position]),
                     Pack("k", KeyOf(position, path, outputs)))));
        }
      }
      for (idx_t j = i + 1; j < links.size(); ++j) {
        const auto other = links[j];
        if (!Traverses(other)) {
          continue;
        }
        for (const auto table : _shapes[other].tracked) {
          if (_elements[table].edge == edges &&
              absl::c_binary_search(shape.tracked, table)) {
            conditions.push_back(Not(Call(
              "list_has_any", visited(closure, table), visited(other, table))));
          }
        }
      }
    }
  }

  std::unique_ptr<TableRef> ElementRef(
    const PathFactor& factor, const GraphElement& element,
    const std::vector<ElementOutput>& outputs,
    std::unique_ptr<ParsedExpression> turns) {
    if (_resolving) {
      return std::make_unique<EmptyTableRef>();
    }
    const auto element_binder = Binder::CreateBinder(_context, &_tables);
    auto acting = _tables.GetLookup().ActsAs();
    if (!acting.privileges->IsSystem()) {
      acting.privileges = acting.current_user;
    }
    element_binder->Enter(element_binder->NewBodyScope(
      {_context, _tables.View(), _tables.GetLookup().Scope(), acting}));
    const auto select = [&](std::unique_ptr<ParsedExpression> turned) {
      auto node = std::make_unique<SelectNode>();
      for (const auto& output : outputs) {
        Add(*node,
            turned && output.turned != output.read
              ? std::make_unique<ColumnRefExpression>(
                  ColumnName(element, output.turned))
              : output.expression->Copy(),
            output.name);
      }
      if (node->select_list.empty()) {
        Add(*node, ConstantExpression::Boolean(true), Fresh());
      }
      node->where_clause = std::move(turned);
      auto table = std::make_unique<BaseTableRef>();
      table->reference = {.oid = element.table};
      table->alias = factor.table;
      const auto relation = element_binder->GetRelation(
        {}, table->reference, table->seen, QueryLocation{});
      table->seen = FullNameOf(_tables.View(), relation);
      Binder::ListColumns(table->seen,
                          sdb::connector::ColumnsOf(_context, relation));
      node->from_table = std::move(table);
      return node;
    };
    std::vector<std::unique_ptr<QueryNode>> directions;
    directions.push_back(select(nullptr));
    if (turns) {
      directions.push_back(select(std::move(turns)));
    }
    SubqueryRef subquery{
      std::make_unique<SelectStatement>(Union(std::move(directions))),
      factor.alias};
    auto bound = element_binder->Bind(static_cast<TableRef&>(subquery));
    return std::make_unique<BoundRefWrapper>(std::move(bound), element_binder);
  }

  std::vector<idx_t> ReadFactors(const ParsedExpression& expression) const {
    std::vector<idx_t> factors;
    for (const auto& variable : VariablesOf(expression)) {
      if (const auto number = PathNamed(variable); number.IsValid()) {
        const auto& pattern = _paths[number.GetIndex()];
        absl::c_copy(pattern.vertex_order, std::back_inserter(factors));
        absl::c_copy(pattern.edge_order, std::back_inserter(factors));
      } else {
        factors.push_back(FactorOf(variable));
      }
    }
    return factors;
  }

  std::vector<idx_t> StartFilter(const ParsedExpression& condition,
                                 const std::vector<bool>& active) const {
    auto factors = ReadFactors(condition);
    const bool covered = absl::c_all_of(
      factors, [&](idx_t factor) { return static_cast<bool>(active[factor]); });
    if (!covered || FunctionFinder{_binder, _context}.RunsOnce(condition)) {
      factors.clear();
    }
    return factors;
  }

  bool Implied(const Conjunct& conjunct,
               const std::vector<bool>& active) const {
    for (idx_t i = 0; i < _factors.size(); ++i) {
      const auto& selection = _factors[i].selection;
      if (active[i] && selection.IsValid() &&
          absl::c_linear_search(conjunct.selections, selection.GetIndex())) {
        return true;
      }
    }
    return false;
  }

  std::vector<bool> Around(idx_t vertex) const {
    std::vector<bool> active(_factors.size());
    active[vertex] = true;
    for (bool grown = true; grown;) {
      grown = false;
      const auto connect = [&](std::initializer_list<idx_t> factors) {
        const auto reached = absl::c_count_if(
          factors, [&](idx_t factor) { return active[factor]; });
        if (reached != 0 && static_cast<size_t>(reached) != factors.size()) {
          for (const auto factor : factors) {
            active[factor] = true;
          }
          grown = true;
        }
      };
      for (idx_t i = 0; i < _factors.size(); ++i) {
        const auto& factor = _factors[i];
        if (IsEdge(factor.kind) && (!factor.IsLink() || _links[i].ready)) {
          const auto source = factor.source.GetIndex();
          const auto destination = factor.destination.GetIndex();
          if (active[source] || active[destination]) {
            connect({source, i, destination});
          }
        }
      }
      for (const auto& identity : _identities) {
        connect({identity.left, identity.right});
      }
    }
    return active;
  }

  std::vector<idx_t> OuterFactors(idx_t link) const {
    std::vector<idx_t> factors;
    for (const auto& value : _factors[link].outer_values) {
      absl::c_copy(ReadFactors(*value), std::back_inserter(factors));
    }
    return factors;
  }

  bool CanPlan(idx_t link) const {
    return absl::c_all_of(OuterFactors(link), [&](idx_t read) {
      return !_factors[read].IsLink() || _links[read].ready;
    });
  }

  void Complete(Start& start, idx_t link) const {
    for (const auto read : OuterFactors(link)) {
      if (start.active[read]) {
        continue;
      }
      const auto& factor = _factors[read];
      const auto other =
        StartAt(IsEdge(factor.kind) ? factor.source.GetIndex() : read,
                _factors[link].selection, {read});
      for (idx_t i = 0; i < start.active.size(); ++i) {
        start.active[i] = start.active[i] || other.active[i];
      }
    }
  }

  Start StartAt(idx_t vertex, optional_idx selection,
                const std::vector<idx_t>& reads) const {
    Start start{.active = Around(vertex)};
    std::vector<bool> filters(_factors.size());
    const auto read = [&](const ParsedExpression& condition) {
      for (const auto factor : StartFilter(condition, start.active)) {
        filters[factor] = true;
      }
    };
    for (idx_t i = 0; i < _factors.size(); ++i) {
      if (!start.active[i]) {
        continue;
      }
      const auto& factor = _factors[i];
      if (!factor.restrictions.empty() || _links[i].filtered) {
        filters[i] = true;
      }
      for (const auto& where : factor.where_clauses) {
        read(*where);
      }
    }
    for (idx_t i = 0; i < _wheres.size(); ++i) {
      if (!selection.IsValid() ||
          !absl::c_linear_search(_conjuncts[i].selections,
                                 selection.GetIndex())) {
        read(*_wheres[i]);
      }
    }
    for (const auto& extra : _extras) {
      read(*extra);
    }
    start.filtered = absl::c_linear_search(filters, true);
    for (const auto read : reads) {
      if (start.active[read]) {
        filters[read] = true;
      } else {
        start.complete = false;
      }
    }
    if (!absl::c_linear_search(filters, true)) {
      absl::c_fill(start.active, false);
      start.active[vertex] = true;
      return start;
    }
    Prune(start.active, filters, vertex);
    return start;
  }

  void Prune(std::vector<bool>& active, const std::vector<bool>& filters,
             idx_t vertex) const {
    const auto uses = [&](idx_t end) {
      idx_t count = 0;
      for (idx_t i = 0; i < _factors.size(); ++i) {
        count += active[i] && IsEdge(_factors[i].kind) &&
                 (_factors[i].source.GetIndex() == end ||
                  _factors[i].destination.GetIndex() == end);
      }
      return count + absl::c_count_if(_identities, [&](const Identity& same) {
               return (same.left == end || same.right == end) &&
                      active[same.left] && active[same.right];
             });
    };
    const auto idle = [&](idx_t end) {
      return end != vertex && !filters[end] && uses(end) == 1;
    };
    for (bool shrunk = true; shrunk;) {
      shrunk = false;
      for (idx_t i = 0; i < _factors.size(); ++i) {
        const auto& factor = _factors[i];
        if (!active[i] || !IsEdge(factor.kind) || filters[i]) {
          continue;
        }
        for (const auto end :
             {factor.source.GetIndex(), factor.destination.GetIndex()}) {
          if (idle(end)) {
            active[i] = false;
            active[end] = false;
            shrunk = true;
            break;
          }
        }
      }
      for (const auto& identity : _identities) {
        for (const auto end : {identity.left, identity.right}) {
          if (active[identity.left] && active[identity.right] && idle(end)) {
            active[end] = false;
            shrunk = true;
          }
        }
      }
    }
  }

  static std::vector<Identifier> KeyColumns(std::string_view side,
                                            const KeyLayout& layout) {
    std::vector<Identifier> columns;
    columns.reserve(layout.slots.size() + 1);
    if (layout.IsTagged()) {
      columns.push_back(Hidden(side, "t"));
    }
    for (idx_t s = 0; s < layout.slots.size(); ++s) {
      columns.push_back(Hidden(side, s));
    }
    return columns;
  }

  static std::vector<Identifier> StartColumns(const ClosureSpec& spec) {
    auto columns = KeyColumns("a", spec.start);
    for (idx_t i = 0; i < spec.factor.outer_values.size(); ++i) {
      columns.push_back(Hidden("w", i));
    }
    return columns;
  }

  static std::vector<Identifier> PairColumns(const ClosureSpec& spec) {
    auto columns = StartColumns(spec);
    absl::c_move(KeyColumns("v", spec.walk), std::back_inserter(columns));
    return columns;
  }

  static std::vector<std::unique_ptr<ParsedExpression>> SeedPair(
    const ClosureSpec& spec) {
    auto pair = Columns("seeds", KeyColumns("k", spec.start));
    absl::c_move(Columns("seeds", "w", 0, spec.factor.outer_values.size()),
                 std::back_inserter(pair));
    if (spec.walk.IsTagged()) {
      pair.push_back(StartTag(spec, "seeds", "k"));
    }
    const auto width = spec.start.slots.size();
    absl::c_move(Columns("seeds", "k", 0, width), std::back_inserter(pair));
    for (idx_t s = width; s < spec.walk.slots.size(); ++s) {
      pair.push_back(NullOf(spec.walk.slots[s]));
    }
    return pair;
  }

  static std::unique_ptr<ParsedExpression> StartTag(const ClosureSpec& spec,
                                                    std::string_view table,
                                                    std::string_view side) {
    return spec.start.IsTagged() ? Of(table, side, "t")
                                 : Tag(spec.start.tables.front());
  }

  static std::vector<std::unique_ptr<ParsedExpression>> NextPair(
    const ClosureSpec& spec) {
    auto pair = Columns("walks", StartColumns(spec));
    absl::c_move(Columns("edges", KeyColumns("q", spec.walk)),
                 std::back_inserter(pair));
    return pair;
  }

  static std::unique_ptr<ParsedExpression> NextLength() {
    return Call("+", Of("walks", "len"), BigInt(1));
  }

  static std::unique_ptr<ParsedExpression> Same(
    bool nullable, std::unique_ptr<ParsedExpression> left,
    std::unique_ptr<ParsedExpression> right) {
    return std::make_unique<ComparisonExpression>(
      nullable ? ExpressionType::COMPARE_NOT_DISTINCT_FROM
               : ExpressionType::COMPARE_EQUAL,
      std::move(left), std::move(right));
  }

  static std::vector<std::unique_ptr<ParsedExpression>> SamePair(
    const ClosureSpec& spec, std::string_view table,
    std::vector<std::unique_ptr<ParsedExpression>> pair) {
    auto columns = Columns(table, PairColumns(spec));
    const auto values = KeyColumns("a", spec.start).size();
    const auto walked = StartColumns(spec).size();
    for (idx_t i = 0; i < columns.size(); ++i) {
      const bool nullable = i < values   ? spec.start.mixed
                            : i < walked ? true
                                         : spec.walk.mixed;
      columns[i] = Same(nullable, std::move(columns[i]), std::move(pair[i]));
    }
    return columns;
  }

  static std::unique_ptr<ParsedExpression> EmptyPayload(
    const ClosureSpec& spec) {
    std::vector<std::unique_ptr<ParsedExpression>> lists;
    lists.reserve(spec.factor.payload_types.size());
    for (const auto& type : spec.factor.payload_types) {
      lists.push_back(EmptyList(type));
    }
    return Pack("x", std::move(lists));
  }

  static std::unique_ptr<ParsedExpression> PayloadOf(std::string_view table,
                                                     idx_t payload) {
    return Call("struct_extract", Of(table, "g"),
                ConstantExpression::String(absl::StrCat("x", payload)));
  }

  static std::unique_ptr<ParsedExpression> NextPayload(
    const ClosureSpec& spec) {
    std::vector<std::unique_ptr<ParsedExpression>> lists;
    lists.reserve(spec.factor.payloads.size());
    for (idx_t i = 0; i < spec.factor.payloads.size(); ++i) {
      auto list = PayloadOf("walks", i);
      auto value = Call("list_value", Of("edges", "x", i));
      if (spec.backward) {
        std::swap(list, value);
      }
      lists.push_back(Call("list_concat", std::move(list), std::move(value)));
    }
    return Pack("x", std::move(lists));
  }

  KeyLayout LayOut(std::vector<idx_t> tables) const {
    struct Part {
      std::vector<LogicalType> types;
      idx_t offset;
    };
    KeyLayout layout;
    std::vector<Part> parts;
    layout.offsets.resize(_elements.size());
    for (const auto table : tables) {
      auto types = KeyTypes(_elements[table]);
      auto part = absl::c_find_if(
        parts, [&](const Part& known) { return known.types == types; });
      if (part == parts.end()) {
        const auto offset = layout.slots.size();
        absl::c_copy(types, std::back_inserter(layout.slots));
        parts.push_back({.types = std::move(types), .offset = offset});
        part = parts.end() - 1;
      }
      layout.offsets[table] = part->offset;
    }
    layout.tables = std::move(tables);
    layout.mixed = parts.size() > 1;
    return layout;
  }

  static std::vector<idx_t> EndTables(
    const std::vector<Connection>& connections, bool start) {
    std::vector<idx_t> tables;
    tables.reserve(connections.size());
    for (const auto& connection : connections) {
      tables.push_back(start ? connection.start : connection.end);
    }
    irs::containers::SortUnique(tables);
    return tables;
  }

  Identifier StartKeys(idx_t link, idx_t vertex, const Start& start,
                       const KeyLayout& layout, std::span<const Route> routes) {
    std::vector<Route> planned;
    std::vector<std::unique_ptr<QueryNode>> nodes;
    for (auto part : routes) {
      if (!Connects(link, part)) {
        continue;
      }
      for (idx_t i = 0; i < part.size(); ++i) {
        part[i] = start.active[i] ? part[i] : 0;
      }
      if (absl::c_linear_search(planned, part)) {
        continue;
      }
      nodes.push_back(
        Assemble(part, start.active, [&](SelectNode& query, Outputs& outputs) {
          AddKey(query, layout, "k", vertex, part, outputs);
          const auto& values = _factors[link].outer_values;
          for (idx_t i = 0; i < values.size(); ++i) {
            Add(query, Replaced(*values[i], part, outputs), Hidden("w", i));
          }
        }));
      planned.push_back(std::move(part));
    }
    const bool unique = absl::c_count(start.active, true) == 1;
    return Share(Union(std::move(nodes), unique));
  }

  std::unique_ptr<QueryNode> StepRelation(const ClosureSpec& spec) {
    const auto step =
      StepOf(spec.factor,
             spec.mode == GraphPathMode::SIMPLE && !spec.spanning
               ? GraphPathMode::ACYCLIC
               : spec.mode,
             spec.trail);
    GraphTablePlanner planner{*this, *step, Part::STEP, &spec};
    planner.Prepare();
    auto steps = planner.Queries([&](const Route& route) {
      const auto ends = planner.EndsOf(route);
      return spec.shape.within[ends.start] && spec.shape.within[ends.end];
    });
    _generated = planner._generated;
    SDB_ASSERT(steps);
    return steps;
  }

  std::unique_ptr<TableRef> Edges(const ClosureSpec& spec) {
    const auto from = KeyColumns(spec.backward ? "q" : "p", spec.walk);
    const auto to = KeyColumns(spec.backward ? "p" : "q", spec.walk);
    const auto near = KeyColumns("p", spec.walk);
    const auto far = KeyColumns("q", spec.walk);
    auto node = std::make_unique<SelectNode>();
    const auto column = [](const Identifier& name) {
      return std::make_unique<ColumnRefExpression>(name, Hidden("steps"));
    };
    for (idx_t i = 0; i < near.size(); ++i) {
      Add(*node, column(from[i]), near[i]);
      Add(*node, column(to[i]), far[i]);
    }
    for (idx_t i = 0; i < spec.factor.payloads.size(); ++i) {
      Add(*node, Of("steps", "x", i), Hidden("x", i));
    }
    for (idx_t i = 0; i < spec.factor.step_values.size(); ++i) {
      Add(*node, Of("steps", "r", i), Hidden("r", i));
    }
    for (const auto table : spec.shape.tracked) {
      if (_elements[table].edge) {
        Add(*node, Of("steps", "trk", table), Hidden("trk", table));
        continue;
      }
      Add(*node,
          Call("list_concat", Of("steps", "mid", table),
               Of("steps", spec.backward ? "beg" : "end", table)),
          Hidden("new", table));
      if (spec.interior) {
        Add(*node, Of("steps", "mid", table), Hidden("mid", table));
      }
    }
    node->from_table = Derived(StepRelation(spec), Hidden("steps"));
    return Derived(std::move(node), Hidden("edges"));
  }

  std::unique_ptr<TableRef> Extended(const ClosureSpec& spec,
                                     std::unique_ptr<TableRef> walked) {
    auto conditions = Columns("edges", KeyColumns("p", spec.walk));
    auto walk = Columns("walks", KeyColumns("v", spec.walk));
    for (idx_t i = 0; i < conditions.size(); ++i) {
      conditions[i] =
        Same(spec.walk.mixed, std::move(conditions[i]), std::move(walk[i]));
    }
    for (const auto& condition : spec.factor.across_join) {
      conditions.push_back(condition->Copy());
    }
    if (spec.factor.limit.IsValid()) {
      conditions.push_back(std::make_unique<ComparisonExpression>(
        ExpressionType::COMPARE_LESSTHAN, Of("walks", "len"),
        BigInt(spec.factor.limit.GetIndex())));
    }
    return Join(std::move(walked), Edges(spec), std::move(conditions),
                JoinType::INNER);
  }

  static std::unique_ptr<TableRef> Counts(const ClosureSpec& spec,
                                          const Identifier& closure) {
    auto columns = PairColumns(spec);
    auto node = std::make_unique<SelectNode>();
    GroupBy(*node, Columns("seen", columns));
    node->select_list.push_back(Aggregate("count_star"));
    columns.push_back(Hidden("cnt"));
    NameItems(*node, columns);
    node->from_table = Named({Identifier{"recurring"}, closure}, "seen");
    return Derived(std::move(node), Hidden("counts"));
  }

  Identifier Recurse(const ClosureSpec& spec,
                     const std::vector<Identifier>& columns, idx_t keys,
                     std::vector<std::unique_ptr<ParsedExpression>> start,
                     Extension extend) {
    const auto name = Fresh();
    auto seed = std::make_unique<SelectNode>();
    seed->select_list = std::move(start);
    seed->from_table = Named(spec.seeds, "seeds");
    NameItems(*seed, columns);
    for (idx_t i = 0; i < spec.factor.lower; ++i) {
      seed = extend(Derived(std::move(seed), Hidden("walks")), nullptr);
      NameItems(*seed, columns);
    }
    auto recursive = std::make_unique<RecursiveCTENode>();
    recursive->ctename = name;
    recursive->union_all = keys == 0;
    recursive->left = std::move(seed);
    recursive->right = extend(Named(name, "walks"), &name);
    recursive->key_targets.reserve(keys);
    for (idx_t i = 0; i < keys; ++i) {
      recursive->key_targets.push_back(
        std::make_unique<ColumnRefExpression>(columns[i], name));
    }
    Share(name, std::move(recursive));
    return name;
  }

  Identifier OneClosure(const ClosureSpec& spec) {
    const bool payload = !spec.factor.payloads.empty();
    auto columns = PairColumns(spec);
    const auto keys = columns.size();
    auto start = SeedPair(spec);
    columns.push_back(Hidden("len"));
    start.push_back(BigInt(0));
    if (payload) {
      columns.push_back(Hidden("g"));
      start.push_back(EmptyPayload(spec));
    }
    return Recurse(
      spec, columns, keys, std::move(start),
      [&](std::unique_ptr<TableRef> walked, const Identifier* closure) {
        auto node = std::make_unique<SelectNode>();
        node->from_table = Extended(spec, std::move(walked));
        GroupBy(*node, NextPair(spec));
        node->select_list.push_back(
          Call("+", Aggregate("min", Of("walks", "len")), BigInt(1)));
        if (payload) {
          node->select_list.push_back(
            Aggregate("any_value", NextPayload(spec)));
        }
        if (closure) {
          node->from_table = Unseen(std::move(node->from_table), *closure,
                                    SamePair(spec, "seen", NextPair(spec)));
        }
        return node;
      });
  }

  static std::unique_ptr<TableRef> Unseen(
    std::unique_ptr<TableRef> found, const Identifier& closure,
    std::vector<std::unique_ptr<ParsedExpression>> same) {
    return Join(std::move(found),
                Named({Identifier{"recurring"}, closure}, "seen"),
                std::move(same), JoinType::ANTI);
  }

  static std::unique_ptr<ParsedExpression> NextCost(const ClosureSpec& spec) {
    return Call("+", Of("walks", "cost"), spec.factor.step_cost->Copy());
  }

  Identifier CheapestClosure(const ClosureSpec& spec) {
    const bool payload = !spec.factor.payloads.empty();
    const auto pair = PairColumns(spec);
    auto columns = pair;
    auto start = SeedPair(spec);
    columns.push_back(Hidden("len"));
    start.push_back(BigInt(0));
    if (payload) {
      columns.push_back(Hidden("g"));
      start.push_back(EmptyPayload(spec));
    }
    columns.push_back(Hidden("cost"));
    start.push_back(NoCost());
    return Recurse(
      spec, columns, pair.size(), std::move(start),
      [&](std::unique_ptr<TableRef> walked, const Identifier* closure) {
        auto found = std::make_unique<SelectNode>();
        found->from_table = Extended(spec, std::move(walked));
        GroupBy(*found, NextPair(spec));
        found->select_list.push_back(
          Call("+", Aggregate("min", Of("walks", "len")), BigInt(1)));
        if (payload) {
          found->select_list.push_back(
            Aggregate("arg_min", NextPayload(spec), NextCost(spec)));
        }
        found->select_list.push_back(Aggregate("min", NextCost(spec)));
        if (!closure) {
          return found;
        }
        NameItems(*found, columns);
        auto node = std::make_unique<SelectNode>();
        node->select_list = Columns("candidates", columns);
        auto conditions = SamePair(spec, "seen", Columns("candidates", pair));
        conditions.push_back(std::make_unique<ComparisonExpression>(
          ExpressionType::COMPARE_LESSTHANOREQUALTO, Of("seen", "cost"),
          Of("candidates", "cost")));
        node->from_table =
          Unseen(Derived(std::move(found), Hidden("candidates")), *closure,
                 std::move(conditions));
        return node;
      });
  }

  Identifier CountedClosure(const ClosureSpec& spec) {
    const bool payload = !spec.factor.payloads.empty();
    auto columns = PairColumns(spec);
    auto start = SeedPair(spec);
    columns.push_back(Hidden("rk"));
    start.push_back(BigInt(1));
    const auto keys = columns.size();
    columns.push_back(Hidden("len"));
    start.push_back(BigInt(0));
    if (payload) {
      columns.push_back(Hidden("g"));
      start.push_back(EmptyPayload(spec));
    }
    return Recurse(
      spec, columns, keys, std::move(start),
      [&](std::unique_ptr<TableRef> walked, const Identifier* closure) {
        auto found = std::make_unique<SelectNode>();
        found->from_table = Extended(spec, std::move(walked));
        found->select_list = NextPair(spec);
        auto window = Window("row_number");
        window->PartitionsMutable() = NextPair(spec);
        std::unique_ptr<ParsedExpression> rank = std::move(window);
        if (closure) {
          rank = Call("+", OrZero(Of("counts", "cnt")), std::move(rank));
          found->from_table =
            Join(std::move(found->from_table), Counts(spec, *closure),
                 SamePair(spec, "counts", NextPair(spec)), JoinType::LEFT);
        }
        found->select_list.push_back(std::move(rank));
        found->select_list.push_back(NextLength());
        if (payload) {
          found->select_list.push_back(NextPayload(spec));
        }
        NameItems(*found, columns);
        auto node = std::make_unique<SelectNode>();
        node->select_list = Columns("candidates", columns);
        node->from_table = Derived(std::move(found), Hidden("candidates"));
        node->where_clause = std::make_unique<ComparisonExpression>(
          ExpressionType::COMPARE_LESSTHANOREQUALTO, Of("candidates", "rk"),
          BigInt(PathOf(spec.factor).count));
        return node;
      });
  }

  Identifier ShortestLengths(const ClosureSpec& spec) {
    const auto pair = PairColumns(spec);
    auto columns = pair;
    auto start = SeedPair(spec);
    columns.push_back(Hidden("grp"));
    start.push_back(BigInt(1));
    const auto keys = columns.size();
    columns.push_back(Hidden("len"));
    start.push_back(BigInt(0));
    return Recurse(
      spec, columns, keys, std::move(start),
      [&](std::unique_ptr<TableRef> walked, const Identifier* closure) {
        auto found = std::make_unique<SelectNode>();
        found->from_table = Extended(spec, std::move(walked));
        found->select_list = NextPair(spec);
        NameItems(*found, pair);
        Add(*found, NextLength(), Hidden("len"));
        found->modifiers.push_back(std::make_unique<DistinctModifier>());
        auto node = std::make_unique<SelectNode>();
        node->from_table = Derived(std::move(found), Hidden("candidates"));
        node->select_list = Columns("candidates", pair);
        if (closure) {
          auto known = OrZero(Of("counts", "cnt"));
          node->select_list.push_back(Call("+", known->Copy(), BigInt(1)));
          node->from_table =
            Join(std::move(node->from_table), Counts(spec, *closure),
                 SamePair(spec, "counts", Columns("candidates", pair)),
                 JoinType::LEFT);
          node->where_clause = std::make_unique<ComparisonExpression>(
            ExpressionType::COMPARE_LESSTHAN, std::move(known),
            BigInt(PathOf(spec.factor).count));
        } else {
          node->select_list.push_back(BigInt(1));
        }
        node->select_list.push_back(Of("candidates", "len"));
        return node;
      });
  }

  Identifier GroupedClosure(const ClosureSpec& spec) {
    const auto lengths = ShortestLengths(spec);
    const bool payload = !spec.factor.payloads.empty();
    auto columns = PairColumns(spec);
    auto start = SeedPair(spec);
    columns.push_back(Hidden("len"));
    start.push_back(BigInt(0));
    if (payload) {
      columns.push_back(Hidden("g"));
      start.push_back(EmptyPayload(spec));
    }
    return Recurse(
      spec, columns, 0, std::move(start),
      [&](std::unique_ptr<TableRef> walked, const Identifier* closure) {
        auto node = std::make_unique<SelectNode>();
        node->from_table = Extended(spec, std::move(walked));
        node->select_list = NextPair(spec);
        node->select_list.push_back(NextLength());
        if (payload) {
          node->select_list.push_back(NextPayload(spec));
        }
        if (closure) {
          auto conditions = SamePair(spec, "allowed", NextPair(spec));
          conditions.push_back(Equal(Of("allowed", "len"), NextLength()));
          node->from_table =
            Join(std::move(node->from_table), Named(lengths, "allowed"),
                 std::move(conditions), JoinType::INNER);
        }
        return node;
      });
  }

  void VisitTables(
    const ClosureSpec& spec, SelectNode& node,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions) const {
    for (const auto table : spec.shape.tracked) {
      const bool edge = _elements[table].edge;
      auto visited = Of("walks", "l", table);
      auto found = Of("edges", edge ? "trk" : "new", table);
      conditions.push_back(
        Not(Call("list_has_any", visited->Copy(), found->Copy())));
      if (edge) {
        node.select_list.push_back(
          Call("list_concat", std::move(visited), std::move(found)));
        continue;
      }
      if (spec.shape.within[table]) {
        auto passed = List(Started());
        if (spec.walk.IsTagged()) {
          passed.push_back(Equal(Of("walks", "v", "t"), Tag(table)));
        }
        auto left =
          Choose(ConjunctionExpression::Conjoin(std::move(passed)),
                 Call("list_value",
                      Pack("k", Columns("walks", "v", spec.walk.offsets[table],
                                        _elements[table].key.size()))),
                 EmptyList(PackedKeyType(_elements[table])));
        visited = Call("list_concat", std::move(visited), std::move(left));
      }
      if (spec.interior) {
        visited =
          Call("list_concat", std::move(visited), Of("edges", "mid", table));
      }
      node.select_list.push_back(std::move(visited));
    }
  }

  static std::unique_ptr<ParsedExpression> Started() {
    return std::make_unique<ComparisonExpression>(
      ExpressionType::COMPARE_GREATERTHAN, Of("walks", "len"), BigInt(0));
  }

  static void CloseOnce(
    const ClosureSpec& spec,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions) {
    auto closed = List(Started());
    if (spec.walk.IsTagged()) {
      closed.push_back(
        Equal(Of("walks", "v", "t"), StartTag(spec, "walks", "a")));
    }
    for (idx_t s = 0; s < spec.start.slots.size(); ++s) {
      closed.push_back(
        Same(spec.start.mixed, Of("walks", "v", s), Of("walks", "a", s)));
    }
    auto from = Columns("edges", KeyColumns("p", spec.walk));
    auto to = Columns("edges", KeyColumns("q", spec.walk));
    std::vector<std::unique_ptr<ParsedExpression>> open;
    for (idx_t i = 0; i < from.size(); ++i) {
      open.push_back(Differ(std::move(from[i]), std::move(to[i])));
    }
    open.push_back(Equal(Of("walks", "len"), BigInt(0)));
    conditions.push_back(
      Not(ConjunctionExpression::Conjoin(std::move(closed))));
    conditions.push_back(Either(std::move(open)));
  }

  void LeaveStart(
    const ClosureSpec& spec,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions) const {
    for (const auto table : spec.start.tables) {
      if (!absl::c_binary_search(spec.shape.tracked, table)) {
        continue;
      }
      auto apart = List(Not(
        Call("list_contains", Of("edges", spec.spanning ? "mid" : "new", table),
             Pack("k", Columns("walks", "a", spec.start.offsets[table],
                               _elements[table].key.size())))));
      if (spec.start.IsTagged()) {
        apart.push_back(Differ(Of("walks", "a", "t"), Tag(table)));
      }
      conditions.push_back(Either(std::move(apart)));
    }
  }

  Identifier RestrictedClosure(const ClosureSpec& spec) {
    const bool payload = !spec.factor.payloads.empty();
    auto columns = PairColumns(spec);
    auto start = SeedPair(spec);
    columns.push_back(Hidden("len"));
    start.push_back(BigInt(0));
    if (payload) {
      columns.push_back(Hidden("g"));
      start.push_back(EmptyPayload(spec));
    }
    if (spec.weighted) {
      columns.push_back(Hidden("cost"));
      start.push_back(NoCost());
    }
    for (const auto table : spec.shape.tracked) {
      columns.push_back(Hidden("l", table));
      start.push_back(EmptyList(PackedKeyType(_elements[table])));
    }
    return Recurse(spec, columns, 0, std::move(start),
                   [&](std::unique_ptr<TableRef> walked, const Identifier*) {
                     auto node = std::make_unique<SelectNode>();
                     node->from_table = Extended(spec, std::move(walked));
                     node->select_list = NextPair(spec);
                     node->select_list.push_back(NextLength());
                     if (payload) {
                       node->select_list.push_back(NextPayload(spec));
                     }
                     if (spec.weighted) {
                       node->select_list.push_back(NextCost(spec));
                     }
                     std::vector<std::unique_ptr<ParsedExpression>> conditions;
                     VisitTables(spec, *node, conditions);
                     if (!spec.spanning || spec.interior) {
                       LeaveStart(spec, conditions);
                     }
                     if (spec.spanning) {
                       CloseOnce(spec, conditions);
                     }
                     node->where_clause =
                       ConjunctionExpression::Conjoin(std::move(conditions));
                     return node;
                   });
  }

  void PlanClosure(idx_t closure, const Candidate& chosen,
                   std::span<const Route> routes) {
    const auto& factor = _factors[closure];
    const auto& pattern = PathOf(factor);
    const auto& shape = _shapes[closure];
    auto& state = _links[closure];
    const bool backward = chosen.near.complete != chosen.far.complete
                            ? chosen.far.complete
                            : !chosen.near.filtered && chosen.far.filtered;
    const auto origin = backward ? FarVertex(closure) : NearVertex(closure);
    auto from = backward ? chosen.far : chosen.near;
    Complete(from, closure);
    auto& start = backward ? state.far : state.near;
    auto& walk = backward ? state.near : state.far;
    auto tables = EndTables(state.connections, !backward);
    start = LayOut(tables);
    for (idx_t i = 0; i < shape.within.size(); ++i) {
      if (shape.within[i] && !absl::c_linear_search(start.tables, i)) {
        tables.push_back(i);
      }
    }
    walk = LayOut(std::move(tables));
    const ClosureSpec spec{
      .factor = factor,
      .shape = shape,
      .start = start,
      .walk = walk,
      .seeds = StartKeys(closure, origin, from, start, routes),
      .mode = pattern.mode,
      .trail = pattern.trail,
      .weighted =
        pattern.search == GraphPathSearch::ANY_CHEAPEST && factor.step_cost,
      .backward = backward,
      .spanning =
        pattern.mode == GraphPathMode::SIMPLE &&
        absl::c_all_of(pattern.edge_order,
                       [&](idx_t edge) { return _factors[edge].closure; }),
      .interior = pattern.mode != GraphPathMode::WALK &&
                  absl::c_any_of(factor.steps,
                                 [](const StepShape& step) {
                                   return step.vertices.size() > 2;
                                 }),
    };
    const auto name = [&] {
      if (!pattern.IsWalk() || factor.filtered) {
        return RestrictedClosure(spec);
      }
      switch (pattern.search) {
        case GraphPathSearch::ALL:
          return RestrictedClosure(spec);
        case GraphPathSearch::ALL_SHORTEST:
        case GraphPathSearch::SHORTEST_GROUP:
          return GroupedClosure(spec);
        default:
          break;
      }
      if (spec.weighted) {
        return CheapestClosure(spec);
      }
      return pattern.count > 1 ? CountedClosure(spec) : OneClosure(spec);
    }();
    auto node = std::make_unique<SelectNode>();
    const auto add = [&](std::string_view side, std::string_view read,
                         const KeyLayout& layout) {
      const auto names = KeyColumns(side, layout);
      auto columns = Columns("walks", KeyColumns(read, layout));
      for (idx_t i = 0; i < names.size(); ++i) {
        Add(*node, std::move(columns[i]), names[i]);
      }
    };
    add(backward ? "f" : "n", "a", start);
    add(backward ? "n" : "f", "v", walk);
    for (idx_t i = 0; i < factor.outer_values.size(); ++i) {
      if (ReadFactors(*factor.outer_values[i]) != std::vector{origin}) {
        Add(*node, Of("walks", "w", i), Hidden("w", i));
        state.matched.push_back(i);
      }
    }
    Add(*node, Of("walks", "len"), Hidden("len"));
    if (spec.weighted) {
      Add(*node, Of("walks", "cost"), Hidden("cost"));
    }
    for (idx_t i = 0; i < factor.payloads.size(); ++i) {
      Add(*node, PayloadOf("walks", i), Hidden("g", i));
    }
    for (const auto table : spec.shape.tracked) {
      Add(*node, Of("walks", "l", table), Hidden("l", table));
    }
    if (!walk.mixed) {
      std::vector<std::unique_ptr<ParsedExpression>> known;
      for (auto& column : Columns("walks", "v", 0, walk.slots.size())) {
        known.push_back(IsNotNull(std::move(column)));
      }
      node->where_clause = ConjunctionExpression::Conjoin(std::move(known));
    }
    node->from_table = Named(name, "walks");
    state.name = Share(std::move(node));
  }

  void Share(
    const Identifier& name, std::unique_ptr<QueryNode> query,
    CTEMaterialize materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT) {
    auto info = std::make_unique<CommonTableExpressionInfo>();
    info->query_node = std::move(query);
    info->materialized = materialized;
    _shared.map.insert(Identifier{name}, std::move(info));
  }

  Identifier Share(
    std::unique_ptr<QueryNode> query,
    CTEMaterialize materialized = CTEMaterialize::CTE_MATERIALIZE_DEFAULT) {
    auto name = Fresh();
    Share(name, std::move(query), materialized);
    return name;
  }

  void PlanSelection(idx_t link, const Candidate& chosen,
                     std::span<const Route> routes) {
    const auto& selection = _selections[_factors[link].selection.GetIndex()];
    auto& state = _links[link];
    std::vector<Restriction> ends;
    const auto restrict = [&](idx_t vertex, const Start& start,
                              KeyLayout& layout, bool near) {
      layout = LayOut(EndTables(state.connections, near));
      ends.push_back({.keys = start.filtered
                                ? StartKeys(link, vertex, start, layout, routes)
                                : Identifier{},
                      .layout = layout});
    };
    restrict(NearVertex(link), chosen.near, state.near, true);
    restrict(FarVertex(link), chosen.far, state.far, false);
    GraphTablePlanner planner{*this, *selection.query, Part::SELECTION};
    planner._ends = std::move(ends);
    planner.Prepare();
    auto paths = planner.Queries([&](const Route& route) {
      return absl::c_binary_search(state.connections, planner.EndsOf(route));
    });
    _generated = planner._generated;
    SDB_ASSERT(paths);
    state.name = Share(planner.Select(std::move(paths)));
  }

  void Connect(idx_t link, std::span<const Route> routes) {
    const auto& factor = _factors[link];
    auto& connections = _links[link].connections;
    connections.reserve(routes.size());
    for (const auto& route : routes) {
      connections.push_back(LinkEnds(link, route));
    }
    irs::containers::SortUnique(connections);
    if (!factor.closure) {
      return;
    }
    auto& shape = _shapes[link];
    shape.within.resize(_elements.size());
    std::erase_if(connections, [&](const Connection& ends) {
      const auto between = Between(link, ends);
      const bool stays = !HasStep(link, between);
      for (idx_t i = 0; !stays && i < between.size(); ++i) {
        shape.within[i] = shape.within[i] || between[i];
      }
      return stays;
    });
    shape.tracked = TrackedTables(factor, shape);
  }

  bool Connects(idx_t link, const Route& route) const {
    return absl::c_binary_search(_links[link].connections,
                                 LinkEnds(link, route));
  }

  void PlanLinks(std::span<const Route> routes) {
    _shapes.assign(_factors.size(), {});
    _links.clear();
    _links.resize(_factors.size());
    std::vector<idx_t> waiting;
    for (idx_t i = 0; i < _factors.size(); ++i) {
      if (_factors[i].IsLink()) {
        Connect(i, routes);
        _links[i].ready = _links[i].connections.empty();
        if (!_links[i].ready) {
          waiting.push_back(i);
        }
      }
    }
    const auto candidate = [&](idx_t link) {
      const auto selection = _factors[link].selection;
      const auto reads = OuterFactors(link);
      Candidate result{.near = StartAt(NearVertex(link), selection, reads),
                       .far = StartAt(FarVertex(link), selection, reads)};
      result.filtered =
        result.near.filtered || result.far.filtered ||
        (selection.IsValid() && _selections[selection.GetIndex()].filtered);
      result.complete = result.near.complete || result.far.complete;
      return result;
    };
    while (!waiting.empty()) {
      auto next = absl::c_find_if(waiting, [&](idx_t i) { return CanPlan(i); });
      auto chosen = candidate(*next);
      for (auto it = next + 1; it != waiting.end(); ++it) {
        if (!CanPlan(*it)) {
          continue;
        }
        if (auto other = candidate(*it); other.IsBetterThan(chosen)) {
          next = it;
          chosen = std::move(other);
        }
      }
      const auto link = *next;
      waiting.erase(next);
      if (_factors[link].closure) {
        PlanClosure(link, chosen, routes);
      } else {
        PlanSelection(link, chosen, routes);
      }
      _links[link].filtered = chosen.filtered;
      _links[link].ready = true;
    }
  }

  static void MatchKey(
    const Identifier& alias, std::string_view side, const KeyLayout& layout,
    idx_t table, std::vector<std::unique_ptr<ParsedExpression>> key,
    std::vector<std::unique_ptr<ParsedExpression>>& conditions) {
    const auto column = [&](const Identifier& name) {
      return std::make_unique<ColumnRefExpression>(name, alias);
    };
    if (layout.IsTagged()) {
      conditions.push_back(Equal(column(Hidden(side, "t")), Tag(table)));
    }
    for (idx_t k = 0; k < key.size(); ++k) {
      conditions.push_back(Equal(
        std::move(key[k]), column(Hidden(side, layout.offsets[table] + k))));
    }
  }

  void JoinLink(idx_t link, const Route& path, const std::vector<bool>& active,
                Outputs& outputs,
                std::vector<std::unique_ptr<ParsedExpression>>& conditions) {
    const auto near = NearVertex(link);
    const auto far = FarVertex(link);
    if (!Traverses(link)) {
      if (near != far) {
        auto left = KeyOf(near, path, outputs);
        auto right = KeyOf(far, path, outputs);
        for (idx_t k = 0; k < left.size(); ++k) {
          conditions.push_back(Equal(std::move(left[k]), std::move(right[k])));
        }
      }
      return;
    }
    const auto join = [&](std::string_view side, const KeyLayout& layout,
                          idx_t vertex, bool read) {
      MatchKey(_factors[link].alias, side, layout, path[vertex],
               read ? std::vector<std::unique_ptr<ParsedExpression>>{}
                    : KeyOf(vertex, path, outputs),
               conditions);
    };
    const auto read = [&](idx_t vertex) {
      return _key_sources[vertex].link == optional_idx{link};
    };
    join("n", _links[link].near, near, read(near));
    join("f", _links[link].far, far, near != far && read(far));
    for (const auto value : _links[link].matched) {
      const auto& outer = *_factors[link].outer_values[value];
      if (absl::c_all_of(ReadFactors(outer), [&](idx_t factor) {
            return static_cast<bool>(active[factor]);
          })) {
        conditions.push_back(Same(true, Replaced(outer, path, outputs),
                                  std::make_unique<ColumnRefExpression>(
                                    Hidden("w", value), _factors[link].alias)));
      }
    }
  }

  void JoinEdge(idx_t position, const std::vector<idx_t>& path,
                Outputs& outputs,
                std::vector<std::unique_ptr<ParsedExpression>>& conditions) {
    const auto& factor = _factors[position];
    const auto& edge = _elements[path[position]];
    const auto source = factor.source.GetIndex();
    const auto destination = factor.destination.GetIndex();
    const auto orientation = Orient(path, position);
    SDB_ASSERT(orientation.forward || orientation.reverse);
    std::vector<std::unique_ptr<ParsedExpression>> either;
    const auto join = [&](idx_t from, idx_t to) {
      std::vector<std::unique_ptr<ParsedExpression>> both;
      EndpointCondition(position, edge.source, from, path, outputs, both);
      EndpointCondition(position, edge.destination, to, path, outputs, both);
      if (!both.empty()) {
        either.push_back(ConjunctionExpression::Conjoin(std::move(both)));
      }
    };
    if (orientation.forward) {
      join(source, destination);
    }
    if (orientation.reverse && !Turns(path, position)) {
      join(destination, source);
    }
    if (!either.empty()) {
      conditions.push_back(Either(std::move(either)));
    }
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

  std::unique_ptr<QueryNode> PathQuery(const Route& path) {
    return Assemble(path, std::vector<bool>(_factors.size(), true),
                    [&](SelectNode& query, Outputs& outputs) {
                      AddItems(query, path, outputs);
                    });
  }

  std::unique_ptr<SelectNode> Assemble(const std::vector<idx_t>& path,
                                       const std::vector<bool>& active,
                                       Items items) {
    _traversed.assign(_factors.size(), false);
    for (idx_t i = 0; i < _factors.size(); ++i) {
      _traversed[i] = active[i] && _factors[i].IsLink() && Connects(i, path);
    }
    auto sources =
      std::exchange(_key_sources, std::vector<KeySource>(_factors.size()));
    Outputs needed(_factors.size());
    const auto generated = _generated;
    BuildPath(path, active, needed, items);
    _generated = generated;
    ChooseKeySources(path, active, needed);
    Outputs outputs(_factors.size());
    auto node = BuildPath(path, active, outputs, items);
    std::unique_ptr<TableRef> from;
    const auto add = [&](std::unique_ptr<TableRef> next) {
      if (!from) {
        from = std::move(next);
        return;
      }
      auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
      join->left = std::move(from);
      join->right = std::move(next);
      from = std::move(join);
    };
    const bool whole = IsWhole(active);
    for (idx_t i = 0; i < _factors.size(); ++i) {
      if (!active[i]) {
        continue;
      }
      const auto& factor = _factors[i];
      if (factor.IsLink()) {
        if (Traverses(i)) {
          add(SharedRef(_links[i].name, factor.alias));
        }
        continue;
      }
      const auto& source = _key_sources[i];
      const bool skipped =
        source.endpoint || source.vertex.IsValid() || source.link.IsValid();
      if (!skipped) {
        add(ElementRef(factor, _elements[path[i]], outputs[i],
                       IsEdge(factor.kind) ? TurnedEdges(path, i) : nullptr));
      } else if (whole) {
        ElementRef(factor, _elements[path[i]], needed[i], nullptr);
      }
      for (const auto& restriction : factor.restrictions) {
        add(SharedRef(restriction.keys, restriction.alias));
      }
    }
    for (const auto& read : _result_reads) {
      add(SharedRef(ResultOf(read).name, ResultAlias(read)));
    }
    node->from_table = std::move(from);
    _key_sources = std::move(sources);
    return node;
  }

  static bool IsWhole(const std::vector<bool>& active) {
    return !absl::c_linear_search(active, false);
  }

  std::unique_ptr<ParsedExpression> Replaced(const ParsedExpression& expression,
                                             const std::vector<idx_t>& path,
                                             Outputs& outputs) {
    auto copy = expression.Copy();
    ReplaceProperties(copy, path, outputs);
    return copy;
  }

  std::unique_ptr<SelectNode> BuildPath(const std::vector<idx_t>& path,
                                        const std::vector<bool>& active,
                                        Outputs& outputs, Items items) {
    const bool whole = IsWhole(active);
    _result_reads.clear();
    std::vector<std::unique_ptr<ParsedExpression>> conditions;
    const auto add = [&](const ParsedExpression& condition) {
      if (whole || !StartFilter(condition, active).empty()) {
        conditions.push_back(Replaced(condition, path, outputs));
      }
    };
    for (idx_t i = 0; i < _factors.size(); ++i) {
      if (!active[i]) {
        continue;
      }
      const auto& factor = _factors[i];
      if (factor.IsLink()) {
        JoinLink(i, path, active, outputs, conditions);
      } else if (IsEdge(factor.kind)) {
        JoinEdge(i, path, outputs, conditions);
      }
      for (const auto& where : factor.where_clauses) {
        add(*where);
      }
      for (const auto& restriction : factor.restrictions) {
        MatchKey(restriction.alias, "k", restriction.layout, path[i],
                 KeyOf(i, path, outputs), conditions);
      }
    }
    for (const auto& identity : _identities) {
      if (!active[identity.left] || !active[identity.right] ||
          SameVertex(identity)) {
        continue;
      }
      for (const auto column : _elements[path[identity.left]].key) {
        conditions.push_back(
          Equal(KeyReference(identity.left, path, outputs, column),
                KeyReference(identity.right, path, outputs, column)));
      }
    }
    for (const auto& extra : _extras) {
      add(*extra);
    }
    for (idx_t i = 0; i < _wheres.size(); ++i) {
      if (!Implied(_conjuncts[i], active)) {
        add(*_wheres[i]);
      }
    }
    if (whole) {
      const auto restrict = [&](const PathPattern& pattern, bool edges) {
        RestrictElements(pattern, edges, path, outputs, conditions);
        RestrictClosures(pattern, edges, path, outputs, conditions);
      };
      PathPattern whole_match;
      for (const auto& pattern : _paths) {
        if (pattern.mode != GraphPathMode::WALK) {
          restrict(pattern, false);
        }
        if (pattern.trail && HasDifferentEdges()) {
          whole_match.edge_order.append_range(pattern.edge_order);
        } else if (pattern.trail) {
          restrict(pattern, true);
        }
      }
      restrict(whole_match, true);
    }
    auto node = std::make_unique<SelectNode>();
    items(*node, outputs);
    for (const auto& read : _result_reads) {
      MatchKey(ResultAlias(read), "k", ResultOf(read).layout,
               path[read.position], KeyOf(read.position, path, outputs),
               conditions);
    }
    node->where_clause = ConjunctionExpression::Conjoin(std::move(conditions));
    return node;
  }

  void AddKey(SelectNode& node, const KeyLayout& layout, std::string_view side,
              idx_t vertex, const Route& path, Outputs& outputs) {
    std::vector<std::unique_ptr<ParsedExpression>> slots;
    slots.reserve(layout.slots.size());
    for (const auto& type : layout.slots) {
      slots.push_back(NullOf(type));
    }
    const auto table = path[vertex];
    absl::c_move(KeyOf(vertex, path, outputs),
                 slots.begin() + layout.offsets[table]);
    if (layout.IsTagged()) {
      Add(node, Tag(table), Hidden(side, "t"));
    }
    for (idx_t s = 0; s < slots.size(); ++s) {
      Add(node, std::move(slots[s]), Hidden(side, s));
    }
  }

  void AddItems(SelectNode& node, const std::vector<idx_t>& path,
                Outputs& outputs) {
    for (idx_t i = 0; i < _columns.size(); ++i) {
      Add(node, Replaced(*_columns[i], path, outputs), _names[i]);
    }
    if (_part == Part::SELECTION) {
      const auto& pattern = _paths.front();
      AddKey(node, _ends.front().layout, "n", pattern.vertex_order.front(),
             path, outputs);
      AddKey(node, _ends.back().layout, "f", pattern.vertex_order.back(), path,
             outputs);
      if (pattern.search != GraphPathSearch::ANY) {
        Add(node,
            pattern.search == GraphPathSearch::ANY_CHEAPEST
              ? CostOf(pattern, path, outputs)
              : LengthOf(pattern),
            Hidden("weight"));
      }
    }
    if (_spec) {
      AddStepEnds(node, path, outputs);
    }
    if (_input) {
      const auto& pattern = _paths.front();
      const auto start = pattern.vertex_order.front();
      if (_input->edge) {
        AddKey(node, _input->edges, "k", pattern.edge_order.front(), path,
               outputs);
        AddKey(node, _input->vertices, "n", start, path, outputs);
        AddKey(node, _input->vertices, "f", pattern.vertex_order.back(), path,
               outputs);
      } else {
        AddKey(node, _input->vertices, "k", start, path, outputs);
      }
    }
  }

  void AddStepEnds(SelectNode& node, const std::vector<idx_t>& path,
                   Outputs& outputs) {
    const auto& pattern = _paths.front();
    AddKey(node, _spec->walk, "p", pattern.vertex_order.front(), path, outputs);
    AddKey(node, _spec->walk, "q", pattern.vertex_order.back(), path, outputs);
    const auto list = [&](std::string_view name, idx_t table,
                          std::span<const idx_t> members) {
      std::vector<std::unique_ptr<ParsedExpression>> keys;
      for (const auto member : members) {
        if (path[member] == table) {
          keys.push_back(Pack("k", KeyOf(member, path, outputs)));
        }
      }
      Add(node,
          keys.empty() ? EmptyList(PackedKeyType(_elements[table]))
                       : ListOf(std::move(keys)),
          Hidden(name, table));
    };
    const std::span<const idx_t> vertices{pattern.vertex_order};
    for (const auto table : _spec->shape.tracked) {
      if (_elements[table].edge) {
        list("trk", table, pattern.edge_order);
        continue;
      }
      list("beg", table, vertices.first(1));
      list("mid", table, vertices.subspan(1, vertices.size() - 2));
      list("end", table, vertices.last(1));
    }
  }

  bool ClosureConnects(const std::vector<idx_t>& path, idx_t closure) const {
    if (_factors[closure].lower != 0) {
      return HasStep(closure, Between(closure, LinkEnds(closure, path)));
    }
    return Reach(_factors[closure].pairs, path[NearVertex(closure)],
                 true)[path[FarVertex(closure)]];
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
      if (factor.IsLink()) {
        if (factor.closure
              ? !ClosureConnects(path, i)
              : !absl::c_linear_search(factor.pairs,
                                       Connection{.start = path[source],
                                                  .end = path[destination]})) {
          return false;
        }
        continue;
      }
      const auto orientation = Orient(path, i);
      if (!orientation.forward && !orientation.reverse) {
        return false;
      }
    }
    return absl::c_none_of(_identities, [&](const Identity& identity) {
      return identity.left <= position && identity.right <= position &&
             path[identity.left] != path[identity.right];
    });
  }

  void Enumerate(Route& path, idx_t position, std::vector<Route>& routes) {
    if (++_enumerated % kEnumerateInterruptInterval == 0) {
      _context.InterruptCheck();
    }
    if (position == _factors.size()) {
      routes.push_back(path);
      return;
    }
    for (const auto candidate : _factors[position].candidates) {
      path[position] = candidate;
      if (ConnectsChosen(path, position)) {
        Enumerate(path, position + 1, routes);
      }
    }
  }

  void NullProperties(std::unique_ptr<ParsedExpression>& expression) const {
    if (const auto* variable = PropertyVariable(*expression)) {
      const auto link =
        absl::c_find_if(_factors, [&](const PathFactor& factor) {
          return factor.variable == *variable && factor.IsLink();
        });
      auto value = link != _factors.end()
                     ? EmptyValue(*link, PropertyName(*expression))
                     : NullOf(TypeOf(*expression));
      value->SetAlias(expression->GetAlias());
      expression = std::move(value);
      return;
    }
    ParsedExpressionIterator::EnumerateChildren(
      *expression,
      [&](std::unique_ptr<ParsedExpression>& child) { NullProperties(child); });
    if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
      SelectRows(downCast<SubqueryExpression>(*expression));
    }
  }

  std::unique_ptr<SelectNode> EmptyQuery() const {
    auto node = std::make_unique<SelectNode>();
    for (idx_t i = 0; i < _columns.size(); ++i) {
      auto column = _columns[i]->Copy();
      NullProperties(column);
      Add(*node, std::move(column), _names[i]);
    }
    auto conditions = List(ConstantExpression::Boolean(false));
    const auto add =
      [&](const std::vector<std::unique_ptr<ParsedExpression>>& clauses) {
        for (const auto& clause : clauses) {
          NullProperties(conditions.emplace_back(clause->Copy()));
        }
      };
    for (const auto& factor : _factors) {
      add(factor.where_clauses);
      add(factor.across);
      if (factor.cost) {
        NullProperties(conditions.emplace_back(IsNotNull(factor.cost->Copy())));
      }
    }
    add(_extras);
    add(_wheres);
    node->from_table = std::make_unique<EmptyTableRef>();
    node->where_clause = ConjunctionExpression::Conjoin(std::move(conditions));
    return node;
  }

  Binder& _binder;
  Binder& _tables;
  ClientContext& _context;
  std::string_view _graph_name;
  GraphCalls& _calls;
  const PropertyGraphDefinition& _graph;
  const std::vector<GraphElement>& _elements;
  GraphTableRef& _ref;
  const GraphTablePlanner* _root = this;
  Part _part = Part::TABLE;
  const ClosureSpec* _spec = nullptr;
  const InputSpec* _input = nullptr;
  std::vector<Result> _results;
  std::vector<ResultRead> _result_reads;
  std::vector<PathPattern> _paths;
  std::vector<Selection> _selections;
  std::vector<Restriction> _ends;
  std::vector<Identifier> _variables;
  std::vector<Identifier> _path_variables;
  std::vector<Group> _groups;
  std::vector<Conjunct> _conjuncts;
  std::vector<identifier_set_t> _lambda_parameters;
  std::vector<std::unique_ptr<ParsedExpression>> _items;
  std::vector<Identifier> _names;
  std::vector<std::unique_ptr<ParsedExpression>> _rows;
  std::vector<Identifier> _row_names;
  std::vector<idx_t> _row_paths;
  std::unique_ptr<ParsedExpression> _row_count;
  std::vector<std::unique_ptr<ParsedExpression>> _columns;
  std::vector<std::unique_ptr<ParsedExpression>> _wheres;
  std::vector<std::unique_ptr<ParsedExpression>> _extras;
  std::vector<PathFactor> _factors;
  std::vector<Identity> _identities;
  std::vector<ClosureShape> _shapes;
  std::vector<LinkState> _links;
  std::vector<bool> _traversed;
  CommonTableExpressionMap _shared;
  std::vector<KeySource> _key_sources;
  std::vector<Oid> _parts;
  bool _has_subquery = false;
  bool _numbered = false;
  bool _resolving = false;
  idx_t _sequences = 1;
  idx_t _enumerated = 0;
  idx_t _generated = 0;
};

}  // namespace

void ResolveGraphTable(ClientContext& context, const GraphTableRef& ref,
                       const sdb::catalog::Object& graph) {
  const auto binder = Binder::CreateBinder(context);
  const auto definition = sdb::catalog::WithoutGone(binder->View(), graph);
  GraphTableRef copy;
  copy.functions = irs::utils::CopyOf(ref.functions);
  copy.match_mode = ref.match_mode;
  copy.keep = ref.keep;
  copy.path_patterns = irs::utils::CopyOf(ref.path_patterns);
  copy.where_clause = irs::utils::CopyOf(ref.where_clause);
  copy.rows = ref.rows;
  copy.columns = irs::utils::CopyOf(ref.columns);
  copy.reference = ref.reference;
  GraphCalls calls{*binder, graph.header.name, *definition, copy,
                   /*only_names=*/true};
  GraphTablePlanner{*binder, *binder, graph.header.name, calls, copy}.Resolve();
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
  GraphCalls calls{*this, graph.header.name, *definition, ref,
                   /*only_names=*/false};
  GraphTablePlanner planner{*this, tables, graph.header.name, calls, ref};
  auto statement = std::make_unique<SelectStatement>();
  statement->node = planner.Plan();
  RecordRelation(ref.node, relation, FullNameOf(View(), relation), {});
  if (auto recorder = GetRecorder(); recorder && !local->directory) {
    recorder->Parts(ref.node, planner.TakeParts());
  }
  SubqueryRef subquery{std::move(statement), ref.AliasOrDefault()};
  subquery.column_name_alias = ref.column_name_alias;
  subquery.lateral = true;
  return Bind(subquery);
}

}  // namespace duckdb
