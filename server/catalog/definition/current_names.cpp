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

#include "server/catalog/definition/current_names.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <deque>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/parser/common_table_expression_info.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/query_outputs.hpp"
#include "server/parser/query_node/recursive_cte.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"
#include "server/parser/tableref/at_clause.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/graph_table_ref.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/match_recognize.hpp"
#include "server/parser/tableref/pivot.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/routine.hpp"

namespace sdb::catalog {
namespace {

using duckdb::Identifier;
using duckdb::OutputsOf;
using duckdb::SeenRelation;
using SeenByName = irs::containers::FlatHashMap<std::string_view, Oid>;

constexpr size_t kForever = std::numeric_limits<size_t>::max();
constexpr std::string_view kOutputs = "alias";
constexpr std::string_view kNewRow = "new";
constexpr std::string_view kOldRow = "old";

struct ItemColumn {
  std::string_view known;
  std::string_view now;
};

struct Scope;

struct Item {
  const duckdb::TableRef* node = nullptr;
  Scope* scope = nullptr;
  const Object* relation = nullptr;
  const SeenRelation* seen = nullptr;
  std::string_view known_name;
  std::string_view name;
  irs::containers::FlatHashMap<Oid, ItemColumn> columns;
  irs::containers::FlatHashMap<std::string_view, Oid> known;
  irs::containers::FlatHashSet<std::string_view> names;
  size_t from = 0;
  size_t until = kForever;
  bool is_open = false;
  bool hides_names = false;
  bool is_target = false;
  bool is_row = false;
  bool is_changed = false;
  bool has_row = false;
  bool passes_names = false;
  bool is_listed = false;
};

struct MergedColumn {
  std::string_view name;
  std::vector<Item*> items;
};

struct Scope {
  Scope* outer = nullptr;
  const duckdb::QueryNode* query = nullptr;
  size_t entered = 0;
  std::vector<Item*> items;
  std::vector<std::string_view> aliases;
  std::vector<MergedColumn> merged;
  std::vector<size_t> output_ends;
};

struct Use {
  const duckdb::ColumnRefExpression* reference = nullptr;
  const Scope* scope = nullptr;
  const Scope* home = nullptr;
  Item* item = nullptr;
  const Item* hidden = nullptr;
  Item* graph = nullptr;
  const void* parameter_of = nullptr;
  std::string_view output;
  size_t time = 0;
  size_t part = 0;
  bool is_order = false;
  bool is_inside = false;
  bool is_qualified = false;
};

struct StarList {
  const duckdb::StarExpression* star = nullptr;
  const Scope* scope = nullptr;
  size_t time = 0;
};

struct ListedName {
  StarList list;
  Item* item = nullptr;
  ItemColumn column;
};

struct Shown {
  std::vector<std::string_view> names;
  bool is_open = false;
};

struct Moved {
  std::string place;
  std::string schema;
  std::string name;
  std::vector<Identifier> now;
};

const duckdb::BaseTableRef* AsTable(const duckdb::TableRef* relation) {
  return relation && relation->type == duckdb::TableReferenceType::BASE_TABLE
           ? &irs::utils::downCast<duckdb::BaseTableRef>(*relation)
           : nullptr;
}

const duckdb::TableFunctionRef* AsFunction(const duckdb::TableRef* relation) {
  return relation &&
             relation->type == duckdb::TableReferenceType::TABLE_FUNCTION
           ? &irs::utils::downCast<duckdb::TableFunctionRef>(*relation)
           : nullptr;
}

const duckdb::BaseTableRef* TargetOf(const duckdb::QueryNode& node) {
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case UPDATE_QUERY_NODE:
      return AsTable(
        irs::utils::downCast<duckdb::UpdateQueryNode>(node).table.get());
    case DELETE_QUERY_NODE:
      return AsTable(
        irs::utils::downCast<duckdb::DeleteQueryNode>(node).table.get());
    case MERGE_QUERY_NODE:
      return AsTable(
        irs::utils::downCast<duckdb::MergeQueryNode>(node).target.get());
    default:
      return nullptr;
  }
}

const duckdb::InsertQueryNode* AsInsert(const Scope* scope) {
  return scope && scope->query &&
             scope->query->type == duckdb::QueryNodeType::INSERT_QUERY_NODE
           ? &irs::utils::downCast<duckdb::InsertQueryNode>(*scope->query)
           : nullptr;
}

bool IsRowOfTrigger(std::string_view name) noexcept {
  return name == kNewRow || name == kOldRow;
}

bool HidesRightSide(duckdb::JoinType type) noexcept {
  return type == duckdb::JoinType::SEMI || type == duckdb::JoinType::ANTI;
}

size_t CountItems(const duckdb::TableRef& node) {
  switch (node.type) {
    using enum duckdb::TableReferenceType;
    case JOIN: {
      const auto& join = irs::utils::downCast<duckdb::JoinRef>(node);
      return CountItems(*join.left) + CountItems(*join.right);
    }
    case PIVOT:
      return CountItems(*irs::utils::downCast<duckdb::PivotRef>(node).source) +
             1;
    case MATCH_RECOGNIZE:
      return CountItems(
               *irs::utils::downCast<duckdb::MatchRecognizeRef>(node).input) +
             1;
    case EMPTY_FROM:
      return 0;
    default:
      return 1;
  }
}

const ItemColumn* ColumnKnownAs(const Item& item, std::string_view name) {
  const auto it = item.known.find(name);
  return it == item.known.end() ? nullptr
                                : &item.columns.find(it->second)->second;
}

bool MayShow(const Item& item, std::span<const Identifier> names) {
  return item.hides_names || absl::c_any_of(names, [&](const auto& name) {
           return ColumnKnownAs(item, name);
         });
}

bool ContainsStar(const duckdb::ParsedExpression& expression) {
  return expression.GetExpressionClass() == duckdb::ExpressionClass::STAR ||
         absl::c_any_of(expression.Children(), ContainsStar);
}

template<typename IsTaken>
std::string FreeName(std::string_view name, IsTaken is_taken) {
  for (size_t i = 1;; ++i) {
    if (auto free = absl::StrCat(name, "_", i); !is_taken(free)) {
      return free;
    }
  }
}

template<typename Tree>
void ForEachReference(
  const Tree& tree,
  absl::FunctionRef<void(const duckdb::ColumnRefExpression&)> each) {
  const auto expression = [&](const duckdb::ParsedExpression& node) {
    if (node.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
      each(irs::utils::downCast<duckdb::ColumnRefExpression>(node));
    }
  };
  VisitTree(tree, TreeReader{expression, [](const duckdb::TableRef&) {},
                             [](const duckdb::QueryNode&) {}});
}

template<typename Graph>
void ForEachElement(Graph& graph, const auto& each) {
  const auto walk = [&](this const auto& self, auto& elements) -> void {
    for (auto& element : elements) {
      each(element);
      self(element.path);
    }
  };
  for (auto& path : graph.path_patterns) {
    walk(path.elements);
  }
}

struct GraphVariables {
  explicit GraphVariables(const duckdb::GraphTableRef& graph) {
    ForEachElement(
      graph, [&](const auto& element) { elements.insert(element.variable); });
    elements.insert(graph.rows.variables.begin(), graph.rows.variables.end());
    for (const auto& path : graph.path_patterns) {
      paths.insert(path.variable);
    }
    for (const auto& call : graph.functions) {
      ForEachReference(*call,
                       [&](const auto& reference) { free.insert(&reference); });
    }
  }

  bool Catch(const duckdb::ColumnRefExpression& reference) const {
    const auto& names = reference.ColumnNames();
    return names.size() <= 2 && !free.contains(&reference) &&
           (names.size() == 2 ? elements : paths).contains(names.front());
  }

  duckdb::identifier_set_t All() const {
    auto all = elements;
    all.insert(paths.begin(), paths.end());
    return all;
  }

  duckdb::identifier_set_t elements;
  duckdb::identifier_set_t paths;
  irs::containers::FlatHashSet<const duckdb::ColumnRefExpression*> free;
};

const FunctionDefinition& SignatureOf(const duckdb::ParsedExpression& call) {
  const auto& name =
    irs::utils::downCast<duckdb::FunctionExpression>(call).FunctionName();
  return Builtins::Get()
    .Find(Kind::GraphFunction, name)
    ->As<GraphFunctionDefinition>()
    .signature->As<FunctionDefinition>();
}

void ForEachNameArgument(const duckdb::ParsedExpression& node,
                         const auto& each) {
  if (node.GetExpressionType() != duckdb::ExpressionType::FUNCTION) {
    return;
  }
  const auto& call = irs::utils::downCast<duckdb::FunctionExpression>(node);
  if (call.reference) {
    return;
  }
  bool names_property = false;
  for (const auto& argument : call.GetArguments()) {
    if (argument.GetExpression().GetExpressionType() ==
        duckdb::ExpressionType::COLUMN_REF) {
      each(irs::utils::downCast<duckdb::ColumnRefExpression>(
             argument.GetExpression()),
           names_property);
    }
    names_property =
      absl::EqualsIgnoreCase(call.FunctionName(), duckdb::kPropertyExists);
  }
}

void Rename(Identifier& name,
            const duckdb::identifier_map_t<Identifier>& names) {
  if (const auto it = names.find(name); it != names.end()) {
    name = it->second;
  }
}

void RenameStars(duckdb::ParsedExpression& node,
                 const duckdb::identifier_map_t<Identifier>& names) {
  if (node.GetExpressionClass() == duckdb::ExpressionClass::STAR) {
    Rename(
      irs::utils::downCast<duckdb::StarExpression>(node).RelationNameMutable(),
      names);
  }
  for (auto& child : node.ChildrenMutable()) {
    RenameStars(*child, names);
  }
}

SeenByName ByName(const SeenRelation& seen) {
  SeenByName columns;
  columns.reserve(seen.columns.size());
  for (const auto& column : seen.columns) {
    columns.try_emplace(column.name, column.column);
  }
  return columns;
}

const Object* ReferencedRelation(const CatalogView& view,
                                 const duckdb::Reference& reference) noexcept {
  if (reference.oid == 0 || reference.builtin != Kind::None ||
      !reference.remote.empty()) {
    return nullptr;
  }
  const auto* object = view.Holding(reference.oid).get();
  return object && object->header.kind == Kind::Index
           ? view.Find(object->header.parent).get()
           : object;
}

std::string_view NameOfColumn(const CatalogView& view, Oid column) {
  const auto& relation = view.HoldingColumn(column);
  return relation ? NameOfColumn(*relation, column) : std::string_view{};
}

class CurrentNames final {
 public:
  CurrentNames(const Printer& printer, const Object* holder);

  bool NameOutputs(const duckdb::QueryNode& tree,
                   std::span<const Identifier> names, size_t columns);

  template<typename Tree>
  bool WriteInto(Tree& tree) {
    const auto expression = [&](const duckdb::ParsedExpression& node) {
      Read(node);
    };
    const auto relation = [&](const duckdb::TableRef& node) { Read(node); };
    const auto leave = [&](const duckdb::QueryNode& node) { Leave(node); };
    const auto enter = [&](const duckdb::QueryNode& node) { Enter(node); };
    VisitTree(std::as_const(tree),
              ScopedTreeReader{{expression, relation, leave}, enter});
    if (!Decide()) {
      return false;
    }
    const auto write_expression = [&](duckdb::ParsedExpression& node) {
      Write(node);
    };
    const auto write_relation = [&](std::unique_ptr<duckdb::TableRef>& node) {
      Write(node);
    };
    const auto write_query = [&](duckdb::QueryNode& node) { Write(node); };
    VisitTree(tree, TreeVisitor{write_expression, write_relation, write_query});
    return true;
  }

 private:
  void Enter(const duckdb::QueryNode& node);
  void Leave(const duckdb::QueryNode& node);
  void Read(const duckdb::ParsedExpression& node);
  bool IsWholeRow(const duckdb::ColumnRefExpression& reference) const;
  void Read(const duckdb::ColumnRefExpression& reference);
  void Read(const duckdb::StarExpression& star);
  void Read(const duckdb::TableRef& node);
  void ReadCalls(const duckdb::GraphTableRef& graph);
  void Read(const duckdb::BaseTableRef& table);
  void Read(const duckdb::JoinRef& join);
  void Close(const duckdb::TableRef& source);
  void HideFrom(const duckdb::MergeQueryNode& merge);
  void Declare(const auto& tree, const duckdb::identifier_set_t& names,
               const auto& means);

  Use& AddUse(const duckdb::ColumnRefExpression& reference);
  Item& AddItem(const duckdb::TableRef* node, std::string_view name);
  void Describe(Item& item, const Object& relation, const SeenRelation& seen,
                std::span<const Identifier> aliases);
  void Show(Item& item, const Shown& shown,
            std::span<const Identifier> aliases);
  void Show(Item& item, const SeenRelation& seen,
            std::span<const Identifier> aliases);
  const Shown& ShownBy(const duckdb::QueryNode& node);
  const duckdb::CommonTableExpressionInfo* CteOf(
    const duckdb::BaseTableRef& table) const;

  bool Decide();
  void NameItems();
  void Resolve(Use& use);
  bool ResolveToOutput(Use& use, const Scope& scope, size_t part);
  std::optional<size_t> PartOf(
    const Item& item, const duckdb::ColumnRefExpression& reference) const;
  void Spell(const StarList& list);
  bool NeedsList(const Item& item) const;
  bool Protect(Use& use);
  bool Protect(const Scope& scope);
  bool Protect(const ListedName& listed);
  Item* CatcherOf(const Use& use, std::string_view name, bool is_new) const;
  std::span<const std::string_view> OutputsBefore(const Use& use,
                                                  const Scope& scope);
  bool IsCaughtByOutput(const Use& use, std::string_view name,
                        bool is_new) const;
  bool IsCaughtByInnerOutput(const Use& use, std::string_view name,
                             bool is_new);
  bool CanQualify(const Use& use) const;
  void FollowRelations();
  std::unique_ptr<duckdb::ParsedExpression> ConditionOf(
    const Scope& scope) const;

  void Write(duckdb::ParsedExpression& node);
  void Write(std::unique_ptr<duckdb::TableRef>& node);
  void Write(duckdb::TableFunctionRef& ref) const;
  void Write(duckdb::QueryNode& node);
  void Write(duckdb::ColumnRefExpression& reference);
  duckdb::identifier_map_t<Identifier> NewNames(
    const auto& tree, const duckdb::identifier_set_t& names,
    const auto& catches) const;
  void RenameParameters(
    duckdb::ParsedExpression& node, const void* parameter_of,
    const duckdb::identifier_map_t<Identifier>& names) const;
  void Write(duckdb::LambdaExpression& lambda);
  void Write(duckdb::GraphTableRef& graph) const;
  void HideVirtual(duckdb::StarExpression& star, const StarList& list) const;
  void Write(duckdb::StarExpression& star);
  void Write(duckdb::ConstantExpression& constant);
  void Write(duckdb::TypeExpression& type);
  void Write(std::vector<Identifier>& columns,
             const SeenRelation& target) const;
  void Write(std::unique_ptr<duckdb::UpdateSetInfo>& set,
             const SeenRelation& target) const {
    if (set) {
      Write(set->columns, target);
    }
  }

  std::string_view Keep(std::string text) {
    return _texts.emplace_back(std::move(text));
  }
  void NeedNames(std::span<const Identifier> names) {
    for (const auto& name : names) {
      _loose.insert(Keep(name.GetIdentifierName()));
    }
  }
  const Object* RelationOf(const duckdb::BaseTableRef& table) const noexcept {
    return table.reference || table.seen.columns.empty()
             ? ReferencedRelation(_view, table.reference)
             : _around;
  }
  bool IsRenamed(const duckdb::TableFunctionRef& ref) const {
    const auto& call =
      irs::utils::downCast<duckdb::FunctionExpression>(*ref.function);
    return NameOf(_printer, call.reference, call.GetQualifiedName()).name !=
           call.FunctionName();
  }
  const Item* ItemOf(const duckdb::TableRef& node) const {
    const auto it = _item_of.find(&node);
    return it == _item_of.end() ? nullptr : it->second;
  }
  const Use* UseOf(const duckdb::ColumnRefExpression& reference) const {
    const auto it = _use_of.find(&reference);
    return it == _use_of.end() ? nullptr : &_uses[it->second];
  }
  const std::string_view* NameOf(Oid column) const noexcept {
    const auto it = _columns.find(column);
    return it == _columns.end() ? nullptr : &it->second;
  }
  const std::string_view* NameOf(const SeenByName& seen,
                                 const Identifier& column) const noexcept {
    const auto it = seen.find(column.GetIdentifierName());
    return it == seen.end() ? nullptr : NameOf(it->second);
  }
  std::string_view NameOf(const Use& use) const;
  duckdb::QualifiedName NameOf(const duckdb::BaseTableRef& table,
                               const Scope* beside) const;
  duckdb::QualifiedName NameOf(const Printer& printer,
                               const duckdb::Reference& reference,
                               duckdb::QualifiedName written) const;
  template<typename Call>
  void WriteName(Call& call) const {
    auto name = NameOf(_printer, call.reference, call.GetQualifiedName());
    if (call.reference.builtin != Kind::None && !name.IsQualified() &&
        !_printer.CallsOnlyBuiltin(
          name.name, duckdb::WrittenArguments{call.GetArguments()})) {
      name.schema = irs::StaticStrings::kPgCatalogSchema;
    }
    if (name.schema == irs::StaticStrings::kPgCatalogSchema) {
      call.reference = {};
    }
    call.SetQualifiedName(std::move(name));
  }
  std::unique_ptr<duckdb::TableRef> ListOf(
    std::unique_ptr<duckdb::TableRef> relation, const Item& item) const;

  const Printer& _printer;
  const CatalogView& _view;
  const SeenRelation* _outer = nullptr;
  const Object* _around = nullptr;
  bool _in_trigger = false;
  bool _is_caught = false;
  bool _is_unclear = false;
  size_t _clock = 0;
  size_t _next_output = 0;
  size_t _next_star = 0;
  Scope* _scope = nullptr;
  std::deque<Scope> _scopes;
  std::deque<Item> _items;
  std::deque<std::string> _texts;
  std::vector<Use> _uses;
  std::vector<StarList> _stars;
  irs::containers::FlatHashSet<const duckdb::ParsedExpression*> _counted;
  std::vector<ListedName> _listed;
  std::vector<std::string> _outputs;
  std::vector<Moved> _moved;
  std::span<const Identifier> _names;
  irs::containers::FlatHashSet<std::string> _replaced;
  irs::containers::FlatHashSet<const duckdb::QueryNode*> _named;
  irs::containers::FlatHashSet<const duckdb::QueryNode*> _split;
  irs::containers::FlatHashMap<const duckdb::QueryNode*,
                               std::unique_ptr<duckdb::ParsedExpression>>
    _conditions;
  irs::containers::FlatHashMap<const duckdb::ColumnRefExpression*, size_t>
    _use_of;
  irs::containers::FlatHashMap<const duckdb::TableRef*, Item*> _item_of;
  irs::containers::NodeHashMap<const duckdb::QueryNode*, Shown> _shown;
  irs::containers::FlatHashSet<std::string> _taken;
  irs::containers::FlatHashSet<std::string> _qualifiers;
  irs::containers::FlatHashSet<std::string_view> _loose;
  irs::containers::FlatHashMap<Oid, std::string_view> _columns;
  SeenByName _outer_columns;
};

CurrentNames::CurrentNames(const Printer& printer, const Object* holder)
  : _printer{printer}, _view{printer.View()} {
  _scope = &_scopes.emplace_back();
  if (!holder) {
    return;
  }
  _around = _view.Find(holder->header.parent).get();
  const auto* trigger = holder->If<TriggerDefinition>();
  _in_trigger = trigger;
  _outer = trigger ? &trigger->seen : &holder->As<IndexDefinition>().seen;
  _outer_columns = ByName(*_outer);
  if (!_around) {
    return;
  }
  const auto add_row = [&](std::string_view name) {
    auto& row = AddItem(nullptr, name);
    Describe(row, *_around, *_outer, {});
    row.is_target = true;
    row.is_row = true;
  };
  if (!trigger) {
    Describe(_items.emplace_back(), *_around, *_outer, {});
    return;
  }
  _taken = {trigger->new_table, trigger->old_table};
  if (trigger->for_each == duckdb::TriggerForEach::STATEMENT) {
    return;
  }
  using enum duckdb::TriggerEventType;
  if (!absl::c_linear_search(trigger->events, DELETE_EVENT)) {
    add_row(kNewRow);
  }
  if (!absl::c_linear_search(trigger->events, INSERT_EVENT)) {
    add_row(kOldRow);
  }
}

bool CurrentNames::NameOutputs(const duckdb::QueryNode& tree,
                               std::span<const Identifier> names,
                               size_t columns) {
  const auto* node = &tree;
  _named.insert(node);
  while (node->type == duckdb::QueryNodeType::SET_OPERATION_NODE) {
    const auto& set = irs::utils::downCast<duckdb::SetOperationNode>(*node);
    if (set.setop_type == duckdb::SetOperationType::UNION_BY_NAME) {
      return false;
    }
    node = set.children.front().get();
    _named.insert(node);
  }
  if (node->type != duckdb::QueryNodeType::SELECT_NODE) {
    return false;
  }
  const auto& outputs =
    irs::utils::downCast<duckdb::SelectNode>(*node).select_list;
  if (outputs.size() != columns ||
      absl::c_any_of(
        outputs, [](const auto& output) { return ContainsStar(*output); })) {
    return false;
  }
  _names = names;
  for (size_t i = 0; i != names.size(); ++i) {
    if (auto name = outputs[i]->GetColumnName(); names[i] != name) {
      _replaced.insert(std::move(name));
    }
  }
  return true;
}

Use& CurrentNames::AddUse(const duckdb::ColumnRefExpression& reference) {
  const auto [it, is_new] = _use_of.try_emplace(&reference, _uses.size());
  if (is_new) {
    _uses.push_back({.reference = &reference, .scope = _scope, .time = _clock});
  }
  return _uses[it->second];
}

Item& CurrentNames::AddItem(const duckdb::TableRef* node,
                            std::string_view name) {
  auto& item = _items.emplace_back();
  item.node = node;
  item.scope = _scope;
  item.known_name = Keep(std::string{name});
  item.from = ++_clock;
  _scope->items.push_back(&item);
  if (node) {
    _item_of.emplace(node, &item);
  }
  return item;
}

void CurrentNames::Describe(Item& item, const Object& relation,
                            const SeenRelation& seen,
                            std::span<const Identifier> aliases) {
  item.relation = &relation;
  item.seen = &seen;
  const auto names = NamesOfColumns(relation);
  item.columns.reserve(seen.columns.size());
  for (size_t i = 0; i != seen.columns.size(); ++i) {
    const auto& column = seen.columns[i];
    if (column.column == 0) {
      continue;
    }
    const auto known =
      Keep(i < aliases.size() ? aliases[i].GetIdentifierName() : column.name);
    const auto it = names.find(column.column);
    if (it != names.end()) {
      _columns.try_emplace(column.column, it->second);
    }
    const bool keeps = i < aliases.size() || it == names.end();
    item.columns.try_emplace(column.column, known, keeps ? known : it->second);
    item.known.try_emplace(known, column.column);
  }
  for (const auto& [oid, name] : names) {
    const auto it = item.columns.find(oid);
    item.names.insert(it == item.columns.end() ? name : it->second.now);
  }
  item.is_open = item.names.empty();
  const auto by_place = seen.complete ? kForever : aliases.size();
  size_t place = 0;
  ForEachColumn(relation, [&](const auto& column) {
    item.is_changed |=
      place < by_place && (place >= seen.columns.size() ||
                           seen.columns[place].column != column.oid);
    ++place;
  });
}

const Shown& CurrentNames::ShownBy(const duckdb::QueryNode& node) {
  const auto [known, is_new] = _shown.try_emplace(&node);
  auto& shown = known->second;
  if (!is_new) {
    return shown;
  }
  const auto add = [&](const duckdb::QueryNode& child) {
    const auto& from = ShownBy(child);
    shown.names.insert(shown.names.end(), from.names.begin(), from.names.end());
    shown.is_open |= from.is_open;
  };
  if (node.type == duckdb::QueryNodeType::SET_OPERATION_NODE) {
    const auto& set = irs::utils::downCast<duckdb::SetOperationNode>(node);
    const bool by_name =
      set.setop_type == duckdb::SetOperationType::UNION_BY_NAME;
    for (size_t i = 0; i != (by_name ? set.children.size() : 1); ++i) {
      add(*set.children[i]);
    }
  } else if (node.type == duckdb::QueryNodeType::RECURSIVE_CTE_NODE) {
    add(*irs::utils::downCast<duckdb::RecursiveCTENode>(node).left);
  } else if (const auto* outputs = OutputsOf(node)) {
    shown.names.reserve(outputs->size());
    for (const auto& output : *outputs) {
      const bool is_star = ContainsStar(*output);
      shown.is_open |= is_star;
      shown.names.push_back(is_star ? std::string_view{}
                                    : Keep(output->GetColumnName()));
    }
  } else {
    shown.is_open = true;
  }
  return shown;
}

void CurrentNames::Show(Item& item, const Shown& shown,
                        std::span<const Identifier> aliases) {
  item.is_open = shown.is_open;
  item.hides_names = shown.is_open;
  for (const auto& alias : aliases) {
    item.names.insert(Keep(alias.GetIdentifierName()));
  }
  const auto replaced =
    shown.is_open ? 0 : std::min(aliases.size(), shown.names.size());
  item.names.insert(shown.names.begin() + static_cast<ptrdiff_t>(replaced),
                    shown.names.end());
}

void CurrentNames::Show(Item& item, const SeenRelation& seen,
                        std::span<const Identifier> aliases) {
  item.seen = &seen;
  item.is_open = !seen.complete;
  item.hides_names = seen.columns.empty();
  for (const auto& alias : aliases) {
    item.names.insert(Keep(alias.GetIdentifierName()));
  }
  for (const auto& column : seen.columns) {
    item.names.insert(Keep(column.name));
    if (column.column != 0) {
      _columns.try_emplace(column.column, NameOfColumn(_view, column.column));
    }
  }
}

const duckdb::CommonTableExpressionInfo* CurrentNames::CteOf(
  const duckdb::BaseTableRef& table) const {
  if (table.reference || !table.seen.columns.empty()) {
    return nullptr;
  }
  for (const Scope* scope = _scope; scope; scope = scope->outer) {
    if (!scope->query) {
      continue;
    }
    const auto& ctes = scope->query->cte_map.map;
    if (const auto it = ctes.find(table.Table()); it != ctes.end()) {
      return it->second.get();
    }
  }
  return nullptr;
}

void CurrentNames::Enter(const duckdb::QueryNode& node) {
  auto& scope = _scopes.emplace_back();
  scope.outer = _scope;
  scope.query = &node;
  scope.entered = _clock;
  _scope = &scope;
  for (const auto& [name, _] : node.cte_map.map) {
    _taken.emplace(name);
  }
  const auto* insert = AsInsert(&scope);
  if (!insert) {
    return;
  }
  const auto& name =
    insert->alias.empty() ? insert->qualified_name.name : insert->alias;
  auto& target = AddItem(nullptr, name);
  target.is_target = true;
  if (const auto* relation = ReferencedRelation(_view, insert->reference)) {
    Describe(target, *relation, insert->seen, {});
  } else {
    Show(target, insert->seen, {});
  }
  if (insert->select_statement) {
    target.from = kForever;
  }
}

void CurrentNames::Leave(const duckdb::QueryNode& node) {
  const auto order = [&](const duckdb::ParsedExpression& item) {
    if (item.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return;
    }
    const auto it =
      _use_of.find(&irs::utils::downCast<duckdb::ColumnRefExpression>(item));
    if (it != _use_of.end() && it->first->ColumnNames().size() == 1) {
      _uses[it->second].is_order = true;
    }
  };
  for (const auto& modifier : node.modifiers) {
    if (modifier->type == duckdb::ResultModifierType::ORDER_MODIFIER) {
      for (const auto& item :
           irs::utils::downCast<duckdb::OrderModifier>(*modifier).orders) {
        order(*item.expression);
      }
    } else if (modifier->type ==
               duckdb::ResultModifierType::DISTINCT_MODIFIER) {
      for (const auto& target :
           irs::utils::downCast<duckdb::DistinctModifier>(*modifier)
             .distinct_on_targets) {
        order(*target);
      }
    }
  }
  if (node.type == duckdb::QueryNodeType::MERGE_QUERY_NODE) {
    HideFrom(irs::utils::downCast<duckdb::MergeQueryNode>(node));
  }
  if (const auto* outputs = OutputsOf(node)) {
    for (const auto& output : *outputs) {
      _outputs.push_back(output->GetColumnName());
    }
  }
  _scope = _scope->outer;
  if (const auto* insert = AsInsert(_scope);
      insert && insert->select_statement &&
      insert->select_statement->node.get() == &node) {
    _scope->items.front()->from = ++_clock;
  }
}

void CurrentNames::HideFrom(const duckdb::MergeQueryNode& merge) {
  auto& items = _scope->items;
  auto& target = *items.front();
  const auto hide = [&](const duckdb::ParsedExpression& tree,
                        const Item& item) {
    ForEachReference(tree, [&](const duckdb::ColumnRefExpression& reference) {
      if (const auto it = _use_of.find(&reference); it != _use_of.end()) {
        _uses[it->second].hidden = &item;
      }
    });
  };
  for (const auto& [condition, actions] : merge.actions) {
    if (condition == duckdb::MergeActionCondition::WHEN_MATCHED) {
      continue;
    }
    const bool by_target =
      condition == duckdb::MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET;
    if (!by_target && items.size() != 2) {
      continue;
    }
    const auto& hidden = by_target ? target : *items.back();
    for (const auto& action : actions) {
      if (action->condition) {
        hide(*action->condition, hidden);
      }
      for (const auto& value : action->expressions) {
        hide(*value, hidden);
      }
      if (const auto& set = action->update_info) {
        for (const auto& value : set->expressions) {
          hide(*value, hidden);
        }
        if (set->condition) {
          hide(*set->condition, hidden);
        }
      }
    }
  }
  if (merge.using_columns.empty()) {
    return;
  }
  const bool is_split = absl::c_any_of(target.columns, [&](const auto& column) {
    const auto& [known, now] = column.second;
    return known != now && absl::c_linear_search(merge.using_columns, known);
  });
  if (is_split) {
    _split.insert(&merge);
    return;
  }
  NeedNames(merge.using_columns);
  for (const auto& name : merge.using_columns) {
    _scope->merged.emplace_back(name, items);
  }
}

void CurrentNames::Declare(const auto& tree,
                           const duckdb::identifier_set_t& names,
                           const auto& means) {
  ForEachReference(tree, [&](const duckdb::ColumnRefExpression& reference) {
    if (!means(reference) || !names.contains(reference.ColumnNames().front())) {
      return;
    }
    if (auto& use = AddUse(reference); !use.parameter_of) {
      use.parameter_of = &tree;
    }
  });
}

void CurrentNames::Read(const duckdb::ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case duckdb::ExpressionClass::COLUMN_REF:
      Read(irs::utils::downCast<duckdb::ColumnRefExpression>(node));
      break;
    case duckdb::ExpressionClass::STAR:
      Read(irs::utils::downCast<duckdb::StarExpression>(node));
      break;
    case duckdb::ExpressionClass::LAMBDA: {
      const auto& lambda = irs::utils::downCast<duckdb::LambdaExpression>(node);
      Declare(lambda, lambda.ParameterNames(),
              [](const auto& reference) { return reference.column == 0; });
      break;
    }
    case duckdb::ExpressionClass::FUNCTION:
    case duckdb::ExpressionClass::WINDOW:
      if (duckdb::Binder::CountedRelation(node)) {
        _counted.insert(&*node.Children().begin());
      }
      break;
    default:
      break;
  }
  if (!_scope->query) {
    return;
  }
  const auto* outputs = OutputsOf(*_scope->query);
  auto& ends = _scope->output_ends;
  if (outputs && ends.size() != outputs->size() &&
      (*outputs)[ends.size()].get() == &node) {
    ends.push_back(_uses.size());
  }
}

bool CurrentNames::IsWholeRow(
  const duckdb::ColumnRefExpression& reference) const {
  if (reference.column == 0) {
    return false;
  }
  const auto& relation = _view.Holding(reference.column);
  return relation && OwnTypesOf(*relation).type == reference.column;
}

void CurrentNames::Read(const duckdb::ColumnRefExpression& reference) {
  const auto& names = reference.ColumnNames();
  const bool is_marked = reference.column != 0 && !IsWholeRow(reference);
  if (!is_marked && _in_trigger && names.size() > 1 &&
      IsRowOfTrigger(names.front())) {
    return;
  }
  const auto part = reference.ColumnPart();
  for (size_t i = 0; i != std::max<size_t>(part, !is_marked); ++i) {
    _qualifiers.emplace(names[i]);
  }
  AddUse(reference);
}

void CurrentNames::Read(const duckdb::StarExpression& star) {
  _qualifiers.emplace(star.RelationName());
  for (const auto& column : star.ExcludeList()) {
    _qualifiers.emplace(column.table.name);
  }
  for (const auto& [column, _] : star.RenameList()) {
    _qualifiers.emplace(column.table.name);
  }
  _stars.push_back({.star = &star, .scope = _scope, .time = _clock});
}

void CurrentNames::Read(const duckdb::TableRef& node) {
  if (const auto* table = AsTable(&node)) {
    Read(*table);
    return;
  }
  if (!node.alias.empty()) {
    _scope->aliases.push_back(Keep(node.alias.GetIdentifierName()));
  }
  switch (node.type) {
    using enum duckdb::TableReferenceType;
    case JOIN:
      Read(irs::utils::downCast<duckdb::JoinRef>(node));
      return;
    case EMPTY_FROM:
      return;
    case SUBQUERY: {
      const auto& subquery =
        *irs::utils::downCast<duckdb::SubqueryRef>(node).subquery->node;
      Show(AddItem(&node, node.alias), ShownBy(subquery),
           node.column_name_alias);
      return;
    }
    case TABLE_FUNCTION: {
      const auto& ref = irs::utils::downCast<duckdb::TableFunctionRef>(node);
      const auto& call =
        irs::utils::downCast<duckdb::FunctionExpression>(*ref.function);
      Show(
        AddItem(&node, node.alias.empty() ? call.FunctionName() : node.alias),
        ref.seen, node.column_name_alias);
      return;
    }
    case PIVOT: {
      const auto& pivot = irs::utils::downCast<duckdb::PivotRef>(node);
      NeedNames(pivot.groups);
      Close(*pivot.source);
      break;
    }
    case MATCH_RECOGNIZE:
      Close(*irs::utils::downCast<duckdb::MatchRecognizeRef>(node).input);
      break;
    case GRAPH_TABLE: {
      const auto& graph = irs::utils::downCast<duckdb::GraphTableRef>(node);
      ReadCalls(graph);
      const GraphVariables variables{graph};
      const auto read = [&](const duckdb::ParsedExpression& expression) {
        ForEachNameArgument(expression,
                            [&](const auto& argument, bool names_property) {
                              if (names_property) {
                                AddUse(argument).parameter_of = &expression;
                              } else if (variables.elements.contains(
                                           argument.ColumnNames().front())) {
                                AddUse(argument).parameter_of = &graph;
                              }
                            });
      };
      VisitTree(graph, TreeReader{read, [](const duckdb::TableRef&) {},
                                  [](const duckdb::QueryNode&) {}});
      Declare(graph, variables.All(), [&](const auto& reference) {
        return variables.Catch(reference);
      });
      Shown shown;
      if (graph.IsCall()) {
        for (const auto& result : SignatureOf(*graph.functions.back()).result) {
          shown.names.push_back(result.name);
        }
      }
      for (const auto& column : graph.columns) {
        shown.names.push_back(Keep(column->GetColumnName()));
      }
      Show(AddItem(&node, graph.AliasOrDefault()), shown,
           node.column_name_alias);
      return;
    }
    default:
      break;
  }
  Show(AddItem(&node, node.alias), Shown{.is_open = true},
       node.column_name_alias);
}

void CurrentNames::ReadCalls(const duckdb::GraphTableRef& graph) {
  if (graph.functions.empty()) {
    return;
  }
  auto& known = _items.emplace_back();
  for (const auto& property : _view.Find(graph.reference.oid)
                                ->As<PropertyGraphDefinition>()
                                .properties) {
    known.names.insert(property.name);
  }
  irs::containers::FlatHashSet<std::string_view> results;
  for (const auto& function : graph.functions) {
    const auto& arguments =
      irs::utils::downCast<duckdb::FunctionExpression>(*function)
        .GetArguments();
    const auto& signature = SignatureOf(*function);
    const auto places =
      PlacesOf(signature, duckdb::WrittenArguments{arguments, 1});
    std::vector<std::string_view> given;
    for (size_t i = 1; i != signature.parameters.size(); ++i) {
      const auto place = (*places)[i];
      if (place == kOmittedArgument) {
        continue;
      }
      const std::string_view parameter = signature.parameters[i].name;
      const bool is_result = parameter == duckdb::kResultArgument;
      const bool is_name = is_result ||
                           parameter == duckdb::kVertexLabelsArgument ||
                           parameter == duckdb::kEdgeLabelsArgument;
      ForEachReference(
        arguments[place - 1].GetExpression(), [&](const auto& reference) {
          auto& use = AddUse(reference);
          const std::string_view name =
            reference.GetColumnName().GetIdentifierName();
          if (is_result) {
            given.push_back(name);
          }
          if (is_name ||
              (reference.column != 0
                 ? absl::c_linear_search(graph.parts, reference.column)
                 : results.contains(name))) {
            use.parameter_of = function.get();
          } else {
            use.graph = &known;
          }
        });
    }
    if (given.empty()) {
      for (const auto& result : signature.result) {
        given.push_back(result.name);
      }
    }
    results.insert(given.begin(), given.end());
    known.names.insert(given.begin(), given.end());
  }
}

void CurrentNames::Read(const duckdb::BaseTableRef& table) {
  auto& item =
    AddItem(&table, table.alias.empty() ? table.Table() : table.alias);
  item.is_target = _scope->query && TargetOf(*_scope->query) == &table;
  if (const auto* relation = RelationOf(table)) {
    Describe(item, *relation, table.seen, table.column_name_alias);
    return;
  }
  const auto* cte = CteOf(table);
  if (!cte) {
    Show(item, table.seen, table.column_name_alias);
    return;
  }
  Show(
    item, ShownBy(*cte->query_node),
    table.column_name_alias.empty() ? cte->aliases : table.column_name_alias);
  if (!table.column_name_alias.empty()) {
    for (const auto& alias : cte->aliases) {
      item.names.insert(Keep(alias.GetIdentifierName()));
    }
  }
}

void CurrentNames::Read(const duckdb::JoinRef& join) {
  auto& items = _scope->items;
  const auto right = CountItems(*join.right);
  const std::vector<Item*> joined{
    items.end() - static_cast<ptrdiff_t>(CountItems(*join.left) + right),
    items.end()};
  NeedNames(join.using_columns);
  for (const auto& name : join.using_columns) {
    _scope->merged.emplace_back(name, joined);
  }
  if (join.ref_type == duckdb::JoinRefType::NATURAL) {
    for (auto* item : joined) {
      item->passes_names = true;
    }
  }
  if (HidesRightSide(join.type)) {
    ++_clock;
    for (auto* item : std::span{joined}.last(right)) {
      item->until = std::min(item->until, _clock);
    }
  }
}

void CurrentNames::Close(const duckdb::TableRef& source) {
  const auto closed = std::span{_scope->items}.last(CountItems(source));
  const auto start = closed.empty() ? kForever : closed.front()->from;
  ++_clock;
  for (auto* item : closed) {
    item->passes_names = true;
    item->until = std::min(item->until, _clock);
  }
  for (auto it = _uses.rbegin(); it != _uses.rend() && it->time >= start;
       ++it) {
    it->is_inside = true;
  }
}

bool CurrentNames::Decide() {
  NameItems();
  for (auto& use : _uses) {
    if (!use.parameter_of) {
      Resolve(use);
    }
  }
  if (_is_unclear) {
    return false;
  }
  for (const auto& star : _stars) {
    Spell(star);
  }
  for (auto& item : _items) {
    item.is_listed = NeedsList(item);
  }
  for (bool is_changed = true; is_changed;) {
    is_changed = false;
    _is_caught = false;
    for (auto& use : _uses) {
      is_changed |= !use.parameter_of && Protect(use);
    }
    for (const auto& scope : _scopes) {
      is_changed |= Protect(scope);
    }
    for (const auto& listed : _listed) {
      is_changed |= Protect(listed);
    }
  }
  FollowRelations();
  for (const auto& scope : _scopes) {
    if (_split.contains(scope.query)) {
      _conditions.emplace(scope.query, ConditionOf(scope));
    }
  }
  return _named.empty() || !_is_caught;
}

void CurrentNames::NameItems() {
  irs::containers::FlatHashMap<std::string_view, Oid> known;
  for (const auto& item : _items) {
    if (const auto* called = AsFunction(item.node);
        called && called->alias.empty() && IsRenamed(*called)) {
      item.scope->aliases.push_back(item.known_name);
    }
    const auto* table = AsTable(item.node);
    if (!table) {
      continue;
    }
    const auto* relation = item.relation;
    const std::string_view name =
      relation ? relation->header.name : table->seen.name;
    if (item.known_name != name &&
        (!table->alias.empty() || _qualifiers.contains(item.known_name))) {
      item.scope->aliases.push_back(item.known_name);
    }
    const auto oid = relation ? relation->header.oid : Oid{0};
    if (const auto [it, is_new] = known.try_emplace(name, oid);
        !is_new && it->second != oid) {
      _taken.emplace(name);
    }
  }
  const auto follow = [&](Item& item, const duckdb::QualifiedName& now) {
    if (!_qualifiers.contains(item.known_name)) {
      item.name = Keep(now.name.GetIdentifierName());
    }
  };
  for (auto& item : _items) {
    item.name = item.known_name;
    if (const auto* table = AsTable(item.node); table && table->alias.empty()) {
      follow(item, NameOf(*table, item.scope));
    }
  }
  for (const auto& scope : _scopes) {
    if (const auto* insert = AsInsert(&scope);
        insert && insert->alias.empty()) {
      follow(*scope.items.front(),
             NameOf(_printer, insert->reference, insert->qualified_name));
    }
  }
}

bool IsVisible(const Use& use, const Item& item, size_t time) noexcept {
  return item.from <= time && time < item.until && use.hidden != &item;
}

std::optional<size_t> CurrentNames::PartOf(
  const Item& item, const duckdb::ColumnRefExpression& reference) const {
  const auto& names = reference.ColumnNames();
  if (reference.column != 0) {
    const auto part = reference.ColumnPart();
    const bool fits = item.columns.contains(reference.column) &&
                      (part == 0 || names[part - 1] == item.known_name);
    return fits ? std::optional{part} : std::nullopt;
  }
  if (item.relation && !item.is_row) {
    return std::nullopt;
  }
  const auto shows = [&](std::string_view name) {
    return item.is_row ? _outer_columns.contains(name)
                       : item.names.contains(name);
  };
  for (size_t i = 1; i < names.size(); ++i) {
    if (names[i - 1] == item.known_name &&
        (item.hides_names || shows(names[i]))) {
      return i;
    }
  }
  return shows(names.front()) ? std::optional<size_t>{0} : std::nullopt;
}

std::span<const std::string_view> CurrentNames::OutputsBefore(
  const Use& use, const Scope& scope) {
  const std::span<const std::string_view> names = ShownBy(*scope.query).names;
  if (use.is_order && use.scope == &scope) {
    return names;
  }
  const auto index = static_cast<size_t>(&use - _uses.data());
  const auto read = absl::c_upper_bound(scope.output_ends, index);
  return names.first(static_cast<size_t>(read - scope.output_ends.begin()));
}

bool CurrentNames::ResolveToOutput(Use& use, const Scope& scope, size_t part) {
  if (use.reference->column != 0 || !scope.query) {
    return false;
  }
  const auto outputs = OutputsBefore(use, scope);
  const std::string_view name = use.reference->ColumnNames()[part];
  const auto it = absl::c_find(outputs, name);
  if (it == outputs.end()) {
    return false;
  }
  const auto position = static_cast<size_t>(it - outputs.begin());
  use.output = _named.contains(scope.query) && position < _names.size()
                 ? std::string_view{_names[position]}
                 : *it;
  use.home = &scope;
  use.part = part;
  return true;
}

void CurrentNames::Resolve(Use& use) {
  const auto& reference = *use.reference;
  const auto& names = reference.ColumnNames();
  const bool is_row = IsWholeRow(reference);
  const bool is_marked = reference.column != 0 && !is_row;
  use.part = reference.ColumnPart();
  if (use.is_order && ResolveToOutput(use, *use.scope, 0)) {
    return;
  }
  bool is_unclear = false;
  auto time = use.time;
  for (const auto* scope = use.scope; scope && !is_unclear;
       time = scope->entered, scope = scope->outer) {
    for (auto* item : scope->items) {
      if (!IsVisible(use, *item, time)) {
        continue;
      }
      if (is_row) {
        if (names.back() == item->known_name && item->relation &&
            OwnTypesOf(*item->relation).type == reference.column) {
          item->has_row = true;
          return;
        }
        continue;
      }
      if (const auto part = PartOf(*item, reference)) {
        use.item = item;
        use.home = scope;
        use.part = *part;
        use.is_qualified = item->is_row && !is_marked;
        if (item->hides_names) {
          NeedNames(names);
        }
        return;
      }
      is_unclear |= !is_marked &&
                    (MayShow(*item, names) ||
                     (names.size() == 1 && names.front() == item->known_name));
    }
    if (!is_unclear &&
        ResolveToOutput(use, *scope,
                        names.size() > 1 && names.front() == kOutputs)) {
      return;
    }
  }
  if (!is_marked) {
    NeedNames(names);
    _is_unclear |= absl::c_any_of(
      names, [&](const auto& name) { return _replaced.contains(name); });
  }
}

bool Covers(const StarList& list, const Item& item) {
  const auto& relation = list.star->RelationName();
  return item.from <= list.time && list.time < item.until &&
         (relation.empty() || relation == item.known_name);
}

void CurrentNames::Spell(const StarList& list) {
  const auto& star = *list.star;
  irs::containers::FlatHashSet<std::string_view> names;
  for (const auto& column : star.ExcludeList()) {
    names.emplace(column.column);
  }
  for (const auto& [column, _] : star.ReplaceList()) {
    names.emplace(column);
  }
  for (const auto& [column, _] : star.RenameList()) {
    names.emplace(column.column);
  }
  for (const auto name : names) {
    ListedName listed{.list = list};
    size_t holders = 0;
    for (auto* item : list.scope->items) {
      if (!Covers(list, *item)) {
        continue;
      }
      if (const auto* column = ColumnKnownAs(*item, name)) {
        ++holders;
        listed.item = item;
        listed.column = *column;
      } else if (!item->relation) {
        holders += item->is_open || item->names.contains(name);
      }
    }
    if (!listed.item || listed.column.known == listed.column.now) {
      continue;
    }
    if (holders == 1) {
      _listed.push_back(listed);
    } else {
      _loose.insert(listed.column.known);
    }
  }
}

bool CurrentNames::NeedsList(const Item& item) const {
  if (!item.seen || item.is_target) {
    return false;
  }
  if (!item.relation) {
    return item.seen->complete ||
           absl::c_any_of(item.seen->columns, [&](const auto& column) {
             const auto* now = NameOf(column.column);
             return now && *now != column.name;
           });
  }
  return item.is_changed ||
         absl::c_any_of(item.columns, [&](const auto& column) {
           const auto& [known, now] = column.second;
           return known != now && (item.seen->complete || item.passes_names ||
                                   _loose.contains(known));
         });
}

bool List(Item& item) noexcept {
  if (!item.relation || item.is_target || item.is_listed) {
    return false;
  }
  item.is_listed = true;
  return true;
}

bool Catches(const Item& item, std::string_view name, bool is_new) {
  if (!is_new) {
    if (!item.relation || item.is_listed || !item.names.contains(name)) {
      return false;
    }
    const auto* column = ColumnKnownAs(item, name);
    return !column || column->now != name;
  }
  if (item.is_listed && item.relation) {
    return ColumnKnownAs(item, name);
  }
  return (item.is_open && !item.is_listed) || item.names.contains(name);
}

bool IsMerged(const Scope& scope, std::string_view name, const Item* item) {
  return absl::c_any_of(scope.merged, [&](const MergedColumn& merged) {
    return merged.name == name && absl::c_linear_search(merged.items, item);
  });
}

std::string_view QualifierOf(const Item& item) noexcept {
  return item.is_listed ? item.known_name : item.name;
}

std::string_view CurrentNames::NameOf(const Use& use) const {
  if (!use.output.empty()) {
    return use.output;
  }
  const auto& reference = *use.reference;
  const std::string_view known = reference.ColumnNames()[use.part];
  if (!use.item || use.item->is_listed) {
    return known;
  }
  if (use.item->is_row && reference.column == 0) {
    const auto* now = NameOf(_outer_columns, Identifier{known});
    return now ? *now : known;
  }
  const auto it = use.item->columns.find(reference.column);
  return it == use.item->columns.end() ? known : it->second.now;
}

Item* CurrentNames::CatcherOf(const Use& use, std::string_view name,
                              bool is_new) const {
  if (use.graph && use.graph->names.contains(name)) {
    return use.graph;
  }
  const bool has_fields = use.reference->ColumnNames().size() > 1;
  auto time = use.time;
  for (const auto* scope = use.scope; scope;
       time = scope->entered, scope = scope->outer) {
    for (auto* item : scope->items) {
      if (!IsVisible(use, *item, time)) {
        continue;
      }
      const auto qualifier = QualifierOf(*item);
      if (has_fields && qualifier == name &&
          (is_new || qualifier != item->known_name)) {
        return item;
      }
      if (item != use.item && Catches(*item, name, is_new) &&
          !(IsMerged(*scope, name, item) &&
            (!use.item || IsMerged(*scope, name, use.item)))) {
        return item;
      }
    }
    if (scope == use.home) {
      return nullptr;
    }
  }
  return nullptr;
}

bool CurrentNames::IsCaughtByInnerOutput(const Use& use, std::string_view name,
                                         bool is_new) {
  if (!use.home) {
    return false;
  }
  for (const auto* scope = use.scope; scope != use.home; scope = scope->outer) {
    const bool is_named = _named.contains(scope->query);
    if (!scope->query || (!is_new && !is_named)) {
      continue;
    }
    const auto outputs = OutputsBefore(use, *scope);
    for (size_t i = 0; i != outputs.size(); ++i) {
      if (is_named && i < _names.size() ? _names[i] == name
                                        : outputs[i] == name) {
        return true;
      }
    }
  }
  return false;
}

bool CurrentNames::IsCaughtByOutput(const Use& use, std::string_view name,
                                    bool is_new) const {
  const bool is_named = _named.contains(use.scope->query);
  if (!use.is_order || (!is_new && !is_named)) {
    return false;
  }
  const auto* outputs = OutputsOf(*use.scope->query);
  if (!outputs) {
    return false;
  }
  for (size_t i = 0; i != outputs->size(); ++i) {
    const auto& output = *(*outputs)[i];
    const bool is_same = is_named && i < _names.size()
                           ? _names[i] == name
                           : output.GetColumnName() == name;
    if (!is_same) {
      continue;
    }
    const auto column = use.reference->column;
    return column == 0 ||
           output.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF ||
           irs::utils::downCast<duckdb::ColumnRefExpression>(output).column !=
             column;
  }
  return false;
}

bool CurrentNames::CanQualify(const Use& use) const {
  if (use.is_inside || !use.home) {
    return false;
  }
  const auto qualifier = use.item ? QualifierOf(*use.item) : kOutputs;
  const std::string_view known = use.reference->ColumnNames().front();
  if (qualifier.empty() || (use.item && IsMerged(*use.home, known, use.item))) {
    return false;
  }
  auto time = use.time;
  for (const auto* scope = use.scope; scope;
       time = scope->entered, scope = scope->outer) {
    if (absl::c_any_of(scope->items, [&](const Item* item) {
          return item != use.item && IsVisible(use, *item, time) &&
                 QualifierOf(*item) == qualifier;
        })) {
      return false;
    }
    if (scope == use.home) {
      break;
    }
  }
  return true;
}

bool CurrentNames::Protect(Use& use) {
  const bool wins =
    use.is_order && !use.output.empty() && use.home == use.scope;
  if (use.is_qualified || use.part != 0 || wins) {
    return false;
  }
  const auto name = NameOf(use);
  const bool is_new = name != use.reference->ColumnNames().front();
  const bool by_output = IsCaughtByOutput(use, name, is_new) ||
                         IsCaughtByInnerOutput(use, name, is_new);
  auto* catcher = by_output ? nullptr : CatcherOf(use, name, is_new);
  if (!by_output && !catcher) {
    return false;
  }
  if (CanQualify(use)) {
    use.is_qualified = true;
    return true;
  }
  if ((use.item && is_new && List(*use.item)) || (catcher && List(*catcher))) {
    return true;
  }
  _is_caught = true;
  return false;
}

bool CurrentNames::Protect(const Scope& scope) {
  bool is_changed = false;
  for (const auto& merged : scope.merged) {
    for (auto* item : merged.items) {
      is_changed |=
        Catches(*item, merged.name, /*is_new=*/false) && List(*item);
    }
  }
  return is_changed;
}

bool CurrentNames::Protect(const ListedName& listed) {
  const auto& [list, owner, column] = listed;
  if (owner->is_listed) {
    return false;
  }
  return absl::c_any_of(list.scope->items,
                        [&](const Item* item) {
                          return item != owner && Covers(list, *item) &&
                                 item->names.contains(column.now);
                        }) &&
         List(*owner);
}

void CurrentNames::FollowRelations() {
  const auto follow = [&](const SeenRelation& seen, duckdb::QualifiedName name,
                          bool is_listed) {
    std::vector<Identifier> now;
    if (is_listed ||
        (name.name != seen.name && _qualifiers.contains(seen.name))) {
      now.emplace_back(seen.name);
    } else if (name.name != seen.name || name.schema != seen.schema ||
               name.place != seen.place) {
      if (!name.schema.empty()) {
        now.push_back(std::move(name.schema));
      }
      now.push_back(std::move(name.name));
    } else {
      return;
    }
    _moved.emplace_back(seen.place, seen.schema, seen.name, std::move(now));
  };
  for (const auto& item : _items) {
    if (const auto* table = AsTable(item.node);
        table && table->reference && table->alias.empty()) {
      follow(table->seen, NameOf(*table, item.scope), item.is_listed);
    }
  }
  for (const auto& scope : _scopes) {
    if (const auto* insert = AsInsert(&scope);
        insert && insert->reference && insert->alias.empty()) {
      follow(insert->seen,
             NameOf(_printer, insert->reference, insert->qualified_name),
             false);
    }
  }
}

std::unique_ptr<duckdb::ParsedExpression> CurrentNames::ConditionOf(
  const Scope& scope) const {
  const auto side = [](const Item& item, std::string_view name) {
    const auto* column = ColumnKnownAs(item, name);
    std::vector<Identifier> names;
    if (const auto qualifier = QualifierOf(item); !qualifier.empty()) {
      names.emplace_back(qualifier);
    }
    names.emplace_back(column && !item.is_listed ? column->now : name);
    return std::make_unique<duckdb::ColumnRefExpression>(std::move(names));
  };
  const auto sources = std::span{scope.items}.subspan(1);
  std::vector<std::unique_ptr<duckdb::ParsedExpression>> equal;
  for (const auto& name :
       irs::utils::downCast<duckdb::MergeQueryNode>(*scope.query)
         .using_columns) {
    const auto source = absl::c_find_if(sources, [&](const Item* item) {
      return item->until == kForever &&
             (ColumnKnownAs(*item, name) || item->names.contains(name));
    });
    equal.push_back(std::make_unique<duckdb::ComparisonExpression>(
      duckdb::ExpressionType::COMPARE_EQUAL, side(*scope.items.front(), name),
      side(source == sources.end() ? *sources.back() : **source, name)));
  }
  if (equal.size() == 1) {
    return std::move(equal.front());
  }
  return std::make_unique<duckdb::ConjunctionExpression>(
    duckdb::ExpressionType::CONJUNCTION_AND, std::move(equal));
}

duckdb::QualifiedName CurrentNames::NameOf(
  const Printer& printer, const duckdb::Reference& reference,
  duckdb::QualifiedName written) const {
  if (reference.builtin != Kind::None) {
    const auto* object =
      written.schema.empty() ||
          written.schema == irs::StaticStrings::kPgCatalogSchema
        ? Builtins::Get().Find(reference.builtin, written.name)
        : nullptr;
    return object ? printer.NameOf(*object) : written;
  }
  if (reference.oid == 0) {
    return written;
  }
  const auto& object = _view.Holding(reference.oid);
  if (!object) {
    return written;
  }
  auto name = printer.NameOf(*object, reference.oid);
  if (reference.remote.empty()) {
    return name;
  }
  name.place = std::exchange(name.name, reference.remote.back());
  if (reference.remote.size() > 1) {
    name.schema = reference.remote[reference.remote.size() - 2];
  }
  return name;
}

duckdb::QualifiedName CurrentNames::NameOf(const duckdb::BaseTableRef& table,
                                           const Scope* beside) const {
  const auto& reference = table.reference;
  const auto by = [&](const Printer& printer) {
    return reference.builtin == Kind::None
             ? NameOf(printer, reference, table.GetQualifiedName())
             : printer.NameOf(reference.oid, table.seen);
  };
  auto name = by(_printer);
  const bool is_taken =
    _taken.contains(name.name) ||
    (beside && absl::c_linear_search(beside->aliases, name.name));
  return !name.IsQualified() && is_taken ? by(_printer.Whole()) : name;
}

std::unique_ptr<duckdb::TableRef> CurrentNames::ListOf(
  std::unique_ptr<duckdb::TableRef> relation, const Item& item) const {
  const auto& columns = item.seen->columns;
  auto select = std::make_unique<duckdb::SelectNode>();
  auto& outputs = select->select_list;
  outputs.reserve(columns.size() + 1);
  std::vector<Identifier> known;
  known.reserve(columns.size());
  for (const auto& column : columns) {
    const auto* name = NameOf(column.column);
    auto output = std::make_unique<duckdb::ColumnRefExpression>(
      Identifier{name ? *name : column.name});
    if (name && *name != column.name) {
      output->SetAlias(Identifier{column.name});
    }
    outputs.push_back(std::move(output));
    known.emplace_back(column.name);
  }
  auto aliases = std::exchange(relation->column_name_alias, {});
  bool is_lateral = false;
  if (relation->type == duckdb::TableReferenceType::BASE_TABLE) {
    auto& table = irs::utils::downCast<duckdb::BaseTableRef>(*relation);
    table.SetQualifiedName(NameOf(table, nullptr));
    if (item.has_row) {
      auto row = std::make_unique<duckdb::ColumnRefExpression>(table.Table());
      row->SetAlias(Identifier{item.known_name});
      outputs.push_back(std::move(row));
    }
  } else {
    const auto& call =
      irs::utils::downCast<duckdb::TableFunctionRef>(*relation);
    is_lateral = !call.function->IsScalar();
    if (call.with_ordinality == duckdb::OrdinalityType::WITH_ORDINALITY) {
      outputs.push_back(std::make_unique<duckdb::ColumnRefExpression>(
        duckdb::OrdinalityName(known, aliases)));
    }
  }
  if (outputs.empty()) {
    outputs.push_back(duckdb::ConstantExpression::Null());
  }
  relation->alias.clear();
  auto sample = std::move(relation->sample);
  select->from_table = std::move(relation);
  auto statement = std::make_unique<duckdb::SelectStatement>();
  statement->node = std::move(select);
  auto list = std::make_unique<duckdb::SubqueryRef>(
    std::move(statement), Identifier{item.known_name});
  list->lateral = is_lateral;
  list->sample = std::move(sample);
  list->column_name_alias = std::move(aliases);
  return list;
}

void CurrentNames::Write(duckdb::TableFunctionRef& ref) const {
  const auto* item = ItemOf(ref);
  if (!item || !ref.alias.empty()) {
    return;
  }
  const auto& name = item->known_name;
  const auto& call =
    irs::utils::downCast<duckdb::FunctionExpression>(*ref.function);
  const bool is_renamed = call.FunctionName() != name;
  const bool is_taken =
    absl::c_any_of(item->scope->items, [&](const Item* other) {
      return other->name == name && other->known_name != name;
    });
  if (is_renamed || is_taken) {
    ref.alias = Identifier{name};
  }
}

void CurrentNames::Write(std::unique_ptr<duckdb::TableRef>& node) {
  const auto* item = ItemOf(*node);
  if (item && item->is_listed) {
    node = ListOf(std::move(node), *item);
    return;
  }
  if (node->type == duckdb::TableReferenceType::TABLE_FUNCTION) {
    Write(irs::utils::downCast<duckdb::TableFunctionRef>(*node));
    return;
  }
  if (node->type == duckdb::TableReferenceType::MATCH_RECOGNIZE) {
    _printer.Shorten(irs::utils::downCast<duckdb::MatchRecognizeRef>(*node)
                       .config->order_by_expressions);
    return;
  }
  if (node->type == duckdb::TableReferenceType::GRAPH_TABLE) {
    Write(irs::utils::downCast<duckdb::GraphTableRef>(*node));
    return;
  }
  if (node->type != duckdb::TableReferenceType::BASE_TABLE) {
    return;
  }
  auto& table = irs::utils::downCast<duckdb::BaseTableRef>(*node);
  if (!table.reference) {
    return;
  }
  auto name = NameOf(table, item ? item->scope : nullptr);
  if (table.alias.empty() && name.name != table.Table() &&
      _qualifiers.contains(table.Table())) {
    table.alias = table.Table();
  }
  table.SetQualifiedName(std::move(name));
}

void CurrentNames::Write(duckdb::ColumnRefExpression& reference) {
  auto& names = reference.ColumnNamesMutable();
  const auto* use = UseOf(reference);
  if (use && use->parameter_of) {
    return;
  }
  if (use && use->home) {
    names[use->part] = Identifier{NameOf(*use)};
    if (use->is_qualified) {
      names.emplace(names.begin(),
                    use->item ? QualifierOf(*use->item) : kOutputs);
      return;
    }
  }
  if (IsWholeRow(reference)) {
    return;
  }
  const bool of_row =
    _in_trigger && names.size() > 1 && IsRowOfTrigger(names.front());
  const bool in_index = _outer && !_in_trigger;
  auto part = reference.ColumnPart();
  std::string_view now;
  if (use && use->item) {
    now = names[part];
  } else if (reference.column != 0) {
    if (const auto* known = NameOf(reference.column)) {
      now = *known;
    } else if (const auto& object = _view.Find(reference.column)) {
      names.front() = object->header.name;
      return;
    } else {
      now = NameOfColumn(_view, reference.column);
    }
  } else if (of_row || in_index) {
    part = of_row || (names.size() > 1 && names.front() == _outer->name);
    if (const auto* name = NameOf(_outer_columns, names[part])) {
      now = *name;
    }
  }
  if (!now.empty()) {
    names[part] = Identifier{now};
  }
  const auto drop_front = [&](size_t count) {
    names.erase(names.begin(), names.begin() + static_cast<ptrdiff_t>(count));
  };
  if (in_index) {
    drop_front(part);
    return;
  }
  if (part < 2) {
    return;
  }
  for (const auto& moved : _moved) {
    const size_t with_place = part > 2 && names[0] == moved.place;
    if (names[with_place] == moved.schema &&
        names[with_place + 1] == moved.name) {
      drop_front(with_place + 2);
      names.insert(names.begin(), moved.now.begin(), moved.now.end());
      return;
    }
  }
}

duckdb::identifier_map_t<Identifier> CurrentNames::NewNames(
  const auto& tree, const duckdb::identifier_set_t& names,
  const auto& catches) const {
  auto used = names;
  duckdb::identifier_map_t<Identifier> renamed;
  ForEachReference(tree, [&](const duckdb::ColumnRefExpression& reference) {
    const auto& name = reference.ColumnNames().front();
    used.insert(name);
    if (names.contains(name) && catches(reference) &&
        !UseOf(reference)->parameter_of) {
      renamed.try_emplace(name);
    }
  });
  for (auto& [name, now] : renamed) {
    now = FreeName(name, [&](const std::string& other) {
      return !used.insert(other).second;
    });
  }
  return renamed;
}

void CurrentNames::RenameParameters(
  duckdb::ParsedExpression& node, const void* parameter_of,
  const duckdb::identifier_map_t<Identifier>& names) const {
  if (node.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
    auto& reference = irs::utils::downCast<duckdb::ColumnRefExpression>(node);
    if (const auto* use = UseOf(reference);
        use && use->parameter_of == parameter_of) {
      Rename(reference.ColumnNamesMutable().front(), names);
    }
  }
  for (auto& child : node.ChildrenMutable()) {
    RenameParameters(*child, parameter_of, names);
  }
}

void CurrentNames::Write(duckdb::LambdaExpression& lambda) {
  const auto names =
    NewNames(lambda, lambda.ParameterNames(), [](const auto&) { return true; });
  if (!names.empty()) {
    RenameParameters(lambda, &lambda, names);
  }
}

void CurrentNames::Write(duckdb::GraphTableRef& graph) const {
  graph.graph_name = NameOf(_printer, graph.reference, graph.graph_name);
  const GraphVariables variables{graph};
  const auto names =
    NewNames(graph, variables.All(),
             [&](const auto& reference) { return variables.Catch(reference); });
  if (names.empty()) {
    return;
  }
  ForEachElement(graph,
                 [&](auto& element) { Rename(element.variable, names); });
  for (auto& path : graph.path_patterns) {
    Rename(path.variable, names);
  }
  for (auto* listed : {&graph.rows.variables, &graph.rows.paths}) {
    for (auto& name : *listed) {
      Rename(name, names);
    }
  }
  duckdb::ParsedExpressionIterator::EnumerateTableRefChildren(
    graph, [&](std::unique_ptr<duckdb::ParsedExpression>& expression) {
      RenameParameters(*expression, &graph, names);
      RenameStars(*expression, names);
    });
}

void CurrentNames::HideVirtual(duckdb::StarExpression& star,
                               const StarList& list) const {
  const auto& items = list.scope->items;
  for (const auto* item : items) {
    if (!item->is_listed || !Covers(list, *item)) {
      continue;
    }
    duckdb::QualifiedName table;
    if (items.size() != 1 && star.RelationName().empty()) {
      table.name = item->known_name;
    }
    for (const auto& column : item->seen->columns) {
      if (column.is_virtual) {
        star.ExcludeListMutable().emplace(table, Identifier{column.name});
      }
    }
    if (item->has_row) {
      star.ExcludeListMutable().emplace(table, Identifier{item->known_name});
    }
  }
}

void CurrentNames::Write(duckdb::StarExpression& star) {
  const auto& read = _stars[_next_star++];
  SDB_ASSERT(read.star == &star);
  if (!star.Expression() && !_counted.contains(&star)) {
    HideVirtual(star, read);
  }
  irs::containers::FlatHashMap<std::string_view, std::string_view> names;
  for (const auto& [list, item, column] : _listed) {
    if (list.star == &star && !item->is_listed) {
      names.emplace(column.known, column.now);
    }
  }
  if (names.empty()) {
    return;
  }
  const auto now = [&](const Identifier& column) {
    const auto it = names.find(column.GetIdentifierName());
    return it == names.end() ? column : Identifier{it->second};
  };
  const auto listed = [&](const duckdb::QualifiedColumnName& column) {
    return duckdb::QualifiedColumnName{column.table, now(column.column)};
  };
  const auto excludes = std::exchange(star.ExcludeListMutable(), {});
  for (const auto& column : excludes) {
    star.ExcludeListMutable().insert(listed(column));
  }
  auto replaces = std::exchange(star.ReplaceListMutable(), {});
  for (auto& [column, value] : replaces) {
    star.ReplaceListMutable().try_emplace(now(column), std::move(value));
  }
  auto renames = std::exchange(star.RenameListMutable(), {});
  for (auto& [column, name] : renames) {
    star.RenameListMutable().try_emplace(listed(column), std::move(name));
  }
}

void CurrentNames::Write(duckdb::ConstantExpression& constant) {
  const auto oid = constant.Reference().oid;
  if (oid == 0) {
    return;
  }
  auto& text = constant.GetLiteralMutable().text;
  const auto& object = _view.Holding(oid);
  if (!object) {
    if (const auto column = NameOfColumn(_view, oid); !column.empty()) {
      text = column;
    }
    return;
  }
  switch (object->header.kind) {
    case Kind::Database:
    case Kind::Server: {
      const auto parts = duckdb::QualifiedName::SplitParts(text);
      if (!parts || parts->size() < 2) {
        text = object->header.name;
        return;
      }
      text = _printer.Name(*object);
      for (size_t i = 1; i != parts->size(); ++i) {
        absl::StrAppend(&text, ".",
                        duckdb::SQLIdentifier::ToString((*parts)[i]));
      }
      return;
    }
    case Kind::Role:
    case Kind::Tablespace:
    case Kind::Secret:
      text = object->header.name;
      return;
    case Kind::Function:
      text = text.contains('(') ? _printer.Signature(*object)
                                : _printer.Name(*object);
      return;
    default: {
      const auto rest = std::string_view{text}.substr(duckdb::EndOfName(text));
      const auto own = OwnTypesOf(*object);
      const bool marks_array =
        oid == own.array && !absl::StripAsciiWhitespace(rest).empty();
      text = absl::StrCat(
        _printer.NameOf(*object, marks_array ? own.type : oid).ToString(),
        rest);
    }
  }
}

void CurrentNames::Write(duckdb::TypeExpression& type) {
  if (type.reference.oid == 0) {
    return;
  }
  type.SetQualifiedName(
    NameOf(_printer, type.reference, type.GetQualifiedName()));
}

void CurrentNames::Write(duckdb::ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case duckdb::ExpressionClass::COLUMN_REF:
      Write(irs::utils::downCast<duckdb::ColumnRefExpression>(node));
      break;
    case duckdb::ExpressionClass::LAMBDA:
      Write(irs::utils::downCast<duckdb::LambdaExpression>(node));
      break;
    case duckdb::ExpressionClass::STAR:
      Write(irs::utils::downCast<duckdb::StarExpression>(node));
      break;
    case duckdb::ExpressionClass::CONSTANT:
      Write(irs::utils::downCast<duckdb::ConstantExpression>(node));
      break;
    case duckdb::ExpressionClass::TYPE:
      Write(irs::utils::downCast<duckdb::TypeExpression>(node));
      break;
    case duckdb::ExpressionClass::FUNCTION: {
      auto& function = irs::utils::downCast<duckdb::FunctionExpression>(node);
      _printer.WriteDivision(function);
      WriteName(function);
      if (auto& order_bys = function.OrderByMutable()) {
        _printer.Shorten(order_bys->orders);
      }
      break;
    }
    case duckdb::ExpressionClass::WINDOW: {
      auto& function = irs::utils::downCast<duckdb::WindowExpression>(node);
      WriteName(function);
      _printer.Shorten(function.OrderByMutable());
      _printer.Shorten(function.ArgOrdersMutable());
      break;
    }
    default:
      break;
  }
}

void CurrentNames::Write(std::vector<Identifier>& columns,
                         const SeenRelation& target) const {
  if (columns.empty()) {
    return;
  }
  const auto seen = ByName(target);
  for (auto& column : columns) {
    if (const auto* name = NameOf(seen, column)) {
      column = *name;
    }
  }
}

void CurrentNames::Write(duckdb::QueryNode& node) {
  for (auto& modifier : node.modifiers) {
    if (modifier->type == duckdb::ResultModifierType::ORDER_MODIFIER) {
      _printer.Shorten(
        irs::utils::downCast<duckdb::OrderModifier>(*modifier).orders);
    }
  }
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case INSERT_QUERY_NODE: {
      auto& insert = irs::utils::downCast<duckdb::InsertQueryNode>(node);
      const auto& seen = insert.seen;
      const auto* relation = ReferencedRelation(_view, insert.reference);
      const auto* table = relation ? relation->If<TableDefinition>() : nullptr;
      if (insert.columns.empty() && !insert.default_values && seen.complete &&
          insert.column_order ==
            duckdb::InsertColumnOrder::INSERT_BY_POSITION &&
          (!table || table->columns.size() != seen.columns.size())) {
        for (const auto& column : seen.columns) {
          insert.columns.emplace_back(column.name);
        }
      }
      auto name = NameOf(_printer, insert.reference, insert.qualified_name);
      if (const auto& before = insert.qualified_name.name;
          insert.alias.empty() && name.name != before &&
          _qualifiers.contains(before)) {
        insert.alias = before;
      }
      insert.qualified_name = std::move(name);
      Write(insert.columns, seen);
      if (auto& conflict = insert.on_conflict_info) {
        Write(conflict->set_info, seen);
      }
      break;
    }
    case UPDATE_QUERY_NODE:
      if (const auto* target = TargetOf(node)) {
        Write(irs::utils::downCast<duckdb::UpdateQueryNode>(node).set_info,
              target->seen);
      }
      break;
    case MERGE_QUERY_NODE: {
      auto& merge = irs::utils::downCast<duckdb::MergeQueryNode>(node);
      if (const auto it = _conditions.find(&node); it != _conditions.end()) {
        merge.join_condition = std::move(it->second);
        merge.using_columns.clear();
      }
      if (const auto* target = TargetOf(node)) {
        for (auto& [_, actions] : merge.actions) {
          for (auto& action : actions) {
            Write(action->update_info, target->seen);
            Write(action->insert_columns, target->seen);
          }
        }
      }
      break;
    }
    default:
      break;
  }
  auto* outputs = OutputsOf(node);
  if (!outputs) {
    return;
  }
  const bool is_named = _named.contains(&node);
  for (size_t i = 0; i != outputs->size(); ++i) {
    auto& output = *(*outputs)[i];
    auto name = std::move(_outputs[_next_output++]);
    if (is_named && i < _names.size()) {
      name = _names[i].GetIdentifierName();
    }
    if (output.GetColumnName() != name) {
      output.SetAlias(Identifier{std::move(name)});
    }
  }
}

}  // namespace

std::unique_ptr<duckdb::ParsedExpression> WithCurrentNames(
  const Printer& printer, const duckdb::ParsedExpression& tree,
  const Object* index) {
  auto copy = tree.Copy();
  CurrentNames{printer, index}.WriteInto(*copy);
  return copy;
}

std::unique_ptr<duckdb::QueryNode> WithCurrentNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  const Object* trigger) {
  auto copy = tree.Copy();
  CurrentNames{printer, trigger}.WriteInto(*copy);
  return copy;
}

std::unique_ptr<duckdb::QueryNode> WithOutputNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  std::span<const Identifier> names, size_t columns) {
  auto copy = tree.Copy();
  CurrentNames current{printer, nullptr};
  return current.NameOutputs(*copy, names, columns) && current.WriteInto(*copy)
           ? std::move(copy)
           : nullptr;
}

}  // namespace sdb::catalog
