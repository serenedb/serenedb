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

#include "catalog/current_names.h"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <deque>
#include <exception>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/parser/common_table_expression_info.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/comparison_expression.hpp>
#include <iresearch/parser/expression/conjunction_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/lambda_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/type_expression.hpp>
#include <iresearch/parser/expression/window_expression.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/parser/query_node/delete_query_node.hpp>
#include <iresearch/parser/query_node/insert_query_node.hpp>
#include <iresearch/parser/query_node/merge_query_node.hpp>
#include <iresearch/parser/query_node/query_outputs.hpp>
#include <iresearch/parser/query_node/recursive_cte_node.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/set_operation_node.hpp>
#include <iresearch/parser/query_node/update_query_node.hpp>
#include <iresearch/parser/reference.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/parser/statement/merge_into_statement.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/statement/update_statement.hpp>
#include <iresearch/parser/tableref/at_clause.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/joinref.hpp>
#include <iresearch/parser/tableref/match_recognize_ref.hpp>
#include <iresearch/parser/tableref/pivotref.hpp>
#include <iresearch/parser/tableref/subqueryref.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/routine.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/names.h"
#include "catalog/tree.h"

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
  std::string_view output;
  size_t time = 0;
  size_t part = 0;
  bool is_parameter = false;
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
           ? &relation->Cast<duckdb::BaseTableRef>()
           : nullptr;
}

const duckdb::TableFunctionRef* AsFunction(const duckdb::TableRef* relation) {
  return relation &&
             relation->type == duckdb::TableReferenceType::TABLE_FUNCTION
           ? &relation->Cast<duckdb::TableFunctionRef>()
           : nullptr;
}

const duckdb::BaseTableRef* TargetOf(const duckdb::QueryNode& node) {
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case UPDATE_QUERY_NODE:
      return AsTable(node.Cast<duckdb::UpdateQueryNode>().table.get());
    case DELETE_QUERY_NODE:
      return AsTable(node.Cast<duckdb::DeleteQueryNode>().table.get());
    case MERGE_QUERY_NODE:
      return AsTable(node.Cast<duckdb::MergeQueryNode>().target.get());
    default:
      return nullptr;
  }
}

const duckdb::InsertQueryNode* AsInsert(const Scope* scope) {
  return scope && scope->query &&
             scope->query->type == duckdb::QueryNodeType::INSERT_QUERY_NODE
           ? &scope->query->Cast<duckdb::InsertQueryNode>()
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
      const auto& join = node.Cast<duckdb::JoinRef>();
      return CountItems(*join.left) + CountItems(*join.right);
    }
    case PIVOT:
      return CountItems(*node.Cast<duckdb::PivotRef>().source) + 1;
    case MATCH_RECOGNIZE:
      return CountItems(*node.Cast<duckdb::MatchRecognizeRef>().input) + 1;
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

void ForEachReference(
  const duckdb::ParsedExpression& tree,
  absl::FunctionRef<void(const duckdb::ColumnRefExpression&)> each) {
  const auto expression = [&](const duckdb::ParsedExpression& node) {
    if (node.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
      each(node.Cast<duckdb::ColumnRefExpression>());
    }
  };
  VisitTree(tree, TreeReader{expression, [](const duckdb::TableRef&) {},
                             [](const duckdb::QueryNode&) {}});
}

void RenameParameter(duckdb::ParsedExpression& node, const Identifier& before,
                     const Identifier& now) {
  if (node.GetExpressionClass() == duckdb::ExpressionClass::LAMBDA &&
      node.Cast<duckdb::LambdaExpression>().ParameterNames().contains(before)) {
    return;
  }
  if (node.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
    auto& reference = node.Cast<duckdb::ColumnRefExpression>();
    if (auto& name = reference.ColumnNamesMutable().front();
        reference.column == 0 && name == before) {
      name = now;
    }
  }
  for (auto& child : node.ChildrenMutable()) {
    RenameParameter(*child, before, now);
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

const Object* RelationWith(const CatalogView& view, Oid column) {
  const Object* found = nullptr;
  view.VersionOf(column).ForEach([&](const ObjectPtr& object) {
    const auto* table = object->If<TableDefinition>();
    const auto* query = object->If<ViewDefinition>();
    if ((table && ColumnOf(*table, column)) ||
        (query && absl::c_any_of(query->columns, [&](const ViewColumn& shown) {
           return shown.oid == column;
         }))) {
      found = object.get();
    }
  });
  return found;
}

void ForEachStarred(
  const CatalogView& view, const ViewDefinition& definition,
  absl::FunctionRef<void(const Object& relation, const SeenRelation& seen)>
    each) {
  if (!definition.has_star) {
    return;
  }
  const auto relation = [&](const duckdb::TableRef& node) {
    const auto* table = AsTable(&node);
    if (const auto* source =
          table ? ReferencedRelation(view, table->reference) : nullptr) {
      each(*source, table->seen);
    }
  };
  VisitTree(*definition.query,
            TreeReader{[](const duckdb::ParsedExpression&) {}, relation,
                       [](const duckdb::QueryNode&) {}});
}

bool HasNameOfSource(const ViewDefinition& definition, const ViewColumn& column,
                     const SeenRelation& seen) {
  const auto position =
    static_cast<size_t>(&column - definition.columns.data());
  return column.source != 0 && position >= definition.names.size() &&
         absl::c_none_of(seen.columns, [&](const duckdb::SeenColumn& known) {
           return known.column == column.source && known.name != column.name;
         });
}

bool IsGone(const ColumnsNow& now) {
  return absl::c_any_of(now.from, [](const UsedDefinition& used) {
    return used.definition.expired();
  });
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

  bool RenamesStar() const noexcept { return _renames_star; }

 private:
  void Enter(const duckdb::QueryNode& node);
  void Leave(const duckdb::QueryNode& node);
  void Read(const duckdb::ParsedExpression& node);
  void Read(const duckdb::ColumnRefExpression& reference);
  void Read(const duckdb::StarExpression& star);
  void Read(const duckdb::TableRef& node);
  void Read(const duckdb::BaseTableRef& table);
  void Read(const duckdb::JoinRef& join);
  void Close(const duckdb::TableRef& source);
  void HideFrom(const duckdb::MergeQueryNode& merge);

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
  void Write(duckdb::LambdaExpression& lambda);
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
    const auto& call = ref.function->Cast<duckdb::FunctionExpression>();
    return NameOf(_printer, call.reference, call.GetQualifiedName()).name !=
           call.FunctionName();
  }
  const Item* ItemOf(const duckdb::TableRef& node) const {
    const auto it = _item_of.find(&node);
    return it == _item_of.end() ? nullptr : it->second;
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
  void ForEachColumn(
    const Object& relation, const ColumnNames& names,
    absl::FunctionRef<void(Oid column, std::string_view name)> each) const;
  std::unique_ptr<duckdb::ParsedExpression> StarOf(
    const Item& item, const SeenRelation& seen) const;
  std::unique_ptr<duckdb::TableRef> ListOf(duckdb::BaseTableRef& table,
                                           const Item& item) const;

  const Printer& _printer;
  const CatalogView& _view;
  const SeenRelation* _outer = nullptr;
  const Object* _around = nullptr;
  bool _in_trigger = false;
  bool _is_caught = false;
  bool _is_unclear = false;
  bool _renames_star = false;
  size_t _clock = 0;
  size_t _next_output = 0;
  Scope* _scope = nullptr;
  std::deque<Scope> _scopes;
  std::deque<Item> _items;
  std::deque<std::string> _texts;
  std::vector<Use> _uses;
  std::vector<StarList> _stars;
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
    const auto& set = node->Cast<duckdb::SetOperationNode>();
    if (set.setop_type == duckdb::SetOperationType::UNION_BY_NAME) {
      return false;
    }
    node = set.children.front().get();
    _named.insert(node);
  }
  if (node->type != duckdb::QueryNodeType::SELECT_NODE) {
    return false;
  }
  const auto& outputs = node->Cast<duckdb::SelectNode>().select_list;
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
  const auto names = CurrentColumnNames(_view, relation);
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
  ForEachColumn(relation, names, [&](Oid oid, std::string_view name) {
    const auto it = item.columns.find(oid);
    item.names.insert(it == item.columns.end() ? name : it->second.now);
  });
  item.is_open = item.names.empty();
}

void CurrentNames::ForEachColumn(
  const Object& relation, const ColumnNames& names,
  absl::FunctionRef<void(Oid column, std::string_view name)> each) const {
  if (const auto* table = relation.If<TableDefinition>()) {
    for (const auto& column : table->columns) {
      each(column.oid, column.name);
    }
  } else if (relation.header.kind == Kind::View) {
    for (const auto& column : _printer.ColumnsOf(relation)) {
      const auto it = names.find(column.oid);
      each(column.oid,
           it == names.end() ? std::string_view{column.name} : it->second);
    }
  }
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
    const auto& set = node.Cast<duckdb::SetOperationNode>();
    const bool by_name =
      set.setop_type == duckdb::SetOperationType::UNION_BY_NAME;
    for (size_t i = 0; i != (by_name ? set.children.size() : 1); ++i) {
      add(*set.children[i]);
    }
  } else if (node.type == duckdb::QueryNodeType::RECURSIVE_CTE_NODE) {
    add(*node.Cast<duckdb::RecursiveCTENode>().left);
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
  item.is_open = true;
  item.hides_names = seen.columns.empty();
  for (const auto& alias : aliases) {
    item.names.insert(Keep(alias.GetIdentifierName()));
  }
  for (const auto& column : seen.columns) {
    item.names.insert(Keep(column.name));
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
    const auto it = _use_of.find(&item.Cast<duckdb::ColumnRefExpression>());
    if (it != _use_of.end() && it->first->ColumnNames().size() == 1) {
      _uses[it->second].is_order = true;
    }
  };
  for (const auto& modifier : node.modifiers) {
    if (modifier->type == duckdb::ResultModifierType::ORDER_MODIFIER) {
      for (const auto& item : modifier->Cast<duckdb::OrderModifier>().orders) {
        order(*item.expression);
      }
    } else if (modifier->type ==
               duckdb::ResultModifierType::DISTINCT_MODIFIER) {
      for (const auto& target :
           modifier->Cast<duckdb::DistinctModifier>().distinct_on_targets) {
        order(*target);
      }
    }
  }
  if (node.type == duckdb::QueryNodeType::MERGE_QUERY_NODE) {
    HideFrom(node.Cast<duckdb::MergeQueryNode>());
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

void CurrentNames::Read(const duckdb::ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case duckdb::ExpressionClass::COLUMN_REF:
      Read(node.Cast<duckdb::ColumnRefExpression>());
      break;
    case duckdb::ExpressionClass::STAR:
      Read(node.Cast<duckdb::StarExpression>());
      break;
    case duckdb::ExpressionClass::LAMBDA: {
      const auto names = node.Cast<duckdb::LambdaExpression>().ParameterNames();
      ForEachReference(node, [&](const auto& reference) {
        const auto it = _use_of.find(&reference);
        if (it != _use_of.end() && reference.column == 0 &&
            names.contains(reference.ColumnNames().front())) {
          _uses[it->second].is_parameter = true;
        }
      });
      break;
    }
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

void CurrentNames::Read(const duckdb::ColumnRefExpression& reference) {
  const auto& names = reference.ColumnNames();
  const bool is_marked = reference.column != 0;
  if (!is_marked && _in_trigger && names.size() > 1 &&
      IsRowOfTrigger(names.front())) {
    return;
  }
  const auto part = reference.ColumnPart();
  for (size_t i = 0; i != std::max<size_t>(part, !is_marked); ++i) {
    _qualifiers.emplace(names[i]);
  }
  _use_of.emplace(&reference, _uses.size());
  _uses.push_back({.reference = &reference, .scope = _scope, .time = _clock});
}

void CurrentNames::Read(const duckdb::StarExpression& star) {
  _qualifiers.emplace(star.RelationName());
  if (star.ExcludeList().empty() && star.ReplaceList().empty() &&
      star.RenameList().empty()) {
    return;
  }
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
      Read(node.Cast<duckdb::JoinRef>());
      return;
    case EMPTY_FROM:
      return;
    case SUBQUERY: {
      const auto& subquery = *node.Cast<duckdb::SubqueryRef>().subquery->node;
      Show(AddItem(&node, node.alias), ShownBy(subquery),
           node.column_name_alias);
      return;
    }
    case TABLE_FUNCTION: {
      const auto& ref = node.Cast<duckdb::TableFunctionRef>();
      const auto& call = ref.function->Cast<duckdb::FunctionExpression>();
      Show(
        AddItem(&node, node.alias.empty() ? call.FunctionName() : node.alias),
        ref.seen, node.column_name_alias);
      return;
    }
    case PIVOT: {
      const auto& pivot = node.Cast<duckdb::PivotRef>();
      NeedNames(pivot.groups);
      Close(*pivot.source);
      break;
    }
    case MATCH_RECOGNIZE:
      Close(*node.Cast<duckdb::MatchRecognizeRef>().input);
      break;
    default:
      break;
  }
  Show(AddItem(&node, node.alias), Shown{.is_open = true},
       node.column_name_alias);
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
    if (!use.is_parameter) {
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
      is_changed |= !use.is_parameter && Protect(use);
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
  const bool is_marked = reference.column != 0;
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
      if (list.time < item->from || item->until <= list.time ||
          (!star.RelationName().empty() &&
           star.RelationName() != item->known_name)) {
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
  if (!item.relation || item.is_target) {
    return false;
  }
  if (item.seen->complete && item.names.size() != item.columns.size()) {
    return true;
  }
  return absl::c_any_of(item.columns, [&](const auto& column) {
    const auto& [known, now] = column.second;
    return known != now &&
           (item.seen->complete || item.passes_names || _loose.contains(known));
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
  return item.is_open || (item.is_listed ? ColumnKnownAs(item, name) != nullptr
                                         : item.names.contains(name));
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
           output.Cast<duckdb::ColumnRefExpression>().column != column;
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
  const auto& relation = list.star->RelationName();
  return absl::c_any_of(
           list.scope->items,
           [&](const Item* item) {
             return item != owner && item->from <= list.time &&
                    list.time < item->until &&
                    (relation.empty() || relation == item->known_name) &&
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
       scope.query->Cast<duckdb::MergeQueryNode>().using_columns) {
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

std::unique_ptr<duckdb::ParsedExpression> CurrentNames::StarOf(
  const Item& item, const SeenRelation& seen) const {
  auto star = std::make_unique<duckdb::StarExpression>();
  auto& renames = star->RenameListMutable();
  irs::containers::FlatHashSet<std::string_view> known;
  irs::containers::FlatHashSet<Oid> columns;
  for (const auto& column : seen.columns) {
    const auto* now = NameOf(column.column);
    known.insert(column.name);
    columns.insert(column.column);
    if (now && *now != column.name) {
      renames.try_emplace(duckdb::QualifiedColumnName{Identifier{*now}},
                          Identifier{column.name});
    }
  }
  const auto& relation = *item.relation;
  ForEachColumn(relation, CurrentColumnNames(_view, relation),
                [&](Oid column, std::string_view name) {
                  if (columns.contains(column) ||
                      (!known.contains(name) && !_loose.contains(name))) {
                    return;
                  }
                  auto free = FreeName(name, [&](std::string_view other) {
                    return known.contains(other) || _loose.contains(other) ||
                           item.names.contains(other);
                  });
                  renames.try_emplace(
                    duckdb::QualifiedColumnName{Identifier{name}},
                    Identifier{std::move(free)});
                });
  return star;
}

std::unique_ptr<duckdb::TableRef> CurrentNames::ListOf(
  duckdb::BaseTableRef& table, const Item& item) const {
  const auto& seen = table.seen;
  auto select = std::make_unique<duckdb::SelectNode>();
  if (seen.starred && !seen.complete) {
    select->select_list.push_back(StarOf(item, seen));
  } else {
    for (const auto& column : seen.columns) {
      const auto* name = NameOf(column.column);
      auto output = std::make_unique<duckdb::ColumnRefExpression>(
        Identifier{name ? *name : column.name});
      if (name && *name != column.name) {
        output->SetAlias(Identifier{column.name});
      }
      select->select_list.push_back(std::move(output));
    }
  }
  if (select->select_list.empty()) {
    select->select_list.push_back(duckdb::ConstantExpression::Null());
  }
  auto relation =
    std::make_unique<duckdb::BaseTableRef>(NameOf(table, nullptr));
  relation->at_clause = std::move(table.at_clause);
  select->from_table = std::move(relation);
  auto statement = std::make_unique<duckdb::SelectStatement>();
  statement->node = std::move(select);
  auto list = std::make_unique<duckdb::SubqueryRef>(
    std::move(statement),
    table.alias.empty() ? table.Table() : std::move(table.alias));
  list->sample = std::move(table.sample);
  list->column_name_alias = std::move(table.column_name_alias);
  return list;
}

void CurrentNames::Write(duckdb::TableFunctionRef& ref) const {
  const auto* item = ItemOf(ref);
  if (!item || !ref.alias.empty()) {
    return;
  }
  const auto& name = item->known_name;
  const auto& call = ref.function->Cast<duckdb::FunctionExpression>();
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
  if (node->type == duckdb::TableReferenceType::TABLE_FUNCTION) {
    Write(node->Cast<duckdb::TableFunctionRef>());
    return;
  }
  if (node->type == duckdb::TableReferenceType::MATCH_RECOGNIZE) {
    _printer.Shorten(
      node->Cast<duckdb::MatchRecognizeRef>().config->order_by_expressions);
    return;
  }
  if (node->type != duckdb::TableReferenceType::BASE_TABLE) {
    return;
  }
  auto& table = node->Cast<duckdb::BaseTableRef>();
  const auto* item = ItemOf(table);
  if (item && item->is_listed) {
    _renames_star |= table.seen.starred && !table.seen.complete;
    node = ListOf(table, *item);
    return;
  }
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
  const auto found = _use_of.find(&reference);
  const auto* use = found == _use_of.end() ? nullptr : &_uses[found->second];
  if (use && use->is_parameter) {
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
    } else if (const auto* relation = RelationWith(_view, reference.column)) {
      now = CurrentColumnName(_view, *relation, reference.column);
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

void CurrentNames::Write(duckdb::LambdaExpression& lambda) {
  irs::containers::FlatHashSet<std::string> used;
  irs::containers::FlatHashSet<std::string> caught;
  ForEachReference(lambda, [&](const auto& reference) {
    const auto& name = reference.ColumnNames().front().GetIdentifierName();
    used.insert(name);
    const auto it = _use_of.find(&reference);
    if (it == _use_of.end() || !_uses[it->second].is_parameter) {
      caught.insert(name);
    }
  });
  for (const auto& name : lambda.ParameterNames()) {
    if (!caught.contains(name.GetIdentifierName())) {
      continue;
    }
    const Identifier now{FreeName(name, [&](const std::string& other) {
      return !used.insert(other).second;
    })};
    RenameParameter(*lambda.LeftMutable(), name, now);
    RenameParameter(*lambda.RightMutable(), name, now);
  }
}

void CurrentNames::Write(duckdb::StarExpression& star) {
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
  const auto& object = _view.Holding(oid);
  if (!object) {
    return;
  }
  auto& text = constant.GetLiteralMutable().text;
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
    default:
      text =
        absl::StrCat(_printer.NameOf(*object, oid).ToString(),
                     std::string_view{text}.substr(duckdb::EndOfName(text)));
  }
}

void CurrentNames::Write(duckdb::TypeExpression& type) {
  if (type.reference.oid == 0) {
    return;
  }
  const bool is_array = type.GetTypeName().StartsWith("_");
  auto name = NameOf(_printer, type.reference, type.GetQualifiedName());
  if (is_array && !name.name.StartsWith("_")) {
    name.name = absl::StrCat("_", name.name.GetIdentifierName());
  }
  type.SetQualifiedName(std::move(name));
}

void CurrentNames::Write(duckdb::ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case duckdb::ExpressionClass::COLUMN_REF:
      Write(node.Cast<duckdb::ColumnRefExpression>());
      break;
    case duckdb::ExpressionClass::LAMBDA:
      Write(node.Cast<duckdb::LambdaExpression>());
      break;
    case duckdb::ExpressionClass::STAR:
      Write(node.Cast<duckdb::StarExpression>());
      break;
    case duckdb::ExpressionClass::CONSTANT:
      Write(node.Cast<duckdb::ConstantExpression>());
      break;
    case duckdb::ExpressionClass::TYPE:
      Write(node.Cast<duckdb::TypeExpression>());
      break;
    case duckdb::ExpressionClass::FUNCTION: {
      auto& function = node.Cast<duckdb::FunctionExpression>();
      _printer.WriteDivision(function);
      WriteName(function);
      if (auto& order_bys = function.OrderByMutable()) {
        _printer.Shorten(order_bys->orders);
      }
      break;
    }
    case duckdb::ExpressionClass::WINDOW: {
      auto& function = node.Cast<duckdb::WindowExpression>();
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
      _printer.Shorten(modifier->Cast<duckdb::OrderModifier>().orders);
    }
  }
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case INSERT_QUERY_NODE: {
      auto& insert = node.Cast<duckdb::InsertQueryNode>();
      const auto& seen = insert.seen;
      const auto* relation = ReferencedRelation(_view, insert.reference);
      const auto* table = relation ? relation->If<TableDefinition>() : nullptr;
      if (insert.columns.empty() && !insert.default_values && seen.complete &&
          insert.column_order ==
            duckdb::InsertColumnOrder::INSERT_BY_POSITION &&
          table && table->columns.size() != seen.columns.size()) {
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
        Write(node.Cast<duckdb::UpdateQueryNode>().set_info, target->seen);
      }
      break;
    case MERGE_QUERY_NODE: {
      auto& merge = node.Cast<duckdb::MergeQueryNode>();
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

const ColumnsNow* KnownColumns(const CatalogView& view,
                               const ViewDefinition& definition) {
  for (const auto* known = definition.now.Newest(); known;
       known = known->older) {
    const auto& now = known->value;
    if (absl::c_all_of(now.from, [&](const UsedDefinition& used) {
          const auto& object = view.Find(used.oid);
          return object && !object->definition.owner_before(used.definition) &&
                 !used.definition.owner_before(object->definition);
        })) {
      return &now;
    }
    if (IsGone(now)) {
      break;
    }
  }
  return nullptr;
}

std::span<const ViewColumn> ViewColumns(duckdb::ClientContext& context,
                                        const Object& view) {
  try {
    return duckdb::Binder::ColumnsOfView(context, view);
  } catch (const duckdb::InterruptException&) {
    throw;
  } catch (const std::exception&) {
    return {};
  }
}

std::string_view CurrentColumnName(const CatalogView& view,
                                   const Object& relation, Oid column) {
  if (const auto* table = relation.If<TableDefinition>()) {
    const auto* found = ColumnOf(*table, column);
    return found ? std::string_view{found->name} : std::string_view{};
  }
  const auto names = CurrentColumnNames(view, relation);
  const auto it = names.find(column);
  return it == names.end() ? std::string_view{} : it->second;
}

ColumnNames CurrentColumnNames(const CatalogView& view,
                               const Object& relation) {
  if (const auto* table = relation.If<TableDefinition>()) {
    return NamesOfColumns(*table);
  }
  ColumnNames names;
  const auto* definition = relation.If<ViewDefinition>();
  if (!definition) {
    return names;
  }
  const auto add = [&](std::span<const ViewColumn> columns) {
    for (const auto& column : columns) {
      if (column.oid != 0) {
        names.try_emplace(column.oid, column.name);
      }
    }
  };
  if (const auto* now =
        definition->has_star ? KnownColumns(view, *definition) : nullptr) {
    add(*now->columns);
  } else {
    ForEachStarred(view, *definition,
                   [&](const Object& source, const SeenRelation& seen) {
                     auto of_source = CurrentColumnNames(view, source);
                     for (const auto& column : definition->columns) {
                       if (HasNameOfSource(*definition, column, seen)) {
                         if (const auto it = of_source.find(column.source);
                             it != of_source.end()) {
                           names.try_emplace(column.oid, it->second);
                         }
                       }
                     }
                     names.merge(of_source);
                   });
  }
  add(definition->columns);
  return names;
}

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

std::unique_ptr<duckdb::QueryNode> WithCurrentNames(
  const Printer& printer, const duckdb::QueryNode& tree, bool& renames_star) {
  auto copy = tree.Copy();
  CurrentNames current{printer, nullptr};
  current.WriteInto(*copy);
  renames_star = current.RenamesStar();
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
