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

#include <concepts>
#include <cstddef>
#include <exception>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/type_expression.hpp>
#include <iresearch/parser/expression/window_expression.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/parser/query_node/delete_query_node.hpp>
#include <iresearch/parser/query_node/insert_query_node.hpp>
#include <iresearch/parser/query_node/merge_query_node.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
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
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/static_strings.hpp>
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
using duckdb::SeenRelation;
using SeenByName = irs::containers::FlatHashMap<std::string_view, Oid>;

struct ColumnNow {
  std::string_view name;
  Oid relation = 0;
};

struct Moved {
  std::string place;
  std::string schema;
  std::string name;
  std::vector<Identifier> now;
};

template<typename Node>
auto OutputsOf(Node& node)
  -> decltype(&node.template Cast<duckdb::SelectNode>().select_list) {
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case SELECT_NODE:
      return &node.template Cast<duckdb::SelectNode>().select_list;
    case INSERT_QUERY_NODE:
      return &node.template Cast<duckdb::InsertQueryNode>().returning_list;
    case UPDATE_QUERY_NODE:
      return &node.template Cast<duckdb::UpdateQueryNode>().returning_list;
    case DELETE_QUERY_NODE:
      return &node.template Cast<duckdb::DeleteQueryNode>().returning_list;
    case MERGE_QUERY_NODE:
      return &node.template Cast<duckdb::MergeQueryNode>().returning_list;
    default:
      return nullptr;
  }
}

const duckdb::BaseTableRef* AsTable(const duckdb::TableRef* relation) {
  return relation && relation->type == duckdb::TableReferenceType::BASE_TABLE
           ? &relation->Cast<duckdb::BaseTableRef>()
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

bool IsRowOfTrigger(std::string_view name) noexcept {
  return name == "new" || name == "old";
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
  CurrentNames(const Printer& printer, const Object* holder)
    : _printer{printer}, _view{printer.View()} {
    if (!holder) {
      return;
    }
    if (const auto* trigger = holder->If<TriggerDefinition>()) {
      _in_trigger = true;
      _outer = &trigger->seen;
      _taken = {trigger->new_table, trigger->old_table};
    } else {
      _outer = &holder->As<IndexDefinition>().seen;
    }
    _around = _view.Find(holder->header.parent).get();
  }

  template<typename Tree>
  void WriteInto(Tree& tree) {
    const auto expression = [&](const duckdb::ParsedExpression& node) {
      Read(node);
    };
    const auto relation = [&](const duckdb::TableRef& node) { Read(node); };
    const auto query = [&](const duckdb::QueryNode& node) { Read(node); };
    VisitTree(std::as_const(tree), TreeReader{expression, relation, query});
    Decide();
    const auto write_expression = [&](duckdb::ParsedExpression& node) {
      Write(node);
    };
    const auto write_relation = [&](std::unique_ptr<duckdb::TableRef>& node) {
      Write(node);
    };
    const auto write_query = [&](duckdb::QueryNode& node) { Write(node); };
    VisitTree(tree, TreeVisitor{write_expression, write_relation, write_query});
  }

 private:
  void Read(const duckdb::ParsedExpression& node);
  void Read(const duckdb::TableRef& node);
  void Read(const duckdb::QueryNode& node);

  void Decide();
  void Learn(const SeenRelation& seen, const Object* relation);
  bool NeedsList(const SeenRelation& seen, const Object& relation) const;

  void Write(duckdb::ParsedExpression& node);
  void Write(std::unique_ptr<duckdb::TableRef>& node);
  void Write(duckdb::QueryNode& node);
  void Write(duckdb::ColumnRefExpression& reference);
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

  const Object* RelationOf(const duckdb::BaseTableRef& table) const noexcept {
    return table.reference || table.seen.columns.empty()
             ? ReferencedRelation(_view, table.reference)
             : _around;
  }
  const std::string_view* NameOf(Oid column) const noexcept {
    const auto it = _columns.find(column);
    return it == _columns.end() ? nullptr : &it->second.name;
  }
  const std::string_view* NameOf(const SeenByName& seen,
                                 const Identifier& column) const noexcept {
    const auto it = seen.find(column.GetIdentifierName());
    return it == seen.end() ? nullptr : NameOf(it->second);
  }
  duckdb::QualifiedName NameOf(const duckdb::BaseTableRef& table) const;
  duckdb::QualifiedName NameOf(const Printer& printer,
                               const duckdb::Reference& reference,
                               duckdb::QualifiedName written) const;
  template<typename Call>
  void WriteName(Call& call) const {
    auto name = NameOf(_printer, call.reference, call.GetQualifiedName());
    if (name.schema == irs::StaticStrings::kPgCatalogSchema) {
      call.reference = {};
    }
    call.SetQualifiedName(std::move(name));
  }
  std::unique_ptr<duckdb::TableRef> ListOf(duckdb::BaseTableRef& table) const;

  const Printer& _printer;
  const CatalogView& _view;
  const SeenRelation* _outer = nullptr;
  const Object* _around = nullptr;
  bool _in_trigger = false;
  bool _has_star = false;
  bool _natural = false;
  size_t _next_output = 0;
  irs::containers::FlatHashSet<std::string> _taken;
  irs::containers::FlatHashSet<std::string_view> _loose;
  irs::containers::FlatHashSet<std::string_view> _bare;
  irs::containers::FlatHashSet<std::string> _qualifiers;
  std::vector<std::string> _outputs;
  std::vector<const duckdb::BaseTableRef*> _tables;
  std::vector<const duckdb::InsertQueryNode*> _inserts;
  irs::containers::FlatHashSet<Oid> _written;
  irs::containers::FlatHashSet<Oid> _listed;
  irs::containers::FlatHashMap<Oid, ColumnNow> _columns;
  SeenByName _outer_columns;
  std::vector<Moved> _moved;
};

void CurrentNames::Read(const duckdb::ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case duckdb::ExpressionClass::COLUMN_REF: {
      const auto& reference = node.Cast<duckdb::ColumnRefExpression>();
      const auto& names = reference.ColumnNames();
      const bool marked = reference.column != 0;
      if (!marked && _in_trigger && names.size() > 1 &&
          IsRowOfTrigger(names.front())) {
        break;
      }
      const auto part = reference.ColumnPart();
      for (size_t i = 0; i != part; ++i) {
        _qualifiers.emplace(names[i]);
      }
      if (!marked) {
        _loose.insert(names.begin(), names.end());
      }
      if (part == 0) {
        _bare.emplace(names.front());
      }
      break;
    }
    case duckdb::ExpressionClass::STAR: {
      const auto& star = node.Cast<duckdb::StarExpression>();
      _has_star = true;
      _qualifiers.emplace(star.RelationName());
      for (const auto& column : star.ExcludeList()) {
        _loose.emplace(column.column);
      }
      for (const auto& [column, _] : star.ReplaceList()) {
        _loose.emplace(column);
      }
      for (const auto& [column, _] : star.RenameList()) {
        _loose.emplace(column.column);
      }
      break;
    }
    default:
      break;
  }
}

void CurrentNames::Read(const duckdb::TableRef& node) {
  if (const auto* table = AsTable(&node)) {
    _tables.push_back(table);
    return;
  }
  if (!node.alias.empty()) {
    _taken.emplace(node.alias);
  }
  switch (node.type) {
    using enum duckdb::TableReferenceType;
    case JOIN: {
      const auto& join = node.Cast<duckdb::JoinRef>();
      _natural |= join.ref_type == duckdb::JoinRefType::NATURAL;
      _loose.insert(join.using_columns.begin(), join.using_columns.end());
      _bare.insert(join.using_columns.begin(), join.using_columns.end());
      break;
    }
    case PIVOT: {
      const auto& pivot = node.Cast<duckdb::PivotRef>();
      _has_star = true;
      _loose.insert(pivot.groups.begin(), pivot.groups.end());
      break;
    }
    default:
      break;
  }
}

void CurrentNames::Read(const duckdb::QueryNode& node) {
  for (const auto& [name, _] : node.cte_map.map) {
    _taken.emplace(name);
  }
  if (const auto* target = TargetOf(node)) {
    if (const auto* relation = RelationOf(*target)) {
      _written.insert(relation->header.oid);
    }
  }
  if (node.type == duckdb::QueryNodeType::INSERT_QUERY_NODE) {
    const auto& insert = node.Cast<duckdb::InsertQueryNode>();
    _inserts.push_back(&insert);
    if (const auto* relation = ReferencedRelation(_view, insert.reference)) {
      _written.insert(relation->header.oid);
      Learn(insert.seen, relation);
    }
  }
  if (const auto* outputs = OutputsOf(node)) {
    for (const auto& output : *outputs) {
      _outputs.push_back(output->GetColumnName());
    }
  }
}

void CurrentNames::Learn(const SeenRelation& seen, const Object* relation) {
  if (!relation || seen.columns.empty()) {
    return;
  }
  const auto names = CurrentColumnNames(_view, *relation);
  for (const auto& column : seen.columns) {
    if (const auto it = names.find(column.column); it != names.end()) {
      _columns.try_emplace(column.column, it->second, relation->header.oid);
    }
  }
}

bool CurrentNames::NeedsList(const SeenRelation& seen,
                             const Object& relation) const {
  if (seen.complete && _has_star) {
    return true;
  }
  const bool renamed = absl::c_any_of(seen.columns, [&](const auto& column) {
    const auto* name = NameOf(column.column);
    return name && *name != column.name &&
           (_natural || _loose.contains(column.name));
  });
  if (renamed || _has_star) {
    return renamed;
  }
  irs::containers::FlatHashSet<Oid> known;
  known.reserve(seen.columns.size());
  for (const auto& column : seen.columns) {
    known.insert(column.column);
  }
  const auto hides = [&](const auto& column) {
    return (_natural || _bare.contains(column.name)) &&
           !known.contains(column.oid);
  };
  if (const auto* table = relation.If<TableDefinition>()) {
    return absl::c_any_of(table->columns, hides);
  }
  const auto* view = relation.If<ViewDefinition>();
  return view && absl::c_any_of(view->columns, hides);
}

void CurrentNames::Decide() {
  if (_outer) {
    Learn(*_outer, _around);
    _outer_columns = ByName(*_outer);
  }
  for (const auto* table : _tables) {
    Learn(table->seen, RelationOf(*table));
  }
  for (const auto* table : _tables) {
    if (const auto* relation = RelationOf(*table);
        relation && !_written.contains(relation->header.oid) &&
        NeedsList(table->seen, *relation)) {
      _listed.insert(relation->header.oid);
    }
  }
  irs::containers::FlatHashMap<std::string_view, Oid> items;
  for (const auto* table : _tables) {
    const auto* relation = RelationOf(*table);
    const std::string_view name =
      relation ? relation->header.name : table->seen.name;
    if (!table->alias.empty() && table->alias != name) {
      _taken.emplace(table->alias);
    }
    const auto oid = relation ? relation->header.oid : Oid{0};
    if (const auto [it, is_new] = items.try_emplace(name, oid);
        !is_new && it->second != oid) {
      _taken.emplace(name);
    }
  }
  const auto follow = [&](const SeenRelation& seen, duckdb::QualifiedName name,
                          bool listed) {
    std::vector<Identifier> now;
    if (listed || (name.name != seen.name && _qualifiers.contains(seen.name))) {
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
  for (const auto* table : _tables) {
    if (table->reference && table->alias.empty()) {
      const auto* relation = RelationOf(*table);
      follow(table->seen, NameOf(*table),
             relation && _listed.contains(relation->header.oid));
    }
  }
  for (const auto* insert : _inserts) {
    if (insert->reference && insert->alias.empty()) {
      follow(insert->seen,
             NameOf(_printer, insert->reference, insert->qualified_name),
             false);
    }
  }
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

duckdb::QualifiedName CurrentNames::NameOf(
  const duckdb::BaseTableRef& table) const {
  const auto& reference = table.reference;
  const auto by = [&](const Printer& printer) {
    return reference.builtin == Kind::None
             ? NameOf(printer, reference, table.GetQualifiedName())
             : printer.NameOf(reference.oid, table.seen);
  };
  auto name = by(_printer);
  return !name.IsQualified() && _taken.contains(name.name)
           ? by(_printer.Whole())
           : name;
}

std::unique_ptr<duckdb::TableRef> CurrentNames::ListOf(
  duckdb::BaseTableRef& table) const {
  const auto& seen = table.seen;
  auto select = std::make_unique<duckdb::SelectNode>();
  if (seen.complete || !_has_star) {
    for (const auto& column : seen.columns) {
      const auto* name = NameOf(column.column);
      auto output = std::make_unique<duckdb::ColumnRefExpression>(
        Identifier{name ? *name : column.name});
      if (name && *name != column.name) {
        output->SetAlias(Identifier{column.name});
      }
      select->select_list.push_back(std::move(output));
    }
  } else {
    auto star = std::make_unique<duckdb::StarExpression>();
    for (const auto& column : seen.columns) {
      if (const auto* name = NameOf(column.column);
          name && *name != column.name) {
        star->RenameListMutable().try_emplace(
          duckdb::QualifiedColumnName{Identifier{*name}},
          Identifier{column.name});
      }
    }
    select->select_list.push_back(std::move(star));
  }
  auto relation = std::make_unique<duckdb::BaseTableRef>(NameOf(table));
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

void CurrentNames::Write(std::unique_ptr<duckdb::TableRef>& node) {
  if (node->type == duckdb::TableReferenceType::MATCH_RECOGNIZE) {
    _printer.Shorten(
      node->Cast<duckdb::MatchRecognizeRef>().config->order_by_expressions);
    return;
  }
  if (node->type != duckdb::TableReferenceType::BASE_TABLE) {
    return;
  }
  auto& table = node->Cast<duckdb::BaseTableRef>();
  if (const auto* relation = RelationOf(table);
      relation && _listed.contains(relation->header.oid)) {
    node = ListOf(table);
    return;
  }
  if (!table.reference) {
    return;
  }
  auto name = NameOf(table);
  if (table.alias.empty() && name.name != table.Table() &&
      _qualifiers.contains(table.Table())) {
    table.alias = table.Table();
  }
  table.SetQualifiedName(std::move(name));
}

void CurrentNames::Write(duckdb::ColumnRefExpression& reference) {
  auto& names = reference.ColumnNamesMutable();
  const bool of_row =
    _in_trigger && names.size() > 1 && IsRowOfTrigger(names.front());
  const bool in_index = _outer && !_in_trigger;
  auto part = reference.ColumnPart();
  std::string_view now;
  if (reference.column != 0) {
    if (const auto known = _columns.find(reference.column);
        known == _columns.end()) {
      const auto& holder = _view.Holding(reference.column);
      if (holder && holder->header.oid == reference.column) {
        names.front() = holder->header.name;
        return;
      }
      if (holder) {
        now = CurrentColumnName(_view, *holder, reference.column);
      }
    } else if (of_row || !_listed.contains(known->second.relation)) {
      now = known->second.name;
    }
  } else if (of_row || in_index) {
    part = of_row || (names.size() > 1 && names.front() == _outer->name);
    if (const auto* name = NameOf(_outer_columns, names[part])) {
      now = *name;
    }
  }
  if (!now.empty()) {
    names[part] = now;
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
    case duckdb::ExpressionClass::CONSTANT:
      Write(node.Cast<duckdb::ConstantExpression>());
      break;
    case duckdb::ExpressionClass::TYPE:
      Write(node.Cast<duckdb::TypeExpression>());
      break;
    case duckdb::ExpressionClass::FUNCTION: {
      auto& function = node.Cast<duckdb::FunctionExpression>();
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
        Write(conflict->indexed_columns, seen);
        Write(conflict->set_info, seen);
      }
      break;
    }
    case UPDATE_QUERY_NODE:
      if (const auto* target = TargetOf(node)) {
        Write(node.Cast<duckdb::UpdateQueryNode>().set_info, target->seen);
      }
      break;
    case MERGE_QUERY_NODE:
      if (const auto* target = TargetOf(node)) {
        for (auto& [_, actions] : node.Cast<duckdb::MergeQueryNode>().actions) {
          for (auto& action : actions) {
            Write(action->update_info, target->seen);
            Write(action->insert_columns, target->seen);
          }
        }
      }
      break;
    default:
      break;
  }
  if (auto* outputs = OutputsOf(node)) {
    for (auto& output : *outputs) {
      auto& before = _outputs[_next_output++];
      if (output->GetColumnName() != before) {
        output->SetAlias(Identifier{std::move(before)});
      }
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

}  // namespace sdb::catalog
