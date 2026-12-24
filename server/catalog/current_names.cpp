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
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cstddef>
#include <iresearch/common/sql_identifier.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/star_expression.hpp>
#include <iresearch/parser/expression/type_expression.hpp>
#include <iresearch/parser/expression/window_expression.hpp>
#include <iresearch/parser/query_node/delete_query_node.hpp>
#include <iresearch/parser/query_node/insert_query_node.hpp>
#include <iresearch/parser/query_node/merge_query_node.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/query_node/update_query_node.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/parser/statement/merge_into_statement.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <iresearch/parser/statement/update_statement.hpp>
#include <iresearch/parser/tableref/at_clause.hpp>
#include <iresearch/parser/tableref/basetableref.hpp>
#include <iresearch/parser/tableref/joinref.hpp>
#include <iresearch/parser/tableref/pivotref.hpp>
#include <iresearch/parser/tableref/subqueryref.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/tree.h"

namespace sdb::catalog {
namespace {

using Names = irs::containers::FlatHashSet<std::string>;
using Outputs = std::vector<std::unique_ptr<duckdb::ParsedExpression>>;

template<typename Node>
auto* OutputsOf(Node& node) {
  auto of = [&]<typename T>() -> decltype(&node.template Cast<T>()) {
    return &node.template Cast<T>();
  };
  using List = std::conditional_t<std::is_const_v<Node>, const Outputs, Outputs>;
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case SELECT_NODE:
      return static_cast<List*>(
        &of.template operator()<duckdb::SelectNode>()->select_list);
    case INSERT_QUERY_NODE:
      return static_cast<List*>(
        &of.template operator()<duckdb::InsertQueryNode>()->returning_list);
    case UPDATE_QUERY_NODE:
      return static_cast<List*>(
        &of.template operator()<duckdb::UpdateQueryNode>()->returning_list);
    case DELETE_QUERY_NODE:
      return static_cast<List*>(
        &of.template operator()<duckdb::DeleteQueryNode>()->returning_list);
    case MERGE_QUERY_NODE:
      return static_cast<List*>(
        &of.template operator()<duckdb::MergeQueryNode>()->returning_list);
    default:
      return static_cast<List*>(nullptr);
  }
}

const duckdb::TableRef* TargetOf(const duckdb::QueryNode& node) {
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case INSERT_QUERY_NODE:
      return node.Cast<duckdb::InsertQueryNode>().table_ref.get();
    case UPDATE_QUERY_NODE:
      return node.Cast<duckdb::UpdateQueryNode>().table.get();
    case DELETE_QUERY_NODE:
      return node.Cast<duckdb::DeleteQueryNode>().table.get();
    case MERGE_QUERY_NODE:
      return node.Cast<duckdb::MergeQueryNode>().target.get();
    default:
      return nullptr;
  }
}

const duckdb::SeenRelation* SeenIn(const duckdb::TableRef* relation) {
  return relation && relation->type == duckdb::TableReferenceType::BASE_TABLE
           ? &relation->Cast<duckdb::BaseTableRef>().seen
           : nullptr;
}

bool IsRowOfTrigger(std::string_view name) noexcept {
  return name == "new" || name == "old";
}

size_t EndOfName(std::string_view text) noexcept {
  size_t pos = 0;
  while (pos < text.size()) {
    if (text[pos] == '"') {
      const auto end = text.find('"', pos + 1);
      if (end == std::string_view::npos) {
        return text.size();
      }
      pos = end + 1;
    } else if (absl::ascii_isalnum(text[pos]) || text[pos] == '_' ||
               text[pos] == '$' || text[pos] == '.' ||
               !absl::ascii_isascii(text[pos])) {
      ++pos;
    } else {
      break;
    }
  }
  return pos;
}

class CurrentNames final {
 public:
  CurrentNames(const Printer& printer,
               const duckdb::SeenRelation* outer) noexcept
    : _printer{printer}, _view{printer.View()}, _outer{outer} {}

  template<typename Tree>
  void WriteInto(Tree& tree) {
    _in_trigger = _outer && std::same_as<Tree, duckdb::QueryNode>;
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
    VisitTree(tree,
              TreeVisitor{write_expression, write_relation, write_query});
  }

 private:
  struct Moved {
    const duckdb::SeenRelation* before = nullptr;
    std::vector<duckdb::Identifier> after;
  };

  void Read(const duckdb::ParsedExpression& node);
  void Read(const duckdb::TableRef& node);
  void Read(const duckdb::QueryNode& node);
  void Decide();
  void Write(duckdb::ParsedExpression& node);
  void Write(std::unique_ptr<duckdb::TableRef>& node);
  void Write(duckdb::QueryNode& node);

  void Write(duckdb::ColumnRefExpression& reference);
  void Write(duckdb::ConstantExpression& constant);
  void Write(duckdb::TypeExpression& type);
  void Write(std::vector<duckdb::Identifier>& columns,
             const duckdb::SeenRelation* target) const;
  void Write(std::unique_ptr<duckdb::UpdateSetInfo>& set,
             const duckdb::SeenRelation* target) const {
    if (set) {
      Write(set->columns, target);
    }
  }

  const Object* HolderOf(Oid column) const noexcept {
    return column == 0 ? nullptr : _view.FindByPart(column).get();
  }
  const Object* HolderOf(const duckdb::SeenRelation& seen) const noexcept {
    for (const auto& column : seen.columns) {
      if (const auto* holder = HolderOf(column.column)) {
        return holder;
      }
    }
    return nullptr;
  }

  bool NeedsList(const duckdb::SeenRelation& seen) const;
  duckdb::QualifiedName NameOf(const duckdb::BaseTableRef& table) const;
  duckdb::QualifiedName NameOf(const duckdb::Reference& reference,
                               duckdb::QualifiedName written) const;
  std::unique_ptr<duckdb::TableRef> ListOf(duckdb::BaseTableRef& table) const;

  const Printer& _printer;
  const CatalogView& _view;
  const duckdb::SeenRelation* _outer;
  bool _in_trigger = false;
  bool _has_star = false;
  bool _natural = false;
  size_t _next_output = 0;
  Names _loose;
  Names _bare;
  Names _qualifiers;
  std::vector<std::string> _outputs;
  std::vector<const duckdb::BaseTableRef*> _tables;
  irs::containers::FlatHashSet<const duckdb::TableRef*> _targets;
  irs::containers::FlatHashSet<Oid> _listed;
  std::vector<Moved> _moved;
};

void CurrentNames::Read(const duckdb::ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case duckdb::ExpressionClass::COLUMN_REF: {
      const auto& reference = node.Cast<duckdb::ColumnRefExpression>();
      const auto& names = reference.ColumnNames();
      const auto part =
        reference.column == 0 ? names.size() - 1 : reference.column_part;
      for (size_t i = 0; i != part; ++i) {
        _qualifiers.emplace(names[i]);
      }
      if (reference.column == 0) {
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
  switch (node.type) {
    using enum duckdb::TableReferenceType;
    case BASE_TABLE:
      _tables.push_back(&node.Cast<duckdb::BaseTableRef>());
      break;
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
  if (const auto* target = TargetOf(node)) {
    _targets.insert(target);
  }
  if (const auto* outputs = OutputsOf(node)) {
    for (const auto& output : *outputs) {
      _outputs.push_back(output->GetColumnName());
    }
  }
}

bool CurrentNames::NeedsList(const duckdb::SeenRelation& seen) const {
  if (seen.complete && _has_star) {
    return true;
  }
  const bool renamed = absl::c_any_of(seen.columns, [&](const auto& column) {
    const auto* name = CurrentColumnName(_view, column.column);
    return name && *name != column.name &&
           (_natural || _loose.contains(column.name));
  });
  if (renamed || _has_star) {
    return renamed;
  }
  const auto* holder = HolderOf(seen);
  const auto hides = [&](const auto& column) {
    return (_natural || _bare.contains(column.name)) &&
           absl::c_none_of(seen.columns, [&](const auto& known) {
             return known.column == column.oid;
           });
  };
  if (!holder) {
    return false;
  }
  if (const auto* table = holder->If<TableDefinition>()) {
    return absl::c_any_of(table->columns, hides);
  }
  const auto* view = holder->If<ViewDefinition>();
  return view && absl::c_any_of(view->columns, hides);
}

void CurrentNames::Decide() {
  irs::containers::FlatHashSet<Oid> written;
  for (const auto* table : _tables) {
    if (const auto* holder = HolderOf(table->seen);
        holder && _targets.contains(table)) {
      written.insert(holder->header.oid);
    }
  }
  for (const auto* table : _tables) {
    if (const auto* holder = HolderOf(table->seen);
        holder && !written.contains(holder->header.oid) &&
        NeedsList(table->seen)) {
      _listed.insert(holder->header.oid);
    }
  }
  for (const auto* table : _tables) {
    const auto& seen = table->seen;
    if (!table->alias.empty() || seen.schema.empty()) {
      continue;
    }
    auto name = NameOf(*table);
    const auto* holder = HolderOf(seen);
    const bool listed = holder && _listed.contains(holder->header.oid);
    if (listed || (name.name != seen.name && _qualifiers.contains(seen.name))) {
      _moved.emplace_back(&seen,
                          std::vector<duckdb::Identifier>{seen.name});
    } else if (name.name != seen.name || name.schema != seen.schema ||
               name.place != seen.place) {
      _moved.emplace_back(&seen, std::vector<duckdb::Identifier>{
                                   std::move(name.schema),
                                   std::move(name.name),
                                 });
    }
  }
}

duckdb::QualifiedName CurrentNames::NameOf(
  const duckdb::Reference& reference, duckdb::QualifiedName written) const {
  if (reference.oid == 0 || reference.builtin != Kind::None) {
    return written;
  }
  const auto& object = _view.FindByPart(reference.oid);
  if (!object) {
    return written;
  }
  if (reference.remote.empty()) {
    return _printer.NameOf(*object);
  }
  auto name = _printer.NameOf(*object);
  name.place = std::exchange(name.name, reference.remote.back());
  if (reference.remote.size() > 1) {
    name.schema = reference.remote[reference.remote.size() - 2];
  }
  return name;
}

duckdb::QualifiedName CurrentNames::NameOf(
  const duckdb::BaseTableRef& table) const {
  const auto& reference = table.reference;
  if (reference.builtin == Kind::None) {
    return NameOf(reference, table.GetQualifiedName());
  }
  duckdb::QualifiedName name{table.seen.schema, table.seen.name};
  if (const auto& place = _view.Find(reference.oid);
      place && reference.oid != _printer.Home()) {
    auto of_place = _printer.NameOf(*place);
    name.temporary = of_place.temporary;
    name.place = std::move(of_place.name);
  }
  return name;
}

std::unique_ptr<duckdb::TableRef> CurrentNames::ListOf(
  duckdb::BaseTableRef& table) const {
  const auto& seen = table.seen;
  auto select = std::make_unique<duckdb::SelectNode>();
  const auto add = [&](std::string_view name, std::string_view as) {
    auto column =
      std::make_unique<duckdb::ColumnRefExpression>(duckdb::Identifier{name});
    if (name != as) {
      column->SetAlias(duckdb::Identifier{as});
    }
    select->select_list.push_back(std::move(column));
  };
  if (seen.complete || !_has_star) {
    for (const auto& column : seen.columns) {
      const auto* name = CurrentColumnName(_view, column.column);
      add(name ? *name : column.name, column.name);
    }
  } else {
    auto star = std::make_unique<duckdb::StarExpression>();
    for (const auto& column : seen.columns) {
      if (const auto* name = CurrentColumnName(_view, column.column);
          name && *name != column.name) {
        star->RenameListMutable().try_emplace(
          duckdb::QualifiedColumnName{duckdb::Identifier{*name}},
          duckdb::Identifier{column.name});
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
  if (node->type != duckdb::TableReferenceType::BASE_TABLE) {
    return;
  }
  auto& table = node->Cast<duckdb::BaseTableRef>();
  if (const auto* holder = HolderOf(table.seen);
      holder && _listed.contains(holder->header.oid)) {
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
  auto part = names.size() - 1;
  if (reference.column != 0) {
    part = reference.column_part;
    const bool of_row =
      _in_trigger && part == 1 && IsRowOfTrigger(names.front());
    const auto* holder = HolderOf(reference.column);
    const auto* name = CurrentColumnName(_view, reference.column);
    if (name &&
        (of_row || !holder || !_listed.contains(holder->header.oid))) {
      names[part] = *name;
    }
  } else if (_outer) {
    const bool has_front =
      names.size() > 1 &&
      (_in_trigger ? IsRowOfTrigger(names.front())
                   : names.front() == _outer->name);
    if (has_front || !_in_trigger) {
      auto& name = names[has_front ? 1 : 0];
      const auto column =
        absl::c_find_if(_outer->columns, [&](const auto& known) {
          return name == known.name;
        });
      const auto* now = column == _outer->columns.end()
                          ? nullptr
                          : CurrentColumnName(_view, column->column);
      if (now) {
        name = *now;
      }
    }
  }
  if (part < 2) {
    return;
  }
  for (const auto& [before, after] : _moved) {
    const size_t with_place = part > 2 && names[0] == before->place;
    if (names[with_place] == before->schema &&
        names[with_place + 1] == before->name) {
      const auto first = names.begin();
      names.erase(first, first + static_cast<ptrdiff_t>(with_place) + 2);
      names.insert(names.begin(), after.begin(), after.end());
      return;
    }
  }
}

void CurrentNames::Write(duckdb::ConstantExpression& constant) {
  if (constant.reference.oid == 0) {
    return;
  }
  const auto& object = _view.FindByPart(constant.reference.oid);
  if (!object) {
    return;
  }
  auto& text = constant.GetLiteralMutable().text;
  switch (object->header.kind) {
    case Kind::Database:
    case Kind::Server:
      if (const auto parts = duckdb::QualifiedName::SplitParts(text);
          parts && parts->size() > 1) {
        std::string rest;
        for (size_t i = 1; i != parts->size(); ++i) {
          absl::StrAppend(&rest, ".",
                          duckdb::SQLIdentifier::ToString((*parts)[i]));
        }
        text = absl::StrCat(_printer.Name(*object), rest);
        return;
      }
      text = object->header.name;
      return;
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
      text = absl::StrCat(
        _printer.Name(*object),
        std::string_view{text}.substr(EndOfName(text)));
  }
}

void CurrentNames::Write(duckdb::TypeExpression& type) {
  if (type.reference.oid == 0) {
    return;
  }
  const bool is_array = type.GetTypeName().StartsWith("_");
  auto name = NameOf(type.reference, type.GetQualifiedName());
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
      function.SetQualifiedName(
        NameOf(function.reference, function.GetQualifiedName()));
      break;
    }
    case duckdb::ExpressionClass::WINDOW: {
      auto& function = node.Cast<duckdb::WindowExpression>();
      function.SetQualifiedName(
        NameOf(function.reference, function.GetQualifiedName()));
      break;
    }
    default:
      break;
  }
}

void CurrentNames::Write(std::vector<duckdb::Identifier>& columns,
                         const duckdb::SeenRelation* target) const {
  if (!target) {
    return;
  }
  for (auto& column : columns) {
    const auto seen = absl::c_find_if(target->columns, [&](const auto& known) {
      return column == known.name;
    });
    if (seen == target->columns.end()) {
      continue;
    }
    if (const auto* name = CurrentColumnName(_view, seen->column)) {
      column = *name;
    }
  }
}

void CurrentNames::Write(duckdb::QueryNode& node) {
  switch (node.type) {
    using enum duckdb::QueryNodeType;
    case INSERT_QUERY_NODE: {
      auto& insert = node.Cast<duckdb::InsertQueryNode>();
      const auto& seen = insert.seen;
      if (insert.columns.empty() && !insert.default_values && seen.complete &&
          insert.column_order == duckdb::InsertColumnOrder::INSERT_BY_POSITION) {
        const auto* holder = HolderOf(seen);
        const auto* table = holder ? holder->If<TableDefinition>() : nullptr;
        if (table && table->columns.size() != seen.columns.size()) {
          for (const auto& column : seen.columns) {
            insert.columns.emplace_back(column.name);
          }
        }
      }
      insert.qualified_name =
        NameOf(insert.reference, std::move(insert.qualified_name));
      Write(insert.columns, &seen);
      if (auto& conflict = insert.on_conflict_info) {
        Write(conflict->indexed_columns, &seen);
        Write(conflict->set_info, &seen);
      }
      break;
    }
    case UPDATE_QUERY_NODE: {
      auto& update = node.Cast<duckdb::UpdateQueryNode>();
      Write(update.set_info, SeenIn(update.table.get()));
      break;
    }
    case MERGE_QUERY_NODE: {
      auto& merge = node.Cast<duckdb::MergeQueryNode>();
      const auto* seen = SeenIn(merge.target.get());
      for (auto& [_, actions] : merge.actions) {
        for (auto& action : actions) {
          Write(action->update_info, seen);
          Write(action->insert_columns, seen);
        }
      }
      break;
    }
    default:
      break;
  }
  if (auto* outputs = OutputsOf(node)) {
    for (auto& output : *outputs) {
      auto& before = _outputs[_next_output++];
      if (output->GetColumnName() != before) {
        output->SetAlias(duckdb::Identifier{std::move(before)});
      }
    }
  }
}

}  // namespace

const std::string* CurrentColumnName(const CatalogView& view,
                                     Oid column) noexcept {
  if (column == 0) {
    return nullptr;
  }
  const auto& holder = view.FindByPart(column);
  if (!holder) {
    return nullptr;
  }
  const auto in = [&](const auto& columns) -> const std::string* {
    const auto it = absl::c_find_if(
      columns, [&](const auto& known) { return known.oid == column; });
    return it == columns.end() ? nullptr : &it->name;
  };
  if (const auto* table = holder->If<TableDefinition>()) {
    return in(table->columns);
  }
  const auto* relation = holder->If<ViewDefinition>();
  return relation ? in(relation->columns) : nullptr;
}

std::unique_ptr<duckdb::ParsedExpression> WithCurrentNames(
  const Printer& printer, const duckdb::ParsedExpression& tree,
  const duckdb::SeenRelation* outer) {
  auto copy = tree.Copy();
  CurrentNames{printer, outer}.WriteInto(*copy);
  return copy;
}

std::unique_ptr<duckdb::QueryNode> WithCurrentNames(
  const Printer& printer, const duckdb::QueryNode& tree,
  const duckdb::SeenRelation* outer) {
  auto copy = tree.Copy();
  CurrentNames{printer, outer}.WriteInto(*copy);
  return copy;
}

}  // namespace sdb::catalog
