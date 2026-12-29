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

#include "server/planner/definition_recorder.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <span>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/info/write.hpp"
#include "server/parser/keyword_reference.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/query_outputs.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/file_ref.hpp"
#include "server/parser/tableref/graph_table_ref.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/match_recognize.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/stored_definition.hpp"
#include "server/remote/source.hpp"

namespace duckdb {
namespace {

using sdb::catalog::ReplacingTreeVisitor;
using sdb::catalog::TreeReader;
using sdb::catalog::TreeVisitor;
using sdb::catalog::VisitTree;

[[noreturn]] void ThrowUnknown(std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("cannot store a definition in which nothing tells "
                          "what \"",
                          name, "\" refers to"));
}

void ListColumns(MergeIntoAction& action, std::span<const Identifier> columns,
                 std::span<const std::unique_ptr<ParsedExpression>> values) {
  if (action.action_type == MergeActionType::MERGE_UPDATE) {
    action.update_info = std::make_unique<UpdateSetInfo>();
  }
  const auto& set = action.update_info;
  auto& names = set ? set->columns : action.insert_columns;
  auto& expressions = set ? set->expressions : action.expressions;
  names.assign(columns.begin(), columns.end());
  expressions.reserve(values.size());
  for (const auto& value : values) {
    expressions.push_back(value->Copy());
  }
  action.column_order = InsertColumnOrder::INSERT_BY_POSITION;
}

template<typename Tree>
void NumberTree(DefinitionRecorder& recorder, Tree& tree) {
  const auto expression = [&](ParsedExpression& node) {
    node.node = recorder.NextNode();
  };
  const auto relation = [&](std::unique_ptr<TableRef>& node) {
    node->node = recorder.NextNode();
  };
  const auto query = [&](QueryNode& node) {
    if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
      downCast<InsertQueryNode>(node).node = recorder.NextNode();
    }
  };
  VisitTree(tree, TreeVisitor{expression, relation, query});
}

template<typename Tree>
void Forget(Tree& tree) {
  const auto expression = [](ParsedExpression& node) {
    node.node = 0;
    node.SetQueryLocation(QueryLocation{});
  };
  const auto relation = [](std::unique_ptr<TableRef>& node) {
    node->node = 0;
    node->query_location = {};
  };
  const auto query = [](QueryNode& node) {
    if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
      downCast<InsertQueryNode>(node).node = 0;
    }
  };
  VisitTree(tree, TreeVisitor{expression, relation, query});
}

std::vector<uint32_t> NodesOf(const ParsedExpression& tree) {
  std::vector<uint32_t> nodes;
  const auto expression = [&](const ParsedExpression& node) {
    nodes.push_back(node.node);
  };
  const auto relation = [&](const TableRef& node) {
    nodes.push_back(node.node);
  };
  const auto query = [&](const QueryNode& node) {
    if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
      nodes.push_back(downCast<InsertQueryNode>(node).node);
    }
  };
  VisitTree(tree, TreeReader{expression, relation, query});
  return nodes;
}

std::string_view SchemaOfBuiltin(const sdb::catalog::Object& object) {
  const auto& schema =
    sdb::catalog::Builtins::Get().Version().Find(object.header.parent);
  return schema && schema->header.name != irs::StaticStrings::kPgCatalogSchema
           ? std::string_view{schema->header.name}
           : std::string_view{};
}

}  // namespace

Reference ReferenceTo(const sdb::catalog::Object& object) {
  const auto& header = object.header;
  if (const auto* remote = sdb::catalog::RemoteTypeOf(object)) {
    return {.oid = header.parent, .remote = remote->path};
  }
  return sdb::catalog::IsBuiltin(header.oid) ? Reference{.builtin = header.kind}
                                             : Reference{.oid = header.oid};
}

Reference ReferenceTo(const sdb::catalog::NamedType& type) {
  auto reference = ReferenceTo(*type.object);
  if (reference.oid == type.object->header.oid) {
    reference.oid = sdb::catalog::OidOf(type);
  }
  return reference;
}

uint32_t DefinitionRecorder::NextNode() {
  const auto node = _answers.size();
  if (node >> ParsedExpression::kNodeBits != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("the definition is too large"));
  }
  _answers.emplace_back();
  return static_cast<uint32_t>(node);
}

void DefinitionRecorder::Number(ParsedExpression& tree) {
  NumberTree(*this, tree);
}

void DefinitionRecorder::Number(QueryNode& tree) { NumberTree(*this, tree); }

void DefinitionRecorder::Meets(sdb::catalog::Oid oid) {
  if (oid == 0 || sdb::catalog::IsBuiltin(oid)) {
    return;
  }
  if (_session_object == 0 && sdb::catalog::IsSession(oid)) {
    _session_object = oid;
  }
  if (!absl::c_linear_search(_used, oid)) {
    _used.push_back(oid);
  }
}

void DefinitionRecorder::Uses(const sdb::catalog::Object& object) {
  const auto oid = ReferenceTo(object).oid;
  if (!sdb::catalog::IsBuiltin(oid) && !absl::c_linear_search(_used, oid)) {
    _used.push_back(oid);
  }
}

void DefinitionRecorder::Found(uint32_t node,
                               const sdb::catalog::Object& object) {
  Found(node, object, ReferenceTo(object));
}

void DefinitionRecorder::Found(uint32_t node,
                               const sdb::catalog::Object& object,
                               Reference reference) {
  if (node == 0) {
    Uses(object);
    return;
  }
  Meets(reference.oid);
  Refer(node, std::move(reference), object);
}

void DefinitionRecorder::Refer(uint32_t node, Reference reference,
                               const sdb::catalog::Object& object) {
  auto& answer = _answers[node];
  answer.builtin_schema = reference.builtin == sdb::catalog::Kind::None
                            ? std::string_view{}
                            : SchemaOfBuiltin(object);
  answer.reference = std::move(reference);
}

void DefinitionRecorder::Found(uint32_t node, Reference reference,
                               SeenRelation seen) {
  Meets(reference.oid);
  auto& answer = _answers[node];
  answer.in_tree = !reference;
  answer.reference = std::move(reference);
  if (answer.read.size() != seen.columns.size()) {
    answer.read.assign(seen.columns.size(), false);
  }
  seen.complete = answer.seen.complete;
  answer.seen = std::move(seen);
}

void DefinitionRecorder::FoundInTree(uint32_t node, uint32_t rows_of) {
  auto& answer = _answers[node];
  answer.in_tree = true;
  answer.rows_of = rows_of;
}

void DefinitionRecorder::Mark(uint32_t node, const sdb::catalog::Object& object,
                              sdb::catalog::Oid oid) {
  const auto& reference = _answers[node].reference;
  auto found = ReferenceTo(object);
  if (!found.remote.empty()) {
    Meets(found.oid);
    return;
  }
  if (found.oid != 0) {
    found.oid = oid;
  }
  if (node != 0 && reference && reference != found) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("a definition cannot contain a string that names several "
              "objects"));
  }
  Meets(object.header.oid);
  Refer(node, std::move(found), object);
}

void DefinitionRecorder::Read(uint32_t node, uint32_t column) {
  if (auto& read = _answers[node].read; column < read.size()) {
    read[column] = true;
  }
}

void DefinitionRecorder::ReadVirtual(uint32_t node, std::string_view name,
                                     const LogicalType& type) {
  auto& known = _answers[node].virtual_columns;
  if (node != 0 && absl::c_none_of(known, [&](const SeenColumn& column) {
        return column.name == name;
      })) {
    known.push_back({
      .name = std::string{name},
      .is_virtual = true,
      .type = type,
    });
  }
}

void DefinitionRecorder::Star(uint32_t node) {
  if (node != 0) {
    auto& answer = _answers[node];
    answer.read.assign(answer.read.size(), true);
    answer.seen.complete = true;
  }
}

void DefinitionRecorder::Row(uint32_t node, uint32_t relation,
                             sdb::catalog::Oid type) {
  if (node == 0) {
    return;
  }
  if (_rows_of == 0) {
    Star(relation);
  }
  _answers[node].column = _rows_of != 0 ? _rows_of : type;
}

void DefinitionRecorder::Column(uint32_t node, sdb::catalog::Oid column,
                                uint32_t fields) {
  auto& answer = _answers[node];
  answer.column = column;
  answer.fields = fields;
}

void DefinitionRecorder::Field(uint32_t node, uint32_t parts_after,
                               sdb::catalog::Oid column) {
  auto& fields = _answers[node].row_fields;
  if (absl::c_none_of(fields, [&](const RowField& known) {
        return known.parts_after == parts_after;
      })) {
    fields.emplace_back(parts_after, column);
  }
}

void DefinitionRecorder::StarOfValue(uint32_t node, const LogicalType& row,
                                     std::vector<sdb::catalog::Oid> columns) {
  _answers[node].star = {row, std::move(columns)};
}

void DefinitionRecorder::Name(uint32_t node, uint32_t parts_after,
                              Identifier name) {
  auto& names = _answers[node].names;
  const auto known = absl::c_find_if(names, [&](const PartName& other) {
    return other.parts_after == parts_after;
  });
  if (known == names.end()) {
    names.emplace_back(parts_after, std::move(name));
  } else {
    known->name = std::move(name);
  }
}

void DefinitionRecorder::JoinColumns(uint32_t node,
                                     std::vector<Identifier> columns) {
  _answers[node].join_columns = std::move(columns);
}

void DefinitionRecorder::Parts(uint32_t node,
                               std::vector<sdb::catalog::Oid> parts) {
  _answers[node].parts = std::move(parts);
}

void DefinitionRecorder::InsertColumns(uint32_t node,
                                       std::vector<Identifier> columns) {
  _answers[node].insert_columns = std::move(columns);
}

void DefinitionRecorder::MergeColumns(
  uint32_t node, std::vector<Identifier> columns,
  std::vector<std::unique_ptr<ParsedExpression>> values) {
  InsertColumns(node, std::move(columns));
  Arguments(node, std::move(values));
}

void DefinitionRecorder::NameInList(uint32_t node,
                                    const QualifiedColumnName& written,
                                    const QualifiedColumnName& found) {
  auto& listed = _answers[node].listed;
  if (written != found &&
      absl::c_none_of(listed, [&](const SpelledColumn& known) {
        return known.written == written;
      })) {
    listed.emplace_back(written, found);
  }
}

void DefinitionRecorder::WriteName(uint32_t node, Identifier& name) const {
  const auto& listed = _answers[node].listed;
  const auto known = absl::c_find_if(listed, [&](const SpelledColumn& other) {
    return other.written.column == name;
  });
  if (known != listed.end()) {
    name = known->found.column;
  }
}

void DefinitionRecorder::WriteNames(uint32_t node,
                                    std::vector<Identifier>& columns) const {
  for (auto& column : columns) {
    WriteName(node, column);
  }
}

void DefinitionRecorder::WriteLabels(
  uint32_t node, std::vector<GraphElementPattern>& elements) const {
  for (auto& element : elements) {
    if (element.labels) {
      element.labels->VisitNames(
        [&](Identifier& label) { WriteName(node, label); });
    }
    WriteLabels(node, element.path);
  }
}

uint32_t DefinitionRecorder::DotCall(uint32_t node) {
  if (node == 0) {
    return 0;
  }
  if (_answers[node].dot_call == 0) {
    const auto column = NextNode();
    _answers[node].dot_call = column;
  }
  return _answers[node].dot_call;
}

void DefinitionRecorder::Arguments(
  uint32_t node, std::vector<std::unique_ptr<ParsedExpression>> arguments) {
  _answers[node].arguments = std::move(arguments);
}

void DefinitionRecorder::Replace(uint32_t node,
                                 std::unique_ptr<ParsedExpression> columns) {
  _answers[node].columns = std::move(columns);
}

void DefinitionRecorder::Replace(uint32_t node,
                                 std::unique_ptr<TableRef> relation) {
  _answers[node].relation = std::move(relation);
}

void DefinitionRecorder::EnumValues(uint32_t node, size_t pivot,
                                    std::vector<PivotColumnEntry> entries) {
  _answers[node].enum_values.emplace_back(pivot, std::move(entries));
}

void DefinitionRecorder::Order(uint32_t node, SortOrder order) {
  _answers[node].order = order;
}

void DefinitionRecorder::SameAs(const ParsedExpression& item,
                                const ParsedExpression& used) {
  const auto items = NodesOf(item);
  const auto others = NodesOf(used);
  SDB_ASSERT(items.size() == others.size());
  for (size_t i = 0; i < items.size(); ++i) {
    if (items[i] != others[i] && items[i] != 0 && others[i] != 0) {
      _same.emplace_back(items[i], others[i]);
    }
  }
}

SeenRelation DefinitionRecorder::SeenOf(uint32_t node) const {
  const auto& answer = _answers[node];
  SeenRelation seen{
    .place = answer.seen.place,
    .schema = answer.seen.schema,
    .name = answer.seen.name,
    .complete = answer.seen.complete,
  };
  for (size_t i = 0; i < answer.read.size(); ++i) {
    if (answer.read[i]) {
      auto& column = seen.columns.emplace_back(answer.seen.columns[i]);
      column.type = WithoutRemoteName(column.type);
    }
  }
  absl::c_copy(answer.virtual_columns, std::back_inserter(seen.columns));
  return seen;
}

void DefinitionRecorder::Share() {
  bool learned = true;
  const auto take = [&](Answer& to, const Answer& from) {
    if (!to.reference && !to.in_tree && (from.reference || from.in_tree)) {
      to.reference = from.reference;
      to.builtin_schema = from.builtin_schema;
      to.in_tree = from.in_tree;
      to.seen = from.seen;
      to.read = from.read;
      to.virtual_columns = from.virtual_columns;
      learned = true;
    }
    if (to.column == 0 && from.column != 0) {
      to.column = from.column;
      to.fields = from.fields;
      learned = true;
    }
    if (to.row_fields.empty() && !from.row_fields.empty()) {
      to.row_fields = from.row_fields;
      learned = true;
    }
    if (!to.order && from.order) {
      to.order = from.order;
      learned = true;
    }
  };
  while (std::exchange(learned, false)) {
    for (const auto& [item, used] : _same) {
      take(_answers[item], _answers[used]);
      take(_answers[used], _answers[item]);
    }
  }
}

void DefinitionRecorder::TakeColumnsOfRow(
  std::unique_ptr<ParsedExpression>& tree) const {
  ParsedExpressionIterator::EnumerateChildren(
    *tree,
    [&](std::unique_ptr<ParsedExpression>& child) { TakeColumnsOfRow(child); });
  if (_rows_of == 0 ||
      tree->GetExpressionType() != ExpressionType::STRUCT_EXTRACT) {
    return;
  }
  const auto& children = downCast<OperatorExpression>(*tree).GetChildren();
  const auto& field = *children[1];
  if (_answers[children[0]->node].column != _rows_of ||
      _answers[field.node].column == 0) {
    return;
  }
  auto column = std::make_unique<ColumnRefExpression>(
    Identifier{downCast<ConstantExpression>(field).GetLiteral().text});
  column->node = field.node;
  column->SetAlias(tree->GetAlias());
  tree = std::move(column);
}

void DefinitionRecorder::WriteOrders(std::vector<OrderByNode>& orders) {
  for (auto& order : orders) {
    if (const auto& sort = _answers[order.expression->node].order) {
      order.type = sort->type;
      order.null_order = sort->nulls;
    }
  }
}

void DefinitionRecorder::WriteFields(
  std::unique_ptr<ParsedExpression>& node) const {
  const auto& known = _answers[node->node].row_fields;
  if (known.empty() ||
      node->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
    return;
  }
  auto& column = downCast<ColumnRefExpression>(*node);
  auto& parts = column.ColumnNamesMutable();
  uint32_t count = 0;
  for (const auto& field : known) {
    count = std::max(count, field.parts_after + 1);
  }
  const std::vector<Identifier> fields{parts.end() - count, parts.end()};
  parts.resize(parts.size() - count);
  if (column.column != 0) {
    column.fields -= count;
  }
  auto alias = column.GetAlias();
  column.ClearAlias();
  for (const auto& name : fields) {
    --count;
    const auto field = absl::c_find_if(
      known, [&](const RowField& other) { return other.parts_after == count; });
    node = StructField(std::move(node), name,
                       field == known.end() ? 0 : field->column);
  }
  node->SetAlias(std::move(alias));
}

void DefinitionRecorder::WriteStar(
  const ParsedExpression& output,
  std::vector<std::unique_ptr<ParsedExpression>>& written) const {
  const auto* star = output.GetExpressionClass() == ExpressionClass::STAR
                       ? &downCast<StarExpression>(output)
                       : nullptr;
  const auto value = [&] -> std::unique_ptr<ParsedExpression> {
    if (!star) {
      const auto& call = downCast<FunctionExpression>(output);
      return call.GetArguments().front().GetExpression().Copy();
    }
    return star->Expression()
             ? star->Expression()->Copy()
             : std::make_unique<ColumnRefExpression>(star->RelationName());
  }();
  const auto& [row, columns] = _answers[output.node].star;
  const auto& fields = StructType::GetChildTypes(row);
  for (size_t i = 0; i != fields.size(); ++i) {
    auto name = fields[i].first;
    const QualifiedColumnName listed{name};
    if (star && star->ExcludeList().contains(listed)) {
      continue;
    }
    auto column =
      StructField(value->Copy(), name, columns.empty() ? 0 : columns[i]);
    if (star) {
      if (const auto it = star->ReplaceList().find(name);
          it != star->ReplaceList().end()) {
        column = it->second->Copy();
      }
      if (const auto it = star->RenameList().find(listed);
          it != star->RenameList().end()) {
        name = it->second;
      }
    }
    column->SetAlias(std::move(name));
    written.push_back(std::move(column));
  }
}

void DefinitionRecorder::WriteStars(
  std::vector<std::unique_ptr<ParsedExpression>>& outputs) const {
  const auto is_star = [&](const auto& output) {
    return _answers[output->node].star.row.id() != LogicalTypeId::INVALID;
  };
  if (absl::c_none_of(outputs, is_star)) {
    return;
  }
  std::vector<std::unique_ptr<ParsedExpression>> written;
  written.reserve(outputs.size());
  for (auto& output : outputs) {
    if (is_star(output)) {
      WriteStar(*output, written);
    } else {
      written.push_back(std::move(output));
    }
  }
  outputs = std::move(written);
}

template<typename Node>
void DefinitionRecorder::TakeReference(Node& node, Answer& answer) {
  node.reference = std::move(answer.reference);
  if (node.reference.builtin != sdb::catalog::Kind::None) {
    auto name = node.GetQualifiedName().name;
    node.SetQualifiedName(
      QualifiedName{Identifier{answer.builtin_schema}, std::move(name)});
  }
}

void DefinitionRecorder::WriteNode(ParsedExpression& node) {
  if (node.node == 0) {
    return;
  }
  auto& answer = _answers[node.node];
  switch (node.GetExpressionClass()) {
    case ExpressionClass::FUNCTION: {
      auto& function = downCast<FunctionExpression>(node);
      if (answer.dot_call != 0) {
        auto column = QualifierOf(function, answer.dot_call);
        WriteNode(*column);
        TakeQualifier(function, std::move(column));
      }
      if (answer.reference) {
        TakeReference(function, answer);
      } else if (!function.reference && !answer.in_tree &&
                 !ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
        ThrowUnknown(function.FunctionName());
      }
      absl::c_move(answer.arguments,
                   std::back_inserter(function.GetArgumentsMutable()));
      if (auto& order_bys = function.OrderByMutable()) {
        WriteOrders(order_bys->orders);
      }
      break;
    }
    case ExpressionClass::WINDOW: {
      auto& window = downCast<WindowExpression>(node);
      if (answer.reference) {
        TakeReference(window, answer);
      } else if (!window.reference) {
        ThrowUnknown(window.FunctionName());
      }
      WriteOrders(window.OrderByMutable());
      WriteOrders(window.ArgOrdersMutable());
      break;
    }
    case ExpressionClass::TYPE: {
      auto& type = downCast<TypeExpression>(node);
      if (answer.reference) {
        TakeReference(type, answer);
      } else if (!type.reference &&
                 type.GetBoundType().id() == LogicalTypeId::INVALID) {
        ThrowUnknown(type.GetTypeName());
      }
      break;
    }
    case ExpressionClass::CONSTANT: {
      auto& literal = downCast<ConstantExpression>(node).GetLiteralMutable();
      for (const auto& [_, name] : answer.names) {
        literal.text = name.GetIdentifierName();
      }
      literal.named_oid = answer.row_fields.empty()
                            ? answer.reference.oid
                            : answer.row_fields.front().column;
      literal.named_builtin = answer.reference.builtin;
      if (!answer.builtin_schema.empty()) {
        const auto name = QualifiedName::TryParse(
          std::string_view{literal.text}.substr(0, EndOfName(literal.text)));
        if (name && !name->IsQualified()) {
          literal.text = absl::StrCat(answer.builtin_schema, ".", literal.text);
        }
      }
      break;
    }
    case ExpressionClass::COLUMN_REF: {
      auto& column = downCast<ColumnRefExpression>(node);
      if (answer.column != 0 || !IsKeyword(column)) {
        column.column = answer.column;
      }
      column.fields = answer.fields;
      for (const auto& [parts_after, name] : answer.names) {
        auto& parts = column.ColumnNamesMutable();
        SDB_ASSERT(parts_after < parts.size());
        const auto part = parts.size() - 1 - parts_after;
        parts[part] = name;
      }
      if (_rows_of != 0 && column.column != 0) {
        column.DropParts(column.ColumnPart());
      }
      break;
    }
    case ExpressionClass::STAR: {
      auto& star = downCast<StarExpression>(node);
      for (const auto& [_, name] : answer.names) {
        star.RelationNameMutable() = name;
      }
      star.SetNamesInLists(answer.listed);
      if (answer.columns) {
        star.ExpressionMutable() = std::move(answer.columns);
      }
      break;
    }
    default:
      break;
  }
}

void DefinitionRecorder::WriteNode(std::unique_ptr<TableRef>& node) {
  const auto number = node->node;
  if (number == 0) {
    return;
  }
  if (auto relation = std::move(_answers[number].relation)) {
    node = std::move(relation);
    if (node->type == TableReferenceType::SUBQUERY) {
      WriteInto(*downCast<SubqueryRef>(*node).subquery->node);
      return;
    }
  }
  auto& answer = _answers[number];
  switch (node->type) {
    case TableReferenceType::BASE_TABLE: {
      auto& table = downCast<BaseTableRef>(*node);
      if (!answer.reference && !answer.in_tree) {
        ThrowUnknown(table.Table());
      }
      for (auto& part : answer.names) {
        table.GetQualifiedNameMutable().name = std::move(part.name);
      }
      table.seen = SeenOf(answer.rows_of != 0 ? answer.rows_of : number);
      table.reference = std::move(answer.reference);
      break;
    }
    case TableReferenceType::TABLE_FUNCTION:
      downCast<TableFunctionRef>(*node).seen = SeenOf(number);
      break;
    case TableReferenceType::FILE:
      ThrowUnknown(downCast<FileRef>(*node).path);
    case TableReferenceType::GRAPH_TABLE: {
      auto& graph = downCast<GraphTableRef>(*node);
      SDB_ASSERT(answer.reference);
      graph.graph_name = {Identifier{answer.seen.place},
                          Identifier{answer.seen.schema},
                          Identifier{answer.seen.name}};
      graph.reference = std::move(answer.reference);
      graph.parts = std::move(answer.parts);
      for (auto& pattern : graph.path_patterns) {
        WriteLabels(number, pattern.elements);
      }
      for (auto& part : answer.names) {
        graph.rows.paths[part.parts_after] = std::move(part.name);
      }
      break;
    }
    case TableReferenceType::JOIN: {
      if (!answer.join_columns) {
        break;
      }
      auto& join = downCast<JoinRef>(*node);
      join.using_columns = std::move(*answer.join_columns);
      if (join.ref_type != JoinRefType::NATURAL) {
        break;
      }
      if (!join.using_columns.empty()) {
        join.ref_type = JoinRefType::REGULAR;
      } else if (join.type == JoinType::INNER) {
        join.ref_type = JoinRefType::CROSS;
      } else {
        join.ref_type = JoinRefType::REGULAR;
        join.condition = ConstantExpression::Boolean(true);
      }
      break;
    }
    case TableReferenceType::PIVOT: {
      auto& ref = downCast<PivotRef>(*node);
      WriteNames(number, ref.groups);
      for (auto& [pivot, entries] : answer.enum_values) {
        auto& column = ref.pivots[pivot];
        column.entries = std::move(entries);
        column.pivot_enum.clear();
      }
      break;
    }
    case TableReferenceType::MATCH_RECOGNIZE:
      WriteOrders(
        downCast<MatchRecognizeRef>(*node).config->order_by_expressions);
      break;
    default:
      break;
  }
}

void DefinitionRecorder::WriteNode(QueryNode& node) {
  if (auto* outputs = OutputsOf(node)) {
    WriteStars(*outputs);
  }
  for (auto& modifier : node.modifiers) {
    if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
      WriteOrders(downCast<OrderModifier>(*modifier).orders);
    }
  }
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE: {
      auto& insert = downCast<InsertQueryNode>(node);
      if (insert.node == 0) {
        return;
      }
      auto& answer = _answers[insert.node];
      if (!answer.reference) {
        ThrowUnknown(insert.qualified_name.name);
      }
      insert.seen = SeenOf(insert.node);
      insert.reference = std::move(answer.reference);
      if (answer.insert_columns) {
        insert.columns = std::move(*answer.insert_columns);
        insert.column_order = InsertColumnOrder::INSERT_BY_POSITION;
      } else {
        WriteNames(insert.node, insert.columns);
      }
      if (auto& conflict = insert.on_conflict_info;
          conflict && conflict->set_info) {
        WriteNames(insert.node, conflict->set_info->columns);
      }
      break;
    }
    case QueryNodeType::UPDATE_QUERY_NODE: {
      auto& update = downCast<UpdateQueryNode>(node);
      WriteNames(update.table->node, update.set_info->columns);
      break;
    }
    case QueryNodeType::MERGE_QUERY_NODE: {
      auto& merge = downCast<MergeQueryNode>(node);
      const auto& answer = _answers[merge.target->node];
      for (auto& [_, actions] : merge.actions) {
        for (auto& action : actions) {
          if (answer.insert_columns &&
              action->column_order == InsertColumnOrder::INSERT_BY_NAME) {
            ListColumns(*action, *answer.insert_columns, answer.arguments);
            continue;
          }
          WriteNames(merge.target->node, action->insert_columns);
          if (action->update_info) {
            WriteNames(merge.target->node, action->update_info->columns);
          }
        }
      }
      break;
    }
    default:
      break;
  }
}

template<typename Tree>
void DefinitionRecorder::WriteInto(Tree& tree) {
  const auto expression = [&](ParsedExpression& node) { WriteNode(node); };
  const auto relation = [&](std::unique_ptr<TableRef>& node) {
    WriteNode(node);
  };
  const auto query = [&](QueryNode& node) { WriteNode(node); };
  const auto enter = [&](std::unique_ptr<TableRef>& node) {
    if (node->type == TableReferenceType::TABLE_FUNCTION) {
      const auto& call = downCast<TableFunctionRef>(*node);
      if (_answers[call.function->node].reference.builtin ==
          sdb::catalog::Kind::GraphFunction) {
        node = GraphTableRef::OfCall(call);
      }
    } else if (node->type == TableReferenceType::GRAPH_TABLE) {
      auto& columns = _answers[node->node].arguments;
      if (!columns.empty()) {
        downCast<GraphTableRef>(*node).columns = std::move(columns);
      }
    }
  };
  const auto fields = [&](std::unique_ptr<ParsedExpression>& node) {
    WriteFields(node);
  };
  VisitTree(tree,
            ReplacingTreeVisitor{{expression, relation, query}, enter, fields});
}

void DefinitionRecorder::Write(ParsedExpression& tree) {
  Share();
  WriteInto(tree);
  Forget(tree);
}

void DefinitionRecorder::Write(QueryNode& tree) {
  Share();
  WriteInto(tree);
  Forget(tree);
}

void ForgetText(ParsedExpression& tree) { Forget(tree); }

void ForgetText(QueryNode& tree) { Forget(tree); }

}  // namespace duckdb
