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

#include "server/remote/sql/statement.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/relation.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/info/alter.hpp"
#include "server/parser/info/alter_table.hpp"
#include "server/parser/info/create_index.hpp"
#include "server/parser/info/create_schema.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/info/create_type.hpp"
#include "server/parser/info/create_view.hpp"
#include "server/parser/info/drop.hpp"
#include "server/parser/statement/alter.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/drop.hpp"
#include "server/parser/statement/truncate.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/remote/sql/writer.hpp"

namespace sdb::remote {
namespace {

using catalog::Kind;
using duckdb::ObjectType;
using ConstraintType = catalog::Constraint::Type;
using Content = catalog::Column::Content;

[[noreturn]] void ThrowElsewhere(const catalog::Object& server,
                                 const duckdb::QualifiedName& name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("cannot use \"", absl::StrJoin(name.Parts(), "."),
            "\" on server \"", server.header.name, "\""),
    ERR_DETAIL("A statement for a server can only use what is on it."));
}

void Localize(const catalog::Object& server, duckdb::QualifiedName& name) {
  if (name.temporary ||
      (!name.place.empty() && name.place != server.header.name)) {
    ThrowElsewhere(server, name);
  }
  name.place = {};
}

void LocalizeRelation(const catalog::RemoteCall& call,
                      duckdb::QualifiedName& name) {
  Localize(call.server, name);
  if (!name.schema.empty()) {
    return;
  }
  const auto found =
    catalog::SessionLookup(call.session).FindRelation({.name = name});
  if (!found) {
    return;
  }
  if (const auto* remote = std::get_if<catalog::RemoteRelation>(&*found);
      remote && remote->server == &call.server) {
    name.schema = duckdb::Identifier{*(remote->object->path.rbegin() + 1)};
  } else if (!std::holds_alternative<catalog::SystemRelation>(*found)) {
    ThrowElsewhere(call.server, name);
  }
}

template<typename Tree>
duckdb::identifier_set_t CtesOf(const Tree& tree) {
  duckdb::identifier_set_t names;
  catalog::VisitTree(tree, {
                             .expression = [](const auto&) {},
                             .relation = [](const auto&) {},
                             .query =
                               [&](const duckdb::QueryNode& node) {
                                 for (const auto& cte : node.cte_map.map) {
                                   names.insert(cte.first);
                                 }
                               },
                           });
  return names;
}

class Localizer final {
 public:
  Localizer(const catalog::RemoteCall& call, Escape escape, bool of_table,
            std::string_view integer_division) noexcept
    : _call{call},
      _escape{escape},
      _of_table{of_table},
      _integer_division{integer_division} {}

  template<typename Tree>
  std::string Text(const Tree& tree) const {
    const auto ctes = CtesOf(tree);
    const auto copy = tree.Copy();
    catalog::VisitTree(
      *copy,
      {
        .expression =
          [&](duckdb::ParsedExpression& node) { LocalizeNode(node); },
        .relation =
          [&](std::unique_ptr<duckdb::TableRef>& relation) {
            if (relation->type != duckdb::TableReferenceType::BASE_TABLE) {
              return;
            }
            auto& name = irs::utils::downCast<duckdb::BaseTableRef>(*relation)
                           .GetQualifiedNameMutable();
            if (!name.schema.empty() || !ctes.contains(name.name)) {
              LocalizeRelation(_call, name);
            }
          },
        .query = [](duckdb::QueryNode&) {},
      });
    return copy->ToString();
  }

 private:
  template<typename Function>
  void LocalizeCall(Function& function) const {
    auto& name = function.GetQualifiedNameMutable();
    Localize(_call.server, name);
    auto& arguments = function.GetArgumentsMutable();
    if (arguments.empty() &&
        (name.name == "count_star" || name.name == "count")) {
      name.name = duckdb::Identifier{"count"};
      arguments.emplace_back(std::make_unique<duckdb::StarExpression>());
    }
  }

  void LocalizeNode(duckdb::ParsedExpression& node) const {
    switch (node.GetExpressionClass()) {
      case duckdb::ExpressionClass::FUNCTION: {
        auto& function = irs::utils::downCast<duckdb::FunctionExpression>(node);
        LocalizeCall(function);
        if (function.IsOperator() && function.FunctionName() == "//") {
          if (_integer_division.empty()) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
              ERR_MSG("cannot use \"/\" on server \"", _call.server.header.name,
                      "\""),
              ERR_DETAIL("It has no operator that drops the remainder of a "
                         "division of integers."),
              ERR_HINT("Call one of its functions, such as \"intDiv\" or "
                       "divide."));
          }
          function.SetFunctionName(duckdb::Identifier{_integer_division});
        }
        return;
      }
      case duckdb::ExpressionClass::WINDOW:
        LocalizeCall(irs::utils::downCast<duckdb::WindowExpression>(node));
        return;
      case duckdb::ExpressionClass::TYPE:
        Localize(_call.server,
                 irs::utils::downCast<duckdb::TypeExpression>(node)
                   .GetQualifiedNameMutable());
        return;
      case duckdb::ExpressionClass::COLUMN_REF:
        if (auto& names =
              irs::utils::downCast<duckdb::ColumnRefExpression>(node)
                .ColumnNamesMutable();
            _of_table && names.size() > 1) {
          names.erase(names.begin(), names.end() - 1);
        }
        return;
      case duckdb::ExpressionClass::CONSTANT:
        if (auto& literal =
              irs::utils::downCast<duckdb::ConstantExpression>(node)
                .GetLiteralMutable();
            literal.kind == duckdb::LiteralKind::STRING &&
            _escape == Escape::Backslash) {
          absl::StrReplaceAll({{"\\", "\\\\"}}, &literal.text);
        }
        return;
      default:
        return;
    }
  }

  const catalog::RemoteCall& _call;
  const Escape _escape;
  const bool _of_table;
  const std::string_view _integer_division;
};

bool IsConstant(const duckdb::ParsedExpression& expression) {
  bool constant = true;
  catalog::VisitTree(
    expression,
    {
      .expression =
        [&](const duckdb::ParsedExpression& node) {
          switch (node.GetExpressionClass()) {
            case duckdb::ExpressionClass::CASE:
            case duckdb::ExpressionClass::CAST:
            case duckdb::ExpressionClass::COMPARISON:
            case duckdb::ExpressionClass::CONJUNCTION:
            case duckdb::ExpressionClass::CONSTANT:
            case duckdb::ExpressionClass::OPERATOR:
            case duckdb::ExpressionClass::TYPE:
              return;
            case duckdb::ExpressionClass::FUNCTION:
              constant &= irs::utils::downCast<duckdb::FunctionExpression>(node)
                            .IsOperator();
              return;
            default:
              constant = false;
          }
        },
      .relation = [](const duckdb::TableRef&) {},
      .query = [](const duckdb::QueryNode&) {},
    });
  return constant;
}

bool ForbidsNull(const duckdb::ParsedConstraint& constraint) noexcept {
  return constraint.type == ConstraintType::NotNull ||
         constraint.type == ConstraintType::Primary;
}

std::string_view SerialName(const duckdb::LogicalType& type) noexcept {
  switch (type.id()) {
    case duckdb::LogicalTypeId::SMALLINT:
      return "smallserial";
    case duckdb::LogicalTypeId::BIGINT:
      return "bigserial";
    default:
      return "serial";
  }
}

class StatementWriter final {
 public:
  StatementWriter(const SqlDialect& dialect, const catalog::RemoteCall& call,
                  const catalog::RemotePath& target) noexcept
    : _dialect{dialect},
      _syntax{dialect.syntax},
      _call{call},
      _target{target} {}

  std::string Text(const duckdb::SQLStatement& statement) {
    switch (statement.type) {
      case duckdb::StatementType::CREATE_STATEMENT:
        Create(*irs::utils::downCast<duckdb::CreateStatement>(statement).info);
        break;
      case duckdb::StatementType::ALTER_STATEMENT:
        Alter(*irs::utils::downCast<duckdb::AlterStatement>(statement).info);
        break;
      case duckdb::StatementType::DROP_STATEMENT: {
        const auto& drop =
          irs::utils::downCast<duckdb::DropStatement>(statement).info;
        Add("DROP ", Noun(drop.type), drop.if_exists ? " IF EXISTS " : " ");
        Path(_target);
        Add(drop.cascade && _syntax.cascades ? " CASCADE" : "");
        break;
      }
      case duckdb::StatementType::TRUNCATE_STATEMENT: {
        const auto& truncate =
          irs::utils::downCast<duckdb::TruncateStatement>(statement);
        Add("TRUNCATE TABLE ");
        Path(_target);
        Add(truncate.restart_identity && _syntax.serials ? " RESTART IDENTITY"
                                                         : "",
            truncate.cascade && _syntax.cascades ? " CASCADE" : "");
        break;
      }
      default:
        Refuse("run this statement");
    }
    return std::move(_out);
  }

 private:
  using Info = duckdb::AlterTableInfo;

  struct Abilities {
    bool replace = false;
    bool look = true;
  };

  [[noreturn]] void Refuse(std::string_view what) const {
    catalog::ThrowRemoteCannot(_call.server, what);
  }

  void Require(bool can, std::string_view what) const {
    if (!can) {
      Refuse(what);
    }
  }

  void Add(const auto&... parts) { absl::StrAppend(&_out, parts...); }

  void Name(std::string_view name) { AppendName(_dialect, _out, name); }

  void Path(const catalog::RemotePath& path) {
    AppendPath(_dialect, _out, path);
  }

  void Relation(duckdb::QualifiedName name) {
    LocalizeRelation(_call, name);
    if (!name.schema.empty()) {
      Name(name.schema);
      Add(".");
    }
    Name(name.name);
  }

  void Expression(const duckdb::ParsedExpression& expression) {
    Add(Localizer{_call, _dialect.escape, true, _syntax.integer_division}.Text(
      expression));
  }

  void Value(const duckdb::ParsedExpression& expression,
             const duckdb::LogicalType& type) {
    if (!_syntax.literal || !IsConstant(expression)) {
      Expression(expression);
      return;
    }
    const auto binder = duckdb::Binder::CreateBinder(_call.session);
    Add(_syntax.literal(duckdb::EvaluateOption(*binder, expression, "DEFAULT")
                          .DefaultCastAs(type)));
  }

  void List(const auto& items, auto&& write) {
    std::string_view separator;
    for (const auto& item : items) {
      Add(std::exchange(separator, ", "));
      write(item);
    }
  }

  void Clause(std::string_view before, const auto& items, auto&& write) {
    if (!items.empty()) {
      Add(before, "(");
      List(items, write);
      Add(")");
    }
  }

  void Names(std::string_view before,
             std::span<const duckdb::Identifier> names) {
    Clause(before, names, [&](const auto& name) { Name(name); });
  }

  std::string_view Noun(ObjectType type) const {
    switch (type) {
      case ObjectType::Table:
        return "TABLE";
      case ObjectType::View:
        return "VIEW";
      case ObjectType::Schema:
        return _syntax.schema;
      case ObjectType::Index:
        Require(_syntax.indexes, "change indexes");
        return "INDEX";
      case ObjectType::Type:
        Require(_syntax.types, "change types");
        return "TYPE";
      case ObjectType::Domain:
        Require(_syntax.types, "change domains");
        return "DOMAIN";
      default:
        Refuse("change objects of this kind");
    }
  }

  bool Skips(const duckdb::CreateInfo& info, catalog::NameSet set) const {
    if (info.on_conflict != duckdb::OnCreateConflict::IGNORE_ON_CONFLICT ||
        !catalog::DescribeRemote(_call.session, _call.server, _target, nullptr,
                                 set)) {
      return false;
    }
    catalog::SkipOrThrow(_call.session, true,
                         catalog::NameExists(set, _target.back()));
    return true;
  }

  void Head(const duckdb::CreateInfo& info, ObjectType type, Abilities can) {
    const auto noun = Noun(type);
    const bool replace =
      info.on_conflict == duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
    if (replace && !can.replace) {
      Add("DROP ", noun, " IF EXISTS ");
      Path(_target);
      Add(";\n");
    }
    Add("CREATE ", replace && can.replace ? "OR REPLACE " : "", noun,
        info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT &&
            can.look
          ? " IF NOT EXISTS "
          : " ");
    Path(_target);
  }

  void Create(const duckdb::CreateInfo& info) {
    switch (info.kind) {
      case Kind::Schema: {
        const auto& schema =
          irs::utils::downCast<duckdb::CreateSchemaInfo>(info);
        Require(schema.owner.empty() && schema.options.empty(),
                "create a schema with options");
        Require(
          info.on_conflict != duckdb::OnCreateConflict::REPLACE_ON_CONFLICT ||
            _syntax.cascades,
          "replace a schema");
        Head(info, ObjectType::Schema, {});
        return;
      }
      case Kind::Table:
        Head(info, ObjectType::Table, {.replace = _syntax.replaces_tables});
        Table(irs::utils::downCast<duckdb::CreateTableInfo>(info));
        return;
      case Kind::View:
        if (_syntax.conditional_views ||
            !Skips(info, catalog::NameSet::Relations)) {
          View(irs::utils::downCast<duckdb::CreateViewInfo>(info));
        }
        return;
      case Kind::Index:
        Index(irs::utils::downCast<duckdb::CreateIndexInfo>(info));
        return;
      case Kind::Type:
        if (!Skips(info, catalog::NameSet::Types)) {
          Type(irs::utils::downCast<duckdb::CreateTypeInfo>(info));
        }
        return;
      default:
        Refuse("create objects of this kind");
    }
  }

  void Column(const duckdb::ParsedColumn& column,
              std::span<const duckdb::ParsedConstraint> constraints) {
    const auto of_column = [&](const auto& constraint) {
      return absl::c_linear_search(constraint.columns, column.name);
    };
    const auto named =
      absl::c_find_if(constraints, [&](const auto& constraint) {
        return _syntax.constraints && !constraint.name.empty() &&
               constraint.type == ConstraintType::NotNull &&
               of_column(constraint);
      });
    const bool is_named = named != constraints.end();
    const bool nullable =
      is_named || absl::c_none_of(constraints, [&](const auto& constraint) {
        return ForbidsNull(constraint) && of_column(constraint);
      });
    Name(column.name);
    if (column.serial) {
      Require(_syntax.serials, "create sequences");
      Add(" ", SerialName(column.type));
      return;
    }
    Add(" ", _dialect.type_name(column.type, nullable));
    if (is_named) {
      Add(" CONSTRAINT ");
      Name(named->name);
      Add(" NOT NULL");
    }
    if (column.identity) {
      Require(_syntax.serials, "create sequences");
      Add(" ", column.identity->ToString());
      return;
    }
    const auto around = [&](std::string_view before, std::string_view after) {
      Add(before);
      Value(*column.value, column.type);
      Add(after);
    };
    switch (column.content) {
      case Content::Plain:
        return;
      case Content::Default:
        around(" DEFAULT ", "");
        return;
      case Content::Stored:
        around(_syntax.stored, _syntax.stored_end);
        return;
      case Content::Virtual:
        around(_syntax.computed, _syntax.computed_end);
        return;
    }
  }

  void Constraint(const duckdb::ParsedConstraint& constraint) {
    Require(_syntax.constraints || constraint.type == ConstraintType::Check,
            "create this constraint");
    if (!constraint.name.empty()) {
      Add("CONSTRAINT ");
      Name(constraint.name);
      Add(" ");
    } else if (!_syntax.constraints) {
      Add("CONSTRAINT ");
      Name(absl::StrCat(_target.back(), "_check", ++_unnamed));
      Add(" ");
    }
    switch (constraint.type) {
      case ConstraintType::NotNull:
        Add("NOT NULL ");
        List(constraint.columns, [&](const auto& name) { Name(name); });
        break;
      case ConstraintType::Check:
        Add("CHECK (");
        Expression(*constraint.check);
        Add(")");
        break;
      case ConstraintType::Unique:
        Names("UNIQUE ", constraint.columns);
        break;
      case ConstraintType::Primary:
        Names("PRIMARY KEY ", constraint.columns);
        break;
      case ConstraintType::Foreign:
        Names("FOREIGN KEY ", constraint.columns);
        Add(" REFERENCES ");
        Relation(constraint.referenced_table);
        Names(" ", constraint.referenced_columns);
        break;
    }
    Add(AttributesOf(constraint.check_mode),
        constraint.validated ? "" : " NOT VALID");
  }

  void Table(const duckdb::CreateTableInfo& table) {
    const bool has_engine = !_syntax.engine.empty();
    Require(table.options.empty() && table.tablespace.empty(),
            "create a table with options");
    Require(has_engine || (table.sort.empty() && table.partition.empty()),
            "sort or partition a table");
    const duckdb::ParsedConstraint* key = nullptr;
    std::string_view separator = " (";
    for (const auto& column : table.columns) {
      Add(std::exchange(separator, ", "));
      Column(column, table.constraints);
    }
    for (const auto& constraint : table.constraints) {
      if (constraint.type == ConstraintType::NotNull) {
        continue;
      }
      if (has_engine && constraint.type == ConstraintType::Primary) {
        key = &constraint;
        continue;
      }
      Add(std::exchange(separator, ", "));
      Constraint(constraint);
    }
    Add(separator == " (" ? " ()" : ")");
    if (has_engine) {
      Engine(table, key);
    }
  }

  void Engine(const duckdb::CreateTableInfo& table,
              const duckdb::ParsedConstraint* key) {
    Add(_syntax.engine);
    Clause(" PARTITION BY ", table.partition,
           [&](const auto& part) { Expression(*part); });
    if (!table.sort.empty()) {
      if (key) {
        Names(" PRIMARY KEY ", key->columns);
      }
      Clause(" ORDER BY ", table.sort,
             [&](const duckdb::ParsedSortKey& sorted) {
               Require(sorted.order != duckdb::OrderType::DESCENDING,
                       "sort a table in descending order");
               Expression(*sorted.expression);
             });
    } else if (key) {
      Names(" ORDER BY ", key->columns);
    } else {
      Add(" ORDER BY tuple()");
    }
  }

  void View(const duckdb::CreateViewInfo& view) {
    Require(!view.secure, "create a secure view");
    Head(view, ObjectType::View,
         {.replace = true, .look = _syntax.conditional_views});
    Names(" ", view.columns);
    Add(view.security_invoker ? _syntax.security_invoker : "", " AS ",
        Localizer{_call, _dialect.escape, false, _syntax.integer_division}.Text(
          *view.query));
  }

  void Key(const duckdb::ParsedIndexKey& key) {
    Require(!key.opclass && !key.options,
            "create an index with operator classes");
    const bool column = key.expression->GetExpressionClass() ==
                        duckdb::ExpressionClass::COLUMN_REF;
    Add(column ? "" : "(");
    Expression(*key.expression);
    Add(column ? "" : ")",
        key.order == duckdb::OrderType::DESCENDING ? " DESC" : "",
        key.nulls == duckdb::OrderByNullType::ORDER_DEFAULT ? ""
        : key.nulls == duckdb::OrderByNullType::NULLS_FIRST ? " NULLS FIRST"
                                                            : " NULLS LAST");
  }

  void Index(const duckdb::CreateIndexInfo& index) {
    Require(_syntax.indexes, "create indexes");
    Require(index.options.empty() && index.tablespace.empty(),
            "create an index with options");
    if (index.on_conflict == duckdb::OnCreateConflict::REPLACE_ON_CONFLICT) {
      Add("DROP INDEX IF EXISTS ");
      Path(_target);
      Add(";\n");
    }
    Add("CREATE ", index.unique ? "UNIQUE " : "", "INDEX ",
        index.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT
          ? "IF NOT EXISTS "
          : "");
    if (!index.name.empty()) {
      Name(index.name.name);
      Add(" ");
    }
    Add("ON ");
    Relation(index.relation);
    if (!index.method.empty()) {
      Add(" USING ");
      Name(index.method);
    }
    const auto write = [&](const duckdb::ParsedIndexKey& key) { Key(key); };
    Clause(" ", index.keys, write);
    Clause(" INCLUDE ", index.included, write);
    if (index.predicate) {
      Add(" WHERE ");
      Expression(*index.predicate);
    }
  }

  void Type(const duckdb::CreateTypeInfo& type) {
    if (type.domain) {
      Head(type, ObjectType::Domain, {.look = false});
      Add(" AS ", _dialect.type_name(type.type, true));
      if (type.domain->default_value) {
        Add(" DEFAULT ");
        Expression(*type.domain->default_value);
      }
      for (const auto& constraint : type.domain->constraints) {
        Add(" ");
        if (constraint.type == ConstraintType::NotNull) {
          Add("NOT NULL");
        } else {
          Constraint(constraint);
        }
      }
      return;
    }
    Head(type, ObjectType::Type, {.look = false});
    switch (type.type.id()) {
      case duckdb::LogicalTypeId::ENUM: {
        const auto count = duckdb::EnumType::GetSize(type.type);
        Add(" AS ENUM (");
        for (duckdb::idx_t i = 0; i != count; ++i) {
          Add(i == 0 ? "" : ", ");
          AppendText(_dialect, _out,
                     duckdb::EnumType::GetString(type.type, i).AsView());
        }
        Add(")");
        return;
      }
      case duckdb::LogicalTypeId::STRUCT:
        Clause(" AS ", duckdb::StructType::GetChildTypes(type.type),
               [&](const auto& field) {
                 Name(field.first);
                 Add(" ", _dialect.type_name(field.second, true));
               });
        return;
      default:
        Refuse("create a type of this kind");
    }
  }

  void AlterHead(ObjectType type) {
    Add("ALTER ", Noun(type), " ");
    Path(_target);
    Add(" ");
  }

  void RenameTo(ObjectType type, const catalog::RemotePath& path) {
    Add("RENAME ", Noun(type), " ");
    Path(_target);
    Add(" TO ");
    Path(path);
  }

  void Alter(const duckdb::AlterInfo& info) {
    switch (info.type) {
      case duckdb::AlterType::Rename: {
        const auto& rename = irs::utils::downCast<duckdb::RenameInfo>(info);
        if (_syntax.renames_by_path) {
          auto path = _target;
          path.back() = rename.new_name;
          RenameTo(rename.target.type, path);
        } else {
          AlterHead(rename.target.type);
          Add("RENAME TO ");
          Name(rename.new_name);
        }
        return;
      }
      case duckdb::AlterType::SetSchema: {
        const auto& move = irs::utils::downCast<duckdb::SetSchemaInfo>(info);
        if (_syntax.renames_by_path) {
          RenameTo(move.target.type,
                   {move.schema.GetIdentifierName(), _target.back()});
        } else {
          AlterHead(move.target.type);
          Add("SET SCHEMA ");
          Name(move.schema);
        }
        return;
      }
      case duckdb::AlterType::Comment:
        Comment(irs::utils::downCast<duckdb::CommentInfo>(info));
        return;
      case duckdb::AlterType::Table: {
        const auto& table = irs::utils::downCast<Info>(info);
        AlterHead(table.target.type);
        List(table.actions, [&](const auto& action) { Action(action); });
        return;
      }
      default:
        Refuse("change this");
    }
  }

  void Comment(const duckdb::CommentInfo& comment) {
    Require(comment.constraint.empty(), "comment on a constraint");
    const bool column = !comment.column.empty();
    if (_syntax.comments_by_alter) {
      Add("ALTER ",
          comment.target.type == ObjectType::Schema ? _syntax.schema : "TABLE",
          " ");
      Path(_target);
      Add(column ? " COMMENT COLUMN " : " MODIFY COMMENT ");
      if (column) {
        Name(comment.column);
        Add(" ");
      }
      AppendText(_dialect, _out, comment.comment);
      return;
    }
    Add("COMMENT ON ", column ? "COLUMN" : Noun(comment.target.type), " ");
    Path(_target);
    if (column) {
      Add(".");
      Name(comment.column);
    }
    Add(" IS ");
    if (comment.comment.empty()) {
      Add("NULL");
    } else {
      AppendText(_dialect, _out, comment.comment);
    }
  }

  const duckdb::Identifier& ColumnOf(const Info::Path& path) const {
    Require(path.size() == 1, "change a field of a column");
    return path.front();
  }

  const catalog::RemoteColumn& Described(const Info::Path& path) const {
    const auto& name = ColumnOf(path);
    if (const auto& object = catalog::DescribeRemote(
          _call.session, _call.server, _target, nullptr)) {
      const auto column = absl::c_find_if(
        object->columns, [&](const auto& known) { return name == known.name; });
      if (column != object->columns.end()) {
        return *column;
      }
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("column \"", name, "\" of relation \"",
                            _target.back(), "\" does not exist"));
  }

  void ChangeColumn(const Info::Path& path) {
    Add(_syntax.change_column);
    Name(ColumnOf(path));
  }

  void Action(const Info::Action& action) {
    std::visit(
      absl::Overload{
        [&](const Info::AddColumn& add) {
          Require(add.parent.empty(), "add a field to a column");
          Add("ADD COLUMN ", add.if_not_exists ? "IF NOT EXISTS " : "");
          Column(add.column, add.constraints);
          for (const auto& constraint : add.constraints) {
            if (constraint.type != ConstraintType::NotNull) {
              Add(", ADD ");
              Constraint(constraint);
            }
          }
        },
        [&](const Info::DropColumn& drop) {
          Add("DROP COLUMN ", drop.if_exists ? "IF EXISTS " : "");
          Name(ColumnOf(drop.column));
          Add(drop.cascade && _syntax.cascades ? " CASCADE" : "");
        },
        [&](const Info::RenameColumn& rename) {
          Add("RENAME COLUMN ");
          Name(ColumnOf(rename.column));
          Add(" TO ");
          Name(rename.new_name);
        },
        [&](const Info::SetColumnType& set) {
          if (!set.type) {
            Refuse("change a column without a type");
          }
          Require(_syntax.conversions || !set.expression,
                  "change the type of a column with USING");
          const bool nullable =
            _syntax.constraints || !Described(set.column).not_null;
          ChangeColumn(set.column);
          Add(_syntax.set_type, _dialect.type_name(*set.type, nullable));
          if (set.expression) {
            Add(" USING ");
            Expression(*set.expression);
          }
        },
        [&](const Info::SetDefault& set) {
          ChangeColumn(set.column);
          Add(set.value ? _syntax.set_default : _syntax.drop_default);
          if (set.value && _syntax.literal) {
            Value(*set.value, Described(set.column).type);
          } else if (set.value) {
            Expression(*set.value);
          }
        },
        [&](const Info::SetNotNull& set) {
          Require(_syntax.constraints, "change NOT NULL of a column");
          ChangeColumn(set.column);
          Add(set.not_null ? " SET NOT NULL" : " DROP NOT NULL");
        },
        [&](const Info::AddConstraint& add) {
          Add("ADD ");
          Constraint(add.constraint);
        },
        [&](const Info::ValidateConstraint& validate) {
          Require(_syntax.constraints, "validate a constraint");
          Add("VALIDATE CONSTRAINT ");
          Name(validate.name);
        },
        [&](const Info::DropConstraint& drop) {
          Add("DROP CONSTRAINT ", drop.if_exists ? "IF EXISTS " : "");
          Name(drop.name);
          Add(drop.cascade && _syntax.cascades ? " CASCADE" : "");
        },
        [&](const Info::AlterConstraint& alter) {
          Require(_syntax.constraints, "change a constraint");
          Add("ALTER CONSTRAINT ");
          Name(alter.name);
          Add(alter.check_mode == duckdb::ConstraintCheckMode::DEFAULT
                ? " NOT DEFERRABLE"
                : AttributesOf(alter.check_mode));
        },
        [&](const Info::RenameConstraint& rename) {
          Require(_syntax.constraints, "rename a constraint");
          Add("RENAME CONSTRAINT ");
          Name(rename.name);
          Add(" TO ");
          Name(rename.new_name);
        },
        [&](const auto&) { Refuse("change this of a table"); },
      },
      action);
  }

  const SqlDialect& _dialect;
  const SqlSyntax& _syntax;
  const catalog::RemoteCall& _call;
  const catalog::RemotePath& _target;
  std::string _out;
  uint32_t _unnamed = 0;
};

}  // namespace

std::string StatementText(const SqlDialect& dialect,
                          const catalog::RemoteCall& call,
                          const duckdb::SQLStatement& statement,
                          const catalog::RemotePath& target) {
  return StatementWriter{dialect, call, target}.Text(statement);
}

std::string QueryText(const catalog::RemoteCall& call,
                      const duckdb::QueryNode& query) {
  return Localizer{call, Escape::Double, false, "//"}.Text(query);
}

}  // namespace sdb::remote
