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

#include "iresearch/postgres/postgres_statement.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/database_connector/sql_statement.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/create_type_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/statement/alter_statement.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/parser/statement/truncate_statement.hpp>
#include <magic_enum/magic_enum.hpp>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/postgres/postgres_dialect.hpp"
#include "iresearch/postgres/postgres_types.hpp"

namespace sdb::remote {
namespace {

using ConstraintType = catalog::Constraint::Type;
using Content = catalog::Column::Content;

class StatementWriter final {
 public:
  explicit StatementWriter(const catalog::Object& server,
                           const catalog::RemotePath& target)
    : _server{server} {
    AppendPath(kPostgresDialect, _target, target);
  }

  std::string Text(const duckdb::SQLStatement& statement) const {
    switch (statement.type) {
      case duckdb::StatementType::CREATE_STATEMENT:
        return Create(*statement.Cast<duckdb::CreateStatement>().info);
      case duckdb::StatementType::ALTER_STATEMENT:
        return Alter(*statement.Cast<duckdb::AlterStatement>().info);
      case duckdb::StatementType::DROP_STATEMENT: {
        const auto& drop = statement.Cast<duckdb::DropStatement>().info;
        return absl::StrCat("DROP ", Noun(drop.type),
                            drop.if_exists ? " IF EXISTS " : " ", _target,
                            drop.cascade ? " CASCADE" : "");
      }
      case duckdb::StatementType::TRUNCATE_STATEMENT: {
        const auto& truncate = statement.Cast<duckdb::TruncateStatement>();
        return absl::StrCat("TRUNCATE ", _target,
                            truncate.restart_identity ? " RESTART IDENTITY" : "",
                            truncate.cascade ? " CASCADE" : "");
      }
      default:
        Refuse("run this statement");
    }
  }

 private:
  [[noreturn]] void Refuse(std::string_view what) const {
    catalog::ThrowRemoteCannot(_server, what);
  }

  std::string_view Noun(duckdb::ObjectType type) const {
    switch (type) {
      case duckdb::ObjectType::Table:
      case duckdb::ObjectType::View:
      case duckdb::ObjectType::Index:
      case duckdb::ObjectType::Type:
      case duckdb::ObjectType::Domain:
      case duckdb::ObjectType::Schema:
        return magic_enum::enum_name(type);
      default:
        Refuse("change objects of this kind");
    }
  }

  std::string Expression(const duckdb::ParsedExpression& expression) const {
    return LocalText(kPostgresDialect, _server, expression);
  }

  static std::string Names(const std::vector<duckdb::Identifier>& names) {
    return JoinNames(kPostgresDialect, names);
  }

  std::string TypeOf(const duckdb::ParsedColumn& column) const {
    if (!column.serial) {
      return PostgresTypeName(ToPostgres(column.type));
    }
    switch (column.type.id()) {
      case duckdb::LogicalTypeId::SMALLINT:
        return "smallserial";
      case duckdb::LogicalTypeId::BIGINT:
        return "bigserial";
      default:
        return "serial";
    }
  }

  std::string Column(const duckdb::ParsedColumn& column, bool not_null) const {
    auto text = absl::StrCat(QuotedName(column.name), " ", TypeOf(column),
                             not_null ? " NOT NULL" : "");
    if (column.content == Content::Default) {
      absl::StrAppend(&text, " DEFAULT ", Expression(*column.value));
    } else if (column.content != Content::Plain) {
      absl::StrAppend(&text, " GENERATED ALWAYS AS (",
                      Expression(*column.value), ")",
                      column.content == Content::Stored ? " STORED" : "");
    }
    return text;
  }

  std::string Constraint(const duckdb::ParsedConstraint& constraint) const {
    const auto body = [&] {
      switch (constraint.type) {
        case ConstraintType::NotNull:
          return absl::StrCat("NOT NULL ", Names(constraint.columns));
        case ConstraintType::Check:
          return absl::StrCat("CHECK (", Expression(*constraint.check), ")");
        case ConstraintType::Unique:
          return absl::StrCat("UNIQUE (", Names(constraint.columns), ")");
        case ConstraintType::Primary:
          return absl::StrCat("PRIMARY KEY (", Names(constraint.columns), ")");
        case ConstraintType::Foreign: {
          const auto& table = constraint.referenced_table;
          return absl::StrCat(
            "FOREIGN KEY (", Names(constraint.columns), ") REFERENCES ",
            table.schema.empty() ? "" : QuotedName(table.schema),
            table.schema.empty() ? "" : ".", QuotedName(table.name),
            constraint.referenced_columns.empty() ? "" : " (",
            Names(constraint.referenced_columns),
            constraint.referenced_columns.empty() ? "" : ")");
        }
      }
    }();
    return absl::StrCat(
      constraint.name.empty() ? "" : "CONSTRAINT ",
      constraint.name.empty() ? "" : QuotedName(constraint.name),
      constraint.name.empty() ? "" : " ", body,
      constraint.deferred ? " DEFERRABLE INITIALLY DEFERRED" : "",
      constraint.validated ? "" : " NOT VALID");
  }

  std::string Create(const duckdb::CreateInfo& info) const {
    const bool replace =
      info.on_conflict == duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
    const std::string_view if_not_exists =
      info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT
        ? "IF NOT EXISTS "
        : "";
    const auto replaced = [&](std::string_view noun) {
      return replace ? absl::StrCat("DROP ", noun, " IF EXISTS ", _target,
                                    ";\n")
                     : std::string{};
    };
    switch (info.kind) {
      case catalog::Kind::Schema:
        if (replace || !info.Cast<duckdb::CreateSchemaInfo>().owner.empty() ||
            !info.Cast<duckdb::CreateSchemaInfo>().options.empty()) {
          Refuse("create a schema with options");
        }
        return absl::StrCat("CREATE SCHEMA ", if_not_exists, _target);
      case catalog::Kind::Table:
        return absl::StrCat(replaced("TABLE"), "CREATE TABLE ", if_not_exists,
                            _target, Table(info.Cast<duckdb::CreateTableInfo>()));
      case catalog::Kind::View:
        return View(info.Cast<duckdb::CreateViewInfo>(), replace);
      case catalog::Kind::Index:
        return absl::StrCat(
          replaced("INDEX"),
          Index(info.Cast<duckdb::CreateIndexInfo>(), if_not_exists));
      case catalog::Kind::Type:
        return Type(info.Cast<duckdb::CreateTypeInfo>(), replaced("TYPE"));
      default:
        Refuse("create objects of this kind");
    }
  }

  std::string Table(const duckdb::CreateTableInfo& table) const {
    if (!table.sort.empty() || !table.partition.empty() ||
        !table.options.empty() || !table.tablespace.empty()) {
      Refuse("create a table with options");
    }
    std::vector<std::string> elements;
    elements.reserve(table.columns.size() + table.constraints.size());
    for (const auto& column : table.columns) {
      const bool not_null =
        absl::c_any_of(table.constraints, [&](const auto& constraint) {
          return constraint.type == ConstraintType::NotNull &&
                 constraint.columns.front() == column.name;
        });
      elements.push_back(Column(column, not_null && !column.serial));
    }
    for (const auto& constraint : table.constraints) {
      if (constraint.type != ConstraintType::NotNull) {
        elements.push_back(Constraint(constraint));
      }
    }
    return absl::StrCat("(", absl::StrJoin(elements, ", "), ")");
  }

  std::string View(const duckdb::CreateViewInfo& view, bool replace) const {
    if (view.secure) {
      Refuse("create a secure view");
    }
    return absl::StrCat("CREATE ", replace ? "OR REPLACE " : "", "VIEW ",
                        _target,
                        view.columns.empty() ? "" : " (", Names(view.columns),
                        view.columns.empty() ? "" : ")",
                        view.security_invoker
                          ? " WITH (security_invoker = true)"
                          : "",
                        " AS ",
                        LocalText(kPostgresDialect, _server, *view.query));
  }

  std::string Keys(const std::vector<duckdb::ParsedIndexKey>& keys) const {
    return absl::StrJoin(
      keys, ", ", [&](std::string* out, const duckdb::ParsedIndexKey& key) {
        if (key.opclass || key.options) {
          Refuse("create an index with operator classes");
        }
        const bool column = key.expression->GetExpressionClass() ==
                            duckdb::ExpressionClass::COLUMN_REF;
        absl::StrAppend(
          out, column ? "" : "(", Expression(*key.expression),
          column ? "" : ")",
          key.order == duckdb::OrderType::DESCENDING ? " DESC" : "",
          key.nulls == duckdb::OrderByNullType::ORDER_DEFAULT ? ""
          : key.nulls == duckdb::OrderByNullType::NULLS_FIRST
            ? " NULLS FIRST"
            : " NULLS LAST");
      });
  }

  std::string Index(const duckdb::CreateIndexInfo& index,
                    std::string_view if_not_exists) const {
    if (!index.options.empty() || !index.tablespace.empty()) {
      Refuse("create an index with options");
    }
    return absl::StrCat(
      "CREATE ", index.unique ? "UNIQUE " : "", "INDEX ", if_not_exists,
      QuotedName(index.name.name), " ON ", QuotedName(index.relation.schema),
      ".", QuotedName(index.relation.name),
      index.method.empty() ? "" : " USING ",
      index.method.empty() ? "" : QuotedName(index.method), "(",
      Keys(index.keys), ")", index.included.empty() ? "" : " INCLUDE (",
      Keys(index.included), index.included.empty() ? "" : ")",
      index.predicate ? " WHERE " : "",
      index.predicate ? Expression(*index.predicate) : "");
  }

  std::string Type(const duckdb::CreateTypeInfo& type,
                   const std::string& replaced) const {
    if (type.domain) {
      auto text = absl::StrCat("CREATE DOMAIN ", _target, " AS ",
                               PostgresTypeName(ToPostgres(type.type)));
      if (type.domain->default_value) {
        absl::StrAppend(&text, " DEFAULT ",
                        Expression(*type.domain->default_value));
      }
      for (const auto& constraint : type.domain->constraints) {
        absl::StrAppend(&text, " ",
                        constraint.type == ConstraintType::NotNull
                          ? "NOT NULL"
                          : Constraint(constraint));
      }
      return text;
    }
    std::vector<std::string> elements;
    switch (type.type.id()) {
      case duckdb::LogicalTypeId::ENUM: {
        const auto count = duckdb::EnumType::GetSize(type.type);
        elements.reserve(count);
        for (duckdb::idx_t i = 0; i != count; ++i) {
          elements.push_back(
            QuotedText(duckdb::EnumType::GetString(type.type, i).AsView()));
        }
        return absl::StrCat(replaced, "CREATE TYPE ", _target, " AS ENUM (",
                            absl::StrJoin(elements, ", "), ")");
      }
      case duckdb::LogicalTypeId::STRUCT:
        elements.reserve(duckdb::StructType::GetChildCount(type.type));
        for (const auto& [name, field] :
             duckdb::StructType::GetChildTypes(type.type)) {
          elements.push_back(absl::StrCat(QuotedName(name), " ",
                                          PostgresTypeName(ToPostgres(field))));
        }
        return absl::StrCat(replaced, "CREATE TYPE ", _target, " AS (",
                            absl::StrJoin(elements, ", "), ")");
      default:
        Refuse("create a type of this kind");
    }
  }

  std::string Alter(const duckdb::AlterInfo& info) const {
    const auto head = [&](const duckdb::AlterTarget& target) {
      return absl::StrCat("ALTER ", Noun(target.type),
                          target.if_exists ? " IF EXISTS " : " ", _target, " ");
    };
    switch (info.type) {
      case duckdb::AlterType::Rename: {
        const auto& rename = info.Cast<duckdb::RenameInfo>();
        return absl::StrCat(head(rename.target), "RENAME TO ",
                            QuotedName(rename.new_name));
      }
      case duckdb::AlterType::SetSchema: {
        const auto& move = info.Cast<duckdb::SetSchemaInfo>();
        return absl::StrCat(head(move.target), "SET SCHEMA ",
                            QuotedName(move.schema));
      }
      case duckdb::AlterType::Comment: {
        const auto& comment = info.Cast<duckdb::CommentInfo>();
        const bool column = !comment.column.empty();
        return absl::StrCat(
          "COMMENT ON ", column ? "COLUMN" : Noun(comment.target.type), " ",
          _target, column ? "." : "",
          column ? QuotedName(comment.column) : "", " IS ",
          comment.comment.empty() ? "NULL" : QuotedText(comment.comment));
      }
      case duckdb::AlterType::Table: {
        const auto& table = info.Cast<duckdb::AlterTableInfo>();
        return absl::StrCat(
          head(table.target),
          absl::StrJoin(table.actions, ", ",
                        [&](std::string* out, const auto& action) {
                          absl::StrAppend(out, Action(action));
                        }));
      }
      default:
        Refuse("change this");
    }
  }

  std::string ColumnName(const duckdb::AlterTableInfo::Path& path) const {
    if (path.size() != 1) {
      Refuse("change a field of a column");
    }
    return QuotedName(path.front());
  }

  std::string Action(const duckdb::AlterTableInfo::Action& action) const {
    using Info = duckdb::AlterTableInfo;
    return std::visit(
      absl::Overload{
        [&](const Info::AddColumn& add) {
          if (!add.parent.empty()) {
            Refuse("add a field to a column");
          }
          bool not_null = false;
          std::string constraints;
          for (const auto& constraint : add.constraints) {
            if (constraint.type == ConstraintType::NotNull) {
              not_null = true;
            } else {
              absl::StrAppend(&constraints, ", ADD ", Constraint(constraint));
            }
          }
          return absl::StrCat(
            "ADD COLUMN ", add.if_not_exists ? "IF NOT EXISTS " : "",
            Column(add.column, not_null && !add.column.serial), constraints);
        },
        [&](const Info::DropColumn& drop) {
          return absl::StrCat("DROP COLUMN ",
                              drop.if_exists ? "IF EXISTS " : "",
                              ColumnName(drop.column),
                              drop.cascade ? " CASCADE" : "");
        },
        [&](const Info::RenameColumn& rename) {
          return absl::StrCat("RENAME COLUMN ", ColumnName(rename.column),
                              " TO ", QuotedName(rename.new_name));
        },
        [&](const Info::SetColumnType& set) {
          if (!set.type) {
            Refuse("change a column without a type");
          }
          return absl::StrCat(
            "ALTER COLUMN ", ColumnName(set.column), " TYPE ",
            PostgresTypeName(ToPostgres(*set.type)),
            set.expression ? " USING " : "",
            set.expression ? Expression(*set.expression) : "");
        },
        [&](const Info::SetDefault& set) {
          return absl::StrCat("ALTER COLUMN ", ColumnName(set.column),
                              set.value ? " SET DEFAULT " : " DROP DEFAULT",
                              set.value ? Expression(*set.value) : "");
        },
        [&](const Info::SetNotNull& set) {
          return absl::StrCat("ALTER COLUMN ", ColumnName(set.column),
                              set.not_null ? " SET NOT NULL"
                                           : " DROP NOT NULL");
        },
        [&](const Info::AddConstraint& add) {
          return absl::StrCat("ADD ", Constraint(add.constraint));
        },
        [&](const Info::ValidateConstraint& validate) {
          return absl::StrCat("VALIDATE CONSTRAINT ",
                              QuotedName(validate.name));
        },
        [&](const Info::DropConstraint& drop) {
          return absl::StrCat("DROP CONSTRAINT ",
                              drop.if_exists ? "IF EXISTS " : "",
                              QuotedName(drop.name),
                              drop.cascade ? " CASCADE" : "");
        },
        [&](const Info::RenameConstraint& rename) {
          return absl::StrCat("RENAME CONSTRAINT ", QuotedName(rename.name),
                              " TO ", QuotedName(rename.new_name));
        },
        [&](const auto&) -> std::string { Refuse("change this of a table"); },
      },
      action);
  }

  const catalog::Object& _server;
  std::string _target;
};

}  // namespace

std::string PostgresStatement(const catalog::Object& server,
                              const duckdb::SQLStatement& statement,
                              const catalog::RemotePath& target) {
  return StatementWriter{server, target}.Text(statement);
}

std::shared_ptr<catalog::RemoteObject> PlannedTable(
  const duckdb::SQLStatement& create, const catalog::RemotePath& target) {
  const auto& table = create.Cast<duckdb::CreateStatement>()
                        .info->Cast<duckdb::CreateTableInfo>();
  auto planned = std::make_shared<catalog::RemoteObject>();
  planned->path = target;
  planned->columns.reserve(table.columns.size());
  for (const auto& column : table.columns) {
    planned->columns.push_back({
      .name = std::string{std::string_view{column.name}},
      .type = ToPostgres(column.type),
    });
  }
  return planned;
}

}  // namespace sdb::remote
