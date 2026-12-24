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

#include "iresearch/clickhouse/clickhouse_statement.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/clickhouse/clickhouse_dialect.hpp>
#include <iresearch/clickhouse/clickhouse_types.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/database_connector/sql_statement.hpp>
#include <iresearch/database_connector/sql_writer.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_table_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/parser/statement/alter_statement.hpp>
#include <iresearch/parser/statement/create_statement.hpp>
#include <iresearch/parser/statement/drop_statement.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/expression_binder/constant_binder.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/tree.h"

namespace sdb::remote {
namespace {

using ConstraintType = catalog::Constraint::Type;
using Content = catalog::Column::Content;

bool TakesNull(const duckdb::CreateTableInfo& table,
               const duckdb::ParsedColumn& column) {
  return absl::c_none_of(table.constraints, [&](const auto& constraint) {
    return (constraint.type == ConstraintType::NotNull ||
            constraint.type == ConstraintType::Primary) &&
           absl::c_linear_search(constraint.columns, column.name);
  });
}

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
              constant &= node.Cast<duckdb::FunctionExpression>().IsOperator();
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

class StatementWriter final {
 public:
  StatementWriter(duckdb::ClientContext& context, const catalog::Object& server,
                  const catalog::RemotePath& target,
                  const catalog::RemoteObject* object)
    : _context{context}, _server{server}, _path{target}, _object{object} {
    AppendPath(kClickHouseDialect, _target, target);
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
                            drop.if_exists ? " IF EXISTS " : " ", _target);
      }
      case duckdb::StatementType::TRUNCATE_STATEMENT:
        return absl::StrCat("TRUNCATE TABLE ", _target);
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
        return "TABLE";
      case duckdb::ObjectType::View:
        return "VIEW";
      case duckdb::ObjectType::Schema:
        return "DATABASE";
      default:
        Refuse("change objects of this kind");
    }
  }

  std::string Expression(const duckdb::ParsedExpression& expression) const {
    return LocalText(kClickHouseDialect, _server, expression);
  }

  std::string Expressions(const auto& expressions) const {
    return absl::StrJoin(expressions, ", ",
                         [&](std::string* out, const auto& expression) {
                           absl::StrAppend(out, Expression(*expression));
                         });
  }

  std::string ValueOf(const duckdb::ParsedExpression& expression,
                      const duckdb::LogicalType& type) const {
    if (!IsConstant(expression)) {
      return Expression(expression);
    }
    const auto binder = duckdb::Binder::CreateBinder(_context);
    duckdb::ConstantBinder constant{*binder, _context, "DEFAULT"};
    auto copy = expression.Copy();
    const auto bound = constant.Bind(copy);
    return ClickHouseLiteral(
      duckdb::ExpressionExecutor::EvaluateScalar(_context, *bound, true)
        .DefaultCastAs(type));
  }

  std::string Column(const duckdb::ParsedColumn& column, bool nullable) const {
    if (column.serial) {
      Refuse("create sequences");
    }
    auto text = absl::StrCat(ClickHouseName(column.name), " ",
                             ClickHouseTypeName(column.type, nullable));
    const auto keyword = [&] -> std::string_view {
      switch (column.content) {
        case Content::Default:
          return " DEFAULT ";
        case Content::Stored:
          return " MATERIALIZED ";
        case Content::Virtual:
          return " ALIAS ";
        default:
          return {};
      }
    }();
    if (!keyword.empty()) {
      absl::StrAppend(&text, keyword, ValueOf(*column.value, column.type));
    }
    return text;
  }

  std::string Check(const duckdb::ParsedConstraint& constraint) const {
    if (constraint.type != ConstraintType::Check) {
      Refuse("create this constraint");
    }
    return absl::StrCat(
      "CONSTRAINT ",
      ClickHouseName(constraint.name.empty()
                       ? std::string_view{"check"}
                       : std::string_view{constraint.name}),
      " CHECK (", Expression(*constraint.check), ")");
  }

  std::string Create(const duckdb::CreateInfo& info) const {
    const bool replace =
      info.on_conflict == duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
    const auto head = [&](std::string_view noun) {
      return absl::StrCat(
        "CREATE ", replace ? "OR REPLACE " : "", noun,
        info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT
          ? " IF NOT EXISTS "
          : " ",
        _target);
    };
    switch (info.kind) {
      case catalog::Kind::Schema: {
        const auto& schema = info.Cast<duckdb::CreateSchemaInfo>();
        if (replace || !schema.owner.empty() || !schema.options.empty()) {
          Refuse("create a schema with options");
        }
        return head("DATABASE");
      }
      case catalog::Kind::Table:
        return absl::StrCat(head("TABLE"),
                            Table(info.Cast<duckdb::CreateTableInfo>()));
      case catalog::Kind::View: {
        const auto& view = info.Cast<duckdb::CreateViewInfo>();
        if (view.secure) {
          Refuse("create a secure view");
        }
        return absl::StrCat(
          head("VIEW"), view.columns.empty() ? "" : " (",
          JoinNames(kClickHouseDialect, view.columns),
          view.columns.empty() ? "" : ")",
          view.security_invoker ? " SQL SECURITY INVOKER" : "", " AS ",
          LocalText(kClickHouseDialect, _server, *view.query));
      }
      default:
        Refuse("create objects of this kind");
    }
  }

  std::string Table(const duckdb::CreateTableInfo& table) const {
    if (!table.options.empty() || !table.tablespace.empty()) {
      Refuse("create a table with options");
    }
    std::vector<std::string> elements;
    elements.reserve(table.columns.size() + table.constraints.size());
    for (const auto& column : table.columns) {
      elements.push_back(Column(column, TakesNull(table, column)));
    }
    std::string key;
    for (const auto& constraint : table.constraints) {
      if (constraint.type == ConstraintType::Primary) {
        key = JoinNames(kClickHouseDialect, constraint.columns);
      } else if (constraint.type != ConstraintType::NotNull) {
        elements.push_back(Check(constraint));
      }
    }
    const auto sort = absl::StrJoin(
      table.sort, ", ",
      [&](std::string* out, const duckdb::ParsedSortKey& sorted) {
        if (sorted.order == duckdb::OrderType::DESCENDING) {
          Refuse("sort a table in descending order");
        }
        absl::StrAppend(out, Expression(*sorted.expression));
      });
    return absl::StrCat(
      " (", absl::StrJoin(elements, ", "), ") ENGINE = MergeTree",
      table.partition.empty() ? "" : " PARTITION BY (",
      Expressions(table.partition), table.partition.empty() ? "" : ")",
      key.empty() || sort.empty() ? "" : absl::StrCat(" PRIMARY KEY (", key,
                                                      ")"),
      " ORDER BY ", sort.empty() && key.empty() ? "tuple" : "", "(",
      sort.empty() ? key : sort, ")");
  }

  std::string Alter(const duckdb::AlterInfo& info) const {
    const auto rename = [&](const duckdb::AlterTarget& target,
                            const catalog::RemotePath& to) {
      std::string text =
        absl::StrCat("RENAME ", Noun(target.type), " ", _target, " TO ");
      AppendPath(kClickHouseDialect, text, to);
      return text;
    };
    switch (info.type) {
      case duckdb::AlterType::Rename: {
        const auto& renamed = info.Cast<duckdb::RenameInfo>();
        auto to = _path;
        to.back() = renamed.new_name.GetIdentifierName();
        return rename(renamed.target, to);
      }
      case duckdb::AlterType::SetSchema: {
        const auto& moved = info.Cast<duckdb::SetSchemaInfo>();
        return rename(moved.target,
                      {moved.schema.GetIdentifierName(), _path.back()});
      }
      case duckdb::AlterType::Comment: {
        const auto& comment = info.Cast<duckdb::CommentInfo>();
        const bool column = !comment.column.empty();
        return absl::StrCat(
          "ALTER ",
          comment.target.type == duckdb::ObjectType::Schema ? "DATABASE "
                                                            : "TABLE ",
          _target, column ? " COMMENT COLUMN " : " MODIFY COMMENT ",
          column ? ClickHouseName(comment.column) : "", column ? " " : "",
          ClickHouseText(comment.comment));
      }
      case duckdb::AlterType::Table: {
        const auto& table = info.Cast<duckdb::AlterTableInfo>();
        return absl::StrCat(
          "ALTER TABLE ", _target, " ",
          absl::StrJoin(table.actions, ", ",
                        [&](std::string* out, const auto& action) {
                          absl::StrAppend(out, Action(action));
                        }));
      }
      default:
        Refuse("change this");
    }
  }

  const catalog::RemoteColumn& ColumnAt(
    const duckdb::AlterTableInfo::Path& path) const {
    if (path.size() != 1) {
      Refuse("change a field of a column");
    }
    const auto column =
      absl::c_find_if(_object->columns, [&](const auto& known) {
        return path.front() == known.name;
      });
    if (column == _object->columns.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("column \"", std::string_view{path.front()},
                "\" of relation \"", _path.back(), "\" does not exist"));
    }
    return *column;
  }

  std::string ColumnName(const duckdb::AlterTableInfo::Path& path) const {
    if (path.size() != 1) {
      Refuse("change a field of a column");
    }
    return ClickHouseName(path.front());
  }

  std::string Action(const duckdb::AlterTableInfo::Action& action) const {
    using Info = duckdb::AlterTableInfo;
    return std::visit(
      absl::Overload{
        [&](const Info::AddColumn& add) {
          if (!add.parent.empty()) {
            Refuse("add a field to a column");
          }
          bool nullable = true;
          std::string constraints;
          for (const auto& constraint : add.constraints) {
            if (constraint.type == ConstraintType::NotNull) {
              nullable = false;
            } else {
              absl::StrAppend(&constraints, ", ADD ", Check(constraint));
            }
          }
          return absl::StrCat("ADD COLUMN ",
                              add.if_not_exists ? "IF NOT EXISTS " : "",
                              Column(add.column, nullable), constraints);
        },
        [&](const Info::DropColumn& drop) {
          return absl::StrCat("DROP COLUMN ",
                              drop.if_exists ? "IF EXISTS " : "",
                              ColumnName(drop.column));
        },
        [&](const Info::RenameColumn& rename) {
          return absl::StrCat("RENAME COLUMN ", ColumnName(rename.column),
                              " TO ", ClickHouseName(rename.new_name));
        },
        [&](const Info::SetColumnType& set) {
          if (!set.type || set.expression) {
            Refuse("change the type of a column with USING");
          }
          return absl::StrCat(
            "MODIFY COLUMN ", ColumnName(set.column), " ",
            ClickHouseTypeName(*set.type, !ColumnAt(set.column).not_null));
        },
        [&](const Info::SetDefault& set) {
          return absl::StrCat(
            "MODIFY COLUMN ", ColumnName(set.column),
            set.value ? " DEFAULT " : " REMOVE DEFAULT",
            set.value ? ValueOf(*set.value, ColumnAt(set.column).type) : "");
        },
        [&](const Info::AddConstraint& add) {
          return absl::StrCat("ADD ", Check(add.constraint));
        },
        [&](const Info::DropConstraint& drop) {
          return absl::StrCat("DROP CONSTRAINT ",
                              drop.if_exists ? "IF EXISTS " : "",
                              ClickHouseName(drop.name));
        },
        [&](const auto&) -> std::string { Refuse("change this of a table"); },
      },
      action);
  }

  duckdb::ClientContext& _context;
  const catalog::Object& _server;
  const catalog::RemotePath& _path;
  const catalog::RemoteObject* _object;
  std::string _target;
};

}  // namespace

std::string ClickHouseStatement(duckdb::ClientContext& context,
                                const catalog::Object& server,
                                const duckdb::SQLStatement& statement,
                                const catalog::RemotePath& target,
                                const catalog::RemoteObject* object) {
  return StatementWriter{context, server, target, object}.Text(statement);
}

std::shared_ptr<catalog::RemoteObject> PlannedClickHouseTable(
  const duckdb::SQLStatement& create, const catalog::RemotePath& target) {
  const auto& table = create.Cast<duckdb::CreateStatement>()
                        .info->Cast<duckdb::CreateTableInfo>();
  auto planned = std::make_shared<catalog::RemoteObject>();
  auto own = std::make_shared<ClickHouseOwn>();
  planned->path = target;
  planned->columns.reserve(table.columns.size());
  for (const auto& column : table.columns) {
    AddClickHouseColumn(
      *planned, *own, column.name.GetIdentifierName(),
      ClickHouseTypeName(column.type, TakesNull(table, column)), false);
  }
  planned->own = std::move(own);
  return planned;
}

}  // namespace sdb::remote
