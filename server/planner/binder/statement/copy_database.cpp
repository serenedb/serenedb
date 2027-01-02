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

#include "server/parser/statement/copy_database.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/definition/place_script.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/sequence.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/index/reindex.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/unbound_type.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

using sdb::catalog::Asked;
using sdb::catalog::CatalogVersion;
using sdb::catalog::Change;
using sdb::catalog::Constraint;
using sdb::catalog::Counter;
using sdb::catalog::Definition;
using sdb::catalog::IndexDefinition;
using sdb::catalog::JobDefinition;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NameView;
using sdb::catalog::Object;
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;
using sdb::catalog::RemoteKind;
using sdb::catalog::RemoteObject;
using sdb::catalog::RemotePath;
using sdb::catalog::RunScope;
using sdb::catalog::SequenceDefinition;
using sdb::catalog::TableDefinition;
using sdb::catalog::TypeDefinition;

namespace {

constexpr std::array kInSchema{
  NameSet::Types,        NameSet::Relations, NameSet::Functions,
  NameSet::Dictionaries, NameSet::Jobs,
};

struct CopiedRows {
  std::string schema;
  std::string table;
  std::vector<Identifier> columns;
};

void CopyRows(ClientContext& context, std::string_view from,
              std::string_view to, std::vector<CopiedRows> tables) {
  const auto binder = Binder::CreateBinder(context);
  std::vector<BoundStatement> inserts;
  inserts.reserve(tables.size());
  for (auto& [schema, table, columns] : tables) {
    if (columns.empty()) {
      continue;
    }
    const auto name_in = [&](std::string_view place) {
      return QualifiedName{Identifier{place}, Identifier{schema},
                           Identifier{table}};
    };
    auto rows = std::make_unique<SelectNode>();
    rows->select_list.reserve(columns.size());
    for (const auto& column : columns) {
      rows->select_list.push_back(
        std::make_unique<ColumnRefExpression>(column));
    }
    rows->from_table = std::make_unique<BaseTableRef>(name_in(from));
    InsertQueryNode insert;
    insert.overriding = InsertOverriding::SYSTEM_VALUE;
    insert.qualified_name = name_in(to);
    insert.columns = std::move(columns);
    insert.select_statement =
      std::make_unique<SelectStatement>(std::move(rows));
    inserts.push_back(
      Binder::CreateBinder(context, binder.get())->Bind(insert));
  }
  RunTogether(*binder, std::move(inserts));
}

struct CopiedPlace {
  const Object& place;
  const CatalogVersion& version;
  bool elsewhere = false;
};

std::vector<CopiedRows> TablesOf(const CopiedPlace& from) {
  std::vector<CopiedRows> tables;
  from.version.ForEachIn(
    from.place.header.oid, NameSet::Schemas,
    [&](std::string_view schema, const ObjectPtr& in) {
      from.version.ForEachIn(
        in->header.oid, NameSet::Relations,
        [&](std::string_view name, const ObjectPtr& relation) {
          const auto* table = relation->If<TableDefinition>();
          if (!table) {
            return;
          }
          auto& rows =
            tables.emplace_back(std::string{schema}, std::string{name});
          rows.columns.reserve(table->columns.size());
          for (const auto& column : table->columns) {
            if (!column.IsGenerated()) {
              rows.columns.emplace_back(column.name);
            }
          }
        });
    });
  return tables;
}

Oid TablespaceOf(const Object& object) {
  const auto* table = object.If<TableDefinition>();
  const auto* index = object.If<IndexDefinition>();
  return table ? table->tablespace : index ? index->tablespace : 0;
}

std::shared_ptr<const Definition> InDefaultTablespace(const Object& object) {
  const auto without = []<typename D>(D definition) {
    definition.tablespace = 0;
    return std::make_shared<const D>(std::move(definition));
  };
  if (const auto* table = object.If<TableDefinition>()) {
    return without(*table);
  }
  return without(object.As<IndexDefinition>());
}

std::shared_ptr<const Definition> WithoutNotValid(const Object& object) {
  const auto is_rule = [](const Constraint& constraint) {
    return !constraint.validated &&
           (constraint.type == Constraint::Type::Check ||
            constraint.type == Constraint::Type::NotNull);
  };
  const auto not_valid = [](const auto& check) { return !check.validated; };
  if (const auto* table = object.If<TableDefinition>();
      table && absl::c_any_of(table->constraints, is_rule)) {
    auto valid = std::make_shared<TableDefinition>(*table);
    std::erase_if(valid->constraints, is_rule);
    return valid;
  }
  if (const auto* type = object.If<TypeDefinition>();
      type && type->domain && absl::c_any_of(type->domain->checks, not_valid)) {
    auto valid = std::make_shared<TypeDefinition>(*type);
    std::erase_if(valid->domain->checks, not_valid);
    return valid;
  }
  return nullptr;
}

class ObjectsCopy final {
 public:
  ObjectsCopy(ClientContext& context, const RunScope* scope,
              const CopiedPlace& from, const Object& to)
    : _context{context},
      _scope{scope},
      _from{from},
      _to{to},
      _temporary{sdb::catalog::IsSession(to.header.oid)} {}

  void Make() {
    Change change{_context, _scope};
    Collect(change);
    for (const auto* object : _objects) {
      auto copy = CopyOf(change, *object);
      CheckNewNames(change.View(), copy,
                    NewOidOf(_from.version.SchemaOf(*object)));
      if (auto valid = WithoutNotValid(copy)) {
        _complete.emplace_back(
          copy.header.oid, std::exchange(copy.definition, std::move(valid)));
      }
      change.Put(std::move(copy));
    }
    std::move(change).Apply();
  }

  void Finish() {
    Change change{_context, _scope};
    for (auto& [oid, definition] : _complete) {
      change.Put(change.Get(oid), std::move(definition));
    }
    for (const auto* trigger : _triggers) {
      change.Put(CopyOf(change, *trigger));
    }
    std::move(change).Apply();
    if (_fills_indexes) {
      FillIndexesOfViews();
    }
  }

 private:
  struct Complete {
    Oid oid = 0;
    std::shared_ptr<const Definition> definition;
  };

  void Collect(const Change& change) {
    const auto from = _from.place.header.oid;
    const auto to = _to.header.oid;
    const auto& target = change.View().VersionOf(to);
    _numbers.emplace(from, to);
    _from.version.ForEachIn(
      from, NameSet::Schemas,
      [&](std::string_view name, const ObjectPtr& schema) {
        const auto oid = schema->header.oid;
        if (const auto known =
              target.Find(NameView{to, NameSet::Schemas, name})) {
          _numbers.emplace(oid, known);
        } else {
          Add(change, *schema);
        }
        for (const auto set : kInSchema) {
          _from.version.ForEachIn(
            oid, set, [&](std::string_view, const ObjectPtr& object) {
              Add(change, *object);
            });
        }
      });
  }

  void Add(const Change& change, const Object& object) {
    const auto oid = object.header.oid;
    if (const auto* job = object.If<JobDefinition>();
        job && std::holds_alternative<std::string>(job->work)) {
      return;
    }
    Number(change, object);
    switch (object.header.kind) {
      case Kind::Table:
      case Kind::View:
        _from.version.ForEachIn(
          oid, NameSet::Triggers,
          [&](std::string_view, const ObjectPtr& trigger) {
            Number(change, *trigger);
            _triggers.push_back(trigger.get());
          });
        break;
      case Kind::Index:
        _fills_indexes |=
          _from.version.Find(object.header.parent)->header.kind == Kind::View;
        break;
      default:
        break;
    }
    _objects.push_back(&object);
  }

  void Number(const Change& change, const Object& object) {
    AddNewOids(object, _numbers, [&] { return change.NewOid(_temporary); });
  }

  Oid NewOidOf(Oid oid) const {
    const auto it = _numbers.find(oid);
    return it == _numbers.end() ? oid : it->second;
  }

  void CheckUses(const Object& object) const {
    const auto tablespace = TablespaceOf(object);
    for (const auto& use : UsesOf(object)) {
      const auto oid = use.referenced;
      const bool usable =
        !_from.elsewhere && (_temporary || !sdb::catalog::IsSession(oid));
      if (!usable && oid != tablespace && !_numbers.contains(oid)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("cannot copy ", sdb::catalog::NounOf(object),
                                " \"", object.header.name,
                                "\" because it uses an object outside "
                                "of \"",
                                _from.place.header.name, "\" that \"",
                                _to.header.name, "\" cannot use"));
      }
    }
  }

  Object CopyOf(const Change& change, const Object& object) const {
    CheckUses(object);
    Object copy = *Renumbered(object, [&](Oid oid) { return NewOidOf(oid); });
    copy.running = nullptr;
    auto& header = copy.header;
    const bool follows_owner = header.kind == Kind::Index ||
                               header.kind == Kind::Trigger ||
                               header.kind == Kind::Job;
    if (!follows_owner && (_temporary || header.owner == 0)) {
      header.owner = change.Role().role;
      header.grants.clear();
      header.grants_given = false;
      for (auto& part : header.parts) {
        part.grants.clear();
      }
      DropEmptyParts(header);
    }
    if ((_temporary || _from.elsewhere) && TablespaceOf(copy) != 0) {
      copy.definition = InDefaultTablespace(copy);
    }
    if (const auto* sequence = copy.If<SequenceDefinition>()) {
      copy.running = std::make_shared<Counter>(
        sequence->counter, object.RunningAs<Counter>().Value(), false);
    }
    return copy;
  }

  void FillIndexesOfViews() const {
    auto& connection = sdb::ConnectionContext::Get(_context);
    const auto& view = connection.View();
    std::vector<const Object*> copies;
    copies.reserve(_objects.size());
    for (const auto* object : _objects) {
      copies.push_back(&view.Get(NewOidOf(object->header.oid)));
    }
    for (const auto* copy :
         sdb::catalog::InOrderOfUse(view, std::move(copies))) {
      if (copy->header.kind == Kind::Index &&
          view.Get(copy->header.parent).header.kind == Kind::View) {
        connection.Transaction().EndStatement(_context);
        sdb::connector::FillIndex(_context, *copy);
      }
    }
  }

  ClientContext& _context;
  const RunScope* _scope;
  const CopiedPlace& _from;
  const Object& _to;
  sdb::catalog::NewOids _numbers;
  std::vector<const Object*> _objects;
  std::vector<const Object*> _triggers;
  std::vector<Complete> _complete;
  bool _temporary;
  bool _fills_indexes = false;
};

class ServerCopy final {
 public:
  ServerCopy(ClientContext& context, const RunScope* scope,
             const Object& server, const Object& to)
    : _context{context}, _scope{scope}, _server{server}, _to{to} {
    using Found = const std::shared_ptr<const RemoteObject>&;
    ListRemote(context, server, {},
               [&](Found schema) { _schemas.push_back(schema->path); });
    std::vector<RemotePath> tables;
    for (const auto& schema : _schemas) {
      ListRemote(context, server, schema, [&](Found object) {
        if (object->kind == RemoteKind::Table) {
          tables.push_back(object->path);
        } else if (object->kind == RemoteKind::Type) {
          _types.push_back(object->path);
        }
      });
    }
    _tables.reserve(tables.size());
    for (const auto& path : tables) {
      if (const auto& table = DescribeRemote(context, server, path, nullptr)) {
        _tables.push_back(table);
      }
    }
  }

  void Make() {
    for (const auto& schema : _schemas) {
      NeedSchema(Identifier{schema.back()});
    }
    for (const auto& path : _types) {
      if (const auto& type =
            DescribeRemote(_context, _server, path, nullptr, NameSet::Types)) {
        LocalType(type->columns.front().type);
      }
    }
    for (const auto& table : _tables) {
      MakeTable(*table);
    }
  }

  std::vector<CopiedRows> Rows() const {
    std::vector<CopiedRows> tables;
    tables.reserve(_tables.size());
    for (const auto& table : _tables) {
      auto& rows = tables.emplace_back(table->path.front(), table->path.back());
      rows.columns.reserve(table->columns.size());
      for (const auto& column : table->columns) {
        rows.columns.emplace_back(column.name);
      }
    }
    return tables;
  }

 private:
  void Create(std::unique_ptr<CreateInfo> info) const {
    RunStatement(_context, _scope, CreateStatement{std::move(info)});
  }

  QualifiedName Local(Identifier schema, Identifier name) const {
    return {Identifier{_to.header.name}, std::move(schema), std::move(name)};
  }

  void NeedSchema(const Identifier& name) const {
    const auto to = _to.header.oid;
    if (sdb::ConnectionContext::Get(_context).View().VersionOf(to).Find(
          NameView{to, NameSet::Schemas, name}) == 0) {
      auto info = std::make_unique<CreateSchemaInfo>();
      info->name = Local({}, name);
      Create(std::move(info));
    }
  }

  LogicalType LocalType(const LogicalType& type) {
    return TypeVisitor::Replace(type, [&](const LogicalType& part) {
      return part.IsNamed() && part.Oid() == 0 ? std::optional{NamedType(part)}
                                               : std::nullopt;
    });
  }

  LogicalType NamedType(const LogicalType& type) {
    auto name = QualifiedName::Parse(type.Name());
    if (name.schema.empty()) {
      name.schema = Identifier{sdb::catalog::kPublicSchema};
    }
    const auto local = Local(name.schema, name.name);
    if (_made.insert(type.Name()).second) {
      NeedSchema(name.schema);
      auto info = std::make_unique<CreateTypeInfo>();
      info->name = local;
      info->type = LocalType(type.WithoutName());
      Create(std::move(info));
    }
    return UnboundType::Of(std::make_unique<TypeExpression>(
      local, std::vector<std::unique_ptr<ParsedExpression>>{}));
  }

  void MakeTable(const RemoteObject& table) {
    auto info = std::make_unique<CreateTableInfo>();
    info->name =
      Local(Identifier{table.path.front()}, Identifier{table.path.back()});
    info->columns.reserve(table.columns.size());
    for (const auto& column : table.columns) {
      const Identifier name{column.name};
      info->columns.push_back({.name = name, .type = LocalType(column.type)});
      if (column.not_null) {
        info->constraints.push_back({
          .type = Constraint::Type::NotNull,
          .columns = {name},
        });
      }
    }
    for (size_t i = 0; i != table.keys.size(); ++i) {
      auto& key = info->constraints.emplace_back();
      key.type = i == 0 && table.primary_key ? Constraint::Type::Primary
                                             : Constraint::Type::Unique;
      key.columns.reserve(table.keys[i].size());
      for (const auto column : table.keys[i]) {
        key.columns.emplace_back(table.columns[column].name);
      }
    }
    Create(std::move(info));
  }

  ClientContext& _context;
  const RunScope* _scope;
  const Object& _server;
  const Object& _to;
  std::vector<RemotePath> _schemas;
  std::vector<RemotePath> _types;
  std::vector<std::shared_ptr<const RemoteObject>> _tables;
  irs::containers::FlatHashSet<std::string> _made;
};

}  // namespace

BoundStatement Binder::Bind(CopyDatabaseStatement& statement) {
  Check(CheckAs(), sdb::catalog::StatementRule::CopyDatabase).Require();
  const auto place = [&](const QualifiedName& name) -> const Object& {
    return GetLookup().Get(NameSet::Places, Asked{.name = name});
  };
  const auto& source = place(statement.from);
  const auto& target = place(statement.to);
  if (&source == &target) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("cannot copy from \"", source.header.name, "\" to \"",
              target.header.name, "\": FROM and TO databases are the same"));
  }
  if (target.header.kind == Kind::Server) {
    sdb::catalog::ThrowRemoteCannot(target, "make a copy of a database");
  }
  Writes(*this, target.header.oid);
  return BindRun(
    *this, "COPY_DATABASE",
    [source = source.header.oid, target = target.header.oid,
     objects = statement.objects, rows = statement.rows,
     scope = GetRunScope()](ClientContext& client) {
      const auto& from = sdb::ConnectionContext::Get(client).View().Get(source);
      const auto& to = sdb::ConnectionContext::Get(client).View().Get(target);
      const auto copy_rows = [&](std::vector<CopiedRows> tables) {
        if (rows) {
          CopyRows(client, from.header.name, to.header.name, std::move(tables));
        }
      };
      const bool of_server = from.header.kind == Kind::Server;
      if (of_server && sdb::catalog::SourceKindOf(from).make) {
        ServerCopy copy{client, scope.get(), from, to};
        if (objects) {
          copy.Make();
        }
        copy_rows(copy.Rows());
        return;
      }
      const CopiedPlace copied{
        .place = from,
        .version =
          of_server
            ? *sdb::ConnectionContext::Get(client)
                 .Transaction()
                 .Directory(client, from)
                 ->Version()
            : sdb::ConnectionContext::Get(client).View().VersionOf(source),
        .elsewhere = of_server,
      };
      std::optional<ObjectsCopy> copy;
      if (objects) {
        copy.emplace(client, scope.get(), copied, to);
        copy->Make();
      }
      copy_rows(TablesOf(copied));
      if (copy) {
        copy->Finish();
      }
    });
}

}  // namespace duckdb
