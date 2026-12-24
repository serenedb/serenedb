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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "catalog/names.h"
#include "catalog/rights.h"
#include "catalog/source.h"
#include "catalog/statement/alter.h"
#include "catalog/statement/index.h"
#include "catalog/transaction.h"
#include "connector/index_form.h"
#include "connector/index_options.h"
#include "connector/reindex.h"
#include "connector/table_rewrite.h"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/reindex_statement.hpp"
#include "iresearch/planner/binder/statement/ddl.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "pg/connection_context.h"
#include "pg/progress_registry.h"
#include "query/config_variable_names.h"
#include "search/layout.h"
#include "search/writes.h"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Asked;
using sdb::catalog::Change;
using sdb::catalog::Column;
using sdb::catalog::IncludedColumn;
using sdb::catalog::IndexDefinition;
using sdb::catalog::IndexKey;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::NewObject;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::RunScope;
using sdb::catalog::StoredExpression;
using sdb::catalog::TableDefinition;
using sdb::pg::ProgressMetrics;
using CreatePhase = sdb::pg::progress_phase::CreateIndex;

namespace {

constexpr std::string_view kCreateIndex = "CREATE_INDEX";
constexpr std::string_view kAlterIndex = "ALTER_INDEX";
constexpr std::string_view kReindex = "REINDEX";

constexpr std::array kBuiltinMethods{sdb::catalog::kIncludedKeyMethod,
                                     sdb::catalog::kIvfKeyMethod,
                                     sdb::catalog::kHnswKeyMethod};

struct IndexableColumn {
  Oid oid = 0;
  std::string_view name;
  const LogicalType* type = nullptr;
  bool by_name = false;
  bool is_virtual = false;
  bool seen = false;
};

std::vector<IndexableColumn> ColumnsOf(ClientContext& context,
                                       const Object& relation) {
  std::vector<IndexableColumn> result;
  if (const auto* table = relation.If<TableDefinition>()) {
    result.reserve(table->columns.size());
    for (const auto& column : table->columns) {
      result.push_back({
        .oid = column.oid,
        .name = column.name,
        .type = &column.type,
        .is_virtual = column.content == Column::Content::Virtual,
      });
    }
    return result;
  }
  const auto columns = Binder::ColumnsOfView(context, relation);
  irs::containers::FlatHashMap<Oid, size_t> first;
  result.reserve(columns.size());
  for (const auto& column : columns) {
    const auto [it, added] = first.try_emplace(column.oid, result.size());
    result.push_back({
      .oid = column.oid,
      .name = column.name,
      .type = &column.type,
      .by_name = !added || column.oid == 0,
    });
    if (!added) {
      result[it->second].by_name = true;
    }
  }
  return result;
}

const ColumnRefExpression* AsColumn(const ParsedExpression& tree) {
  if (tree.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
    return nullptr;
  }
  const auto& column = tree.Cast<ColumnRefExpression>();
  return column.column_part + 1 == column.ColumnNames().size() ? &column
                                                               : nullptr;
}

bool IsPlain(const CreateIndexInfo& info) {
  if (info.method == sdb::catalog::kInvertedIndexTypeName) {
    return false;
  }
  if (!info.method.empty() && info.method != "btree" && info.method != "art") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("access method \"", info.method,
                            "\" does not exist"));
  }
  return true;
}

class IndexBuilder final {
 public:
  IndexBuilder(Binder& binder, const Object& relation, const Object& index,
               IndexDefinition& definition, bool plain)
    : _binder{binder},
      _relation{relation},
      _index{index},
      _definition{definition},
      _columns{ColumnsOf(binder.context, relation)},
      _plain{plain} {
    _by_name.reserve(_columns.size());
    for (auto& column : _columns) {
      _by_name.try_emplace(column.name, &column);
    }
  }

  void AddKey(const ParsedIndexKey& parsed) {
    auto element = Take(*parsed.expression);
    if (parsed.options && IsIncluded(parsed)) {
      AddIncluded(std::move(element), *parsed.options);
      return;
    }
    const bool descending = parsed.order == OrderType::DESCENDING;
    IndexKey key{
      .column = element.column,
      .expression = std::move(element.expression),
      .order = descending ? OrderType::DESCENDING : OrderType::ASCENDING,
      .nulls = parsed.nulls != OrderByNullType::ORDER_DEFAULT ? parsed.nulls
               : descending ? OrderByNullType::NULLS_FIRST
                            : OrderByNullType::NULLS_LAST,
    };
    if (parsed.options) {
      const auto method = parsed.opclass->ToString();
      if (!sdb::connector::IsVectorMethod(method) &&
          method != sdb::catalog::kPlainKeyMethod) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
          ERR_MSG("Unknown built-in opclass '", method, "' on '",
                  element.label, "' (known: ",
                  absl::StrJoin(kBuiltinMethods, ", "), ")"));
      }
      key.method = method;
      key.options = *parsed.options;
    } else if (parsed.opclass) {
      key.dictionary = FindDictionary(*parsed.opclass, element.label);
    } else if (_plain && !sdb::connector::HasTermDictionary(element.type)) {
      key.method = sdb::catalog::kPlainKeyMethod;
    }
    if (_definition.unique && element.is_virtual) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("indexes on virtual generated columns are not supported"));
    }
    _definition.keys.push_back(std::move(key));
  }

  void AddIncluded(const ParsedIndexKey& parsed) {
    auto element = Take(*parsed.expression);
    if (parsed.opclass && (!parsed.options || !IsIncluded(parsed))) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("INCLUDE takes only the opclass '",
                sdb::catalog::kIncludedKeyMethod, " (...)', not '",
                parsed.opclass->ToString(), "'"));
    }
    AddIncluded(std::move(element),
                parsed.options.value_or(sdb::catalog::Options{}));
  }

  void SetPredicate(const ParsedExpression& parsed) {
    if (_definition.unique) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("partial unique indexes are not supported on a table"));
    }
    auto stored = Store(StoredPlace::IndexPredicate, parsed);
    auto bound = sdb::connector::BindOverColumns(_binder.context, _relation,
                                                 *stored.tree);
    if (bound->IsFoldable() && bound->IsConsistent()) {
      const auto value = ExpressionExecutor::EvaluateScalar(
        _binder.context,
        *BoundCastExpression::AddCastToType(_binder.context, std::move(bound),
                                            LogicalType::BOOLEAN));
      if (value.IsNull()) {
        _definition.predicate = ConstantExpression::Null();
      } else if (!value.GetValue<bool>()) {
        _definition.predicate = ConstantExpression::Boolean(false);
      }
      return;
    }
    if (const auto& type = bound->GetReturnType();
        type != LogicalType::BOOLEAN && type.id() != LogicalTypeId::SQLNULL) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("argument of WHERE must be type boolean, not type ",
                type.ToString()));
    }
    _definition.predicate = std::move(stored.tree);
  }

  void Finish() {
    auto& used = _definition.used;
    absl::c_sort(used);
    used.erase(std::ranges::unique(used).begin(), used.end());
    if (_session_object && !sdb::catalog::IsSession(_index.header.oid)) {
      ThrowUsesTemporary(_binder, *_session_object,
                         absl::StrCat("index \"", _index.header.name, "\""));
    }
  }

 private:
  struct Element {
    Oid column = 0;
    StoredExpression expression;
    LogicalType type;
    std::string label;
    bool is_virtual = false;
  };

  static bool IsIncluded(const ParsedIndexKey& parsed) {
    return parsed.opclass && !parsed.opclass->IsQualified() &&
           parsed.opclass->name == sdb::catalog::kIncludedKeyMethod;
  }

  StoredExpressionTree Store(StoredPlace place,
                             const ParsedExpression& parsed) {
    auto stored = StoreTree(_binder, {.place = place, .holder = _index},
                            parsed, _session_object);
    auto& seen = _definition.seen;
    if (seen.name.empty()) {
      seen.place = std::move(stored.seen.place);
      seen.schema = std::move(stored.seen.schema);
      seen.name = std::move(stored.seen.name);
    }
    for (auto& column : stored.seen.columns) {
      auto* own = Find(column.column, column.name);
      if (!own) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("cannot create an index on the virtual column \"",
                  column.name, "\""));
      }
      if (!own->seen) {
        own->seen = true;
        column.type = *own->type;
        seen.columns.push_back(std::move(column));
      }
    }
    _definition.used.append_range(stored.used);
    return stored;
  }

  IndexableColumn* Find(Oid oid, std::string_view name) const {
    const auto it = _by_name.find(name);
    return it != _by_name.end() && (oid == 0 || it->second->oid == oid)
             ? it->second
             : nullptr;
  }

  Element Take(const ParsedExpression& parsed) {
    auto stored = Store(StoredPlace::IndexKey, parsed);
    Element element{.type = std::move(stored.types.front())};
    const auto* name = AsColumn(*stored.tree);
    if (!name) {
      element.label = stored.tree->ToString();
      element.expression = std::move(stored.tree);
      return element;
    }
    const auto& column = *Find(name->column, name->GetColumnName());
    element.label = column.name;
    if (!column.by_name) {
      element.column = column.oid;
      element.is_virtual = column.is_virtual;
      return element;
    }
    auto reference =
      std::make_shared<ColumnRefExpression>(Identifier{column.name});
    reference->column = column.oid;
    element.expression = std::move(reference);
    return element;
  }

  void AddIncluded(Element element, const sdb::catalog::Options& options) {
    IncludedColumn included{
      .column = element.column,
      .expression = std::move(element.expression),
    };
    sdb::connector::ReadIncludedOptions(_binder.context, element.label,
                                        element.type, options, included);
    _definition.included.push_back(std::move(included));
  }

  Oid FindDictionary(const QualifiedName& name, std::string_view label) {
    const auto& view = _binder.View();
    const auto schema = _relation.header.parent;
    const Object* dictionary = nullptr;
    if (!name.IsQualified()) {
      dictionary = view.Holding(view.VersionOf(schema).Find(
                                  {schema, NameSet::Dictionaries, name.name}))
                     .get();
    }
    if (!dictionary) {
      dictionary = _binder.GetLookup().Find(NameSet::Dictionaries,
                                            Asked{.name = name});
    }
    if (!dictionary) {
      const bool builtin =
        !name.IsQualified() && absl::c_linear_search(kBuiltinMethods, name.name);
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("Unknown opclass '", name.ToString(), "' on column '", label,
                "': no text dictionary by that name in schema '",
                view.Get(schema).header.name, "'"),
        ERR_HINT(builtin ? absl::StrCat("'", name.name,
                                        "' is a built-in opclass; use the "
                                        "options form '",
                                        name.name, " (...)'")
                         : ""));
    }
    const auto oid = dictionary->header.oid;
    if (!_session_object && sdb::catalog::IsSession(oid)) {
      _session_object = dictionary;
    }
    return oid;
  }

  Binder& _binder;
  const Object& _relation;
  const Object& _index;
  IndexDefinition& _definition;
  std::vector<IndexableColumn> _columns;
  irs::containers::FlatHashMap<std::string_view, IndexableColumn*> _by_name;
  const Object* _session_object = nullptr;
  bool _plain;
};

NewObject MakeIndex(Binder& binder, const CreateIndexInfo& info,
                    const Object& relation) {
  const bool plain = IsPlain(info);
  const bool of_view = relation.header.kind == Kind::View;
  const bool temporary = sdb::catalog::IsSession(relation.header.oid);
  if (of_view && info.unique) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("unique indexes on views are not supported"));
  }
  Change change{binder.context, binder.GetRunScope().get()};
  auto definition = std::make_shared<IndexDefinition>();
  Object index{
    .header = NewHeader(change, Kind::Index, change.NewOid(temporary),
                        relation.header.oid, std::string{info.name.name}),
    .definition = definition,
  };
  auto settings =
    sdb::catalog::NewIndexSettings(binder.context, info.options, of_view);
  definition->options = std::move(settings.options);
  definition->tablespace =
    TablespaceFor(binder, info.tablespace, binder.View().PlaceOf(relation),
                  temporary ? "temporary objects cannot be placed in a "
                              "tablespace"
                            : "");
  definition->unique = info.unique;
  IndexBuilder builder{binder, relation, index, *definition, plain};
  for (const auto& key : info.keys) {
    builder.AddKey(key);
  }
  for (const auto& column : info.included) {
    builder.AddIncluded(column);
  }
  if (info.predicate) {
    builder.SetPredicate(*info.predicate);
  }
  builder.Finish();
  definition->form =
    sdb::connector::MakeIndexForm(change, relation, *definition);
  NewObject created{
    .object = std::move(index),
    .on_conflict = info.on_conflict,
  };
  if (settings.refresh_ms != 0) {
    created.together.push_back(
      MakeRefreshJob(change, created.object, settings.refresh_ms));
  }
  return created;
}

void KeepSources(ClientContext& context, const Object& relation,
                 const IndexDefinition& index) {
  auto& transaction = context.Transaction();
  transaction.ComputedFrom(relation);
  const auto keep = [&](Oid oid) {
    if (const auto& source = context.View().Holding(oid)) {
      transaction.ComputedFrom(*source);
    }
  };
  absl::c_for_each(index.used, keep);
  for (const auto& key : index.keys) {
    keep(key.dictionary);
  }
}

void BuildOnTable(ClientContext& context, const Object& table,
                  std::span<const Object* const> indexes,
                  ProgressMetrics& progress) {
  sdb::search::LayoutChange layout;
  layout.indexes.reserve(indexes.size());
  for (const auto* index : indexes) {
    KeepSources(context, table, index->As<IndexDefinition>());
    layout.indexes.push_back(std::make_shared<const Object>(*index));
  }
  sdb::connector::RewriteTable(context, table, layout, {}, &progress);
  for (const auto& index : layout.indexes) {
    if (index->As<IndexDefinition>().unique) {
      context.Transaction().Writes().VerifyUniqueKey(
        context, table,
        sdb::search::UniqueKeyOf(*index, table.As<TableDefinition>()));
    }
  }
}

void CreateAndBuild(ClientContext& context, const RunScope* scope,
                    const NewObject& created) {
  auto& progress = sdb::ConnectionContext::Get(context).Progress();
  progress.SetCommand(sdb::pg::ProgressCommand::CreateIndex);
  progress.SetPhase(CreatePhase::Initializing);
  Change change{context, scope};
  const auto& relation = change.Get(created.object.header.parent);
  ProgressMetrics::Set(progress.relid, relation.header.oid);
  const auto* index = Create(change, created);
  if (!index) {
    std::move(change).Apply();
    return;
  }
  progress.SetPhase(CreatePhase::BuildingIndex);
  if (relation.header.kind == Kind::Table) {
    BuildOnTable(context, relation, {&index, 1}, progress);
    std::move(change).Apply();
  } else {
    KeepSources(context, relation, index->As<IndexDefinition>());
    std::move(change).Apply();
    sdb::connector::FillIndex(context, context.View().Get(index->header.oid));
  }
  progress.SetPhase(CreatePhase::Committing);
  SDB_IF_FAILURE("crash_before_finish_creation") { SDB_IMMEDIATE_ABORT(); }
  progress.SetPhase(CreatePhase::Finalizing);
  SDB_WAIT_ON_FAILURE("pause_create_index_before_commit");
  SDB_IF_FAILURE("crash_before_commit") { SDB_IMMEDIATE_ABORT(); }
}

void BuildAgain(Change& change, Oid table, std::span<const Oid> indexes) {
  auto& context = change.Context();
  auto& progress = sdb::ConnectionContext::Get(context).Progress();
  progress.SetCommand(sdb::pg::ProgressCommand::Reindex);
  progress.SetPhase(sdb::pg::progress_phase::Reindex::Refreshing);
  ProgressMetrics::Set(progress.relid, table);
  const auto& of = change.Get(table);
  std::vector<const Object*> rebuilt;
  rebuilt.reserve(indexes.size());
  for (const auto oid : indexes) {
    const auto& index = change.Get(oid);
    auto definition =
      std::make_shared<IndexDefinition>(index.As<IndexDefinition>());
    definition->form = sdb::connector::MakeIndexForm(change, of, *definition);
    rebuilt.push_back(&change.Put(index, std::move(definition)));
  }
  BuildOnTable(context, of, rebuilt, progress);
}

}  // namespace

BoundStatement BindCreateIndex(Binder& binder, CreateIndexInfo& info) {
  if (info.temporary) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Temporary indexes are not supported"));
  }
  const ObjectName name{info.relation};
  auto found = FindTarget(binder, {
                                    .type = ObjectType::Table,
                                    .name = name,
                                    .use = AclMode::Own,
                                    .any_relation = true,
                                  });
  if (found.server) {
    return SendToServer(binder, kCreateIndex, *found.server,
                        std::move(found.path),
                        std::make_unique<CreateStatement>(info.Copy()));
  }
  const auto& relation = *found.object;
  if (relation.header.kind != Kind::Table &&
      relation.header.kind != Kind::View) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("cannot create index on relation \"",
                            relation.header.name, "\""),
                    ERR_DETAIL("This operation is not supported for ",
                               sdb::catalog::NounOf(relation), "s."));
  }
  if (auto skipped = SkipExisting(binder, kCreateIndex, info,
                                  relation.header.parent)) {
    return *std::move(skipped);
  }
  Writes(binder, relation.header.oid);
  return BindRun(binder, kCreateIndex,
                 [created = MakeIndex(binder, info, relation),
                  scope = binder.GetRunScope()](ClientContext& context) {
                   CreateAndBuild(context, scope.get(), created);
                 });
}

BoundStatement BindAlterIndex(Binder& binder, AlterIndexInfo& info) {
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kAlterIndex, found, info)) {
    return *std::move(elsewhere);
  }
  const auto& index = *found.object;
  if (found.part != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("the index of a constraint has no options"));
  }
  auto& context = binder.context;
  const auto& relation = binder.View().Get(index.header.parent);
  const bool of_view = relation.header.kind == Kind::View;
  std::optional<uint32_t> refresh;
  if (const auto it = info.set.find(sdb::kReindexIntervalSetting);
      it != info.set.end()) {
    refresh = sdb::catalog::RefreshInterval(context, &it->second, of_view);
  }
  auto definition =
    std::make_shared<IndexDefinition>(index.As<IndexDefinition>());
  auto& options = definition->options;
  for (const auto& [name, value] : info.set) {
    if (name != sdb::kReindexIntervalSetting) {
      sdb::catalog::SetIndexOption(context, options, name, value, of_view);
    }
  }
  for (const auto& name : info.reset) {
    if (name == sdb::kReindexIntervalSetting) {
      refresh = sdb::catalog::RefreshInterval(context, nullptr, of_view);
    } else {
      sdb::catalog::ResetIndexOption(context, options, name, of_view);
    }
  }
  return BindChange(
    binder, kAlterIndex,
    [oid = index.header.oid, refresh, before = index.definition,
     after = std::move(definition)](Change& change) {
      const auto& now = change.Get(oid);
      if (now.definition != before) {
        sdb::catalog::ThrowConcurrentUpdate(now.header.name);
      }
      if (after->options != now.As<IndexDefinition>().options) {
        change.Put(now, after);
      }
      if (refresh) {
        SetRefreshInterval(change, now, *refresh);
      }
    });
}

BoundStatement Binder::Bind(ReindexStatement& statement) {
  const ObjectName name{statement.name};
  const auto found = FindTarget(
    *this,
    {
      .type = statement.of_table ? ObjectType::Table : ObjectType::Index,
      .name = name,
      .use = AclMode::Maintain,
    });
  if (found.server) {
    sdb::catalog::ThrowRemoteCannot(*found.server, "rebuild an index");
  }
  const auto& object = *found.object;
  const auto oid = object.header.oid;
  Writes(*this, oid);
  auto table = oid;
  std::vector<Oid> indexes;
  std::string notice;
  if (object.header.kind == Kind::Index) {
    table = object.header.parent;
    indexes.push_back(oid);
  } else if (statement.of_table) {
    View().VersionOf(oid).ForEachIndex(oid, [&](const Object& index) {
      indexes.push_back(index.header.oid);
    });
    if (indexes.empty() &&
        !absl::c_any_of(object.As<TableDefinition>().constraints,
                        &sdb::catalog::Constraint::IsKey)) {
      notice = absl::StrCat("table \"", object.header.name,
                            "\" has no indexes to reindex");
    }
  }
  return BindRun(
    *this, kReindex,
    [table, indexes = std::move(indexes), notice = std::move(notice),
     concurrently = statement.concurrently,
     scope = GetRunScope()](ClientContext& context) {
      if (concurrently) {
        sdb::ConnectionContext::Get(context).PreventInTransactionBlock(
          "REINDEX CONCURRENTLY");
      }
      Change change{context, scope.get()};
      if (change.Get(table).header.kind == Kind::View) {
        sdb::connector::RefreshIndex(context, indexes.front());
        return;
      }
      if (!indexes.empty()) {
        BuildAgain(change, table, indexes);
      }
      if (!notice.empty()) {
        change.Notice(notice);
      }
      std::move(change).Apply();
    });
}

}  // namespace duckdb
