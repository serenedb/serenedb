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

#include "server/catalog/statement/index.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/dml/table_rewrite.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index/reindex.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/statement/create.hpp"
#include "server/parser/statement/reindex.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/planner/index/form.hpp"
#include "server/planner/index/options.hpp"
#include "server/planner/index/rows.hpp"
#include "server/planner/operator/build_index.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/progress/registry.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/file_manifest.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/writes.hpp"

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
using sdb::catalog::ObjectPtr;
using sdb::catalog::Oid;
using sdb::catalog::RunScope;
using sdb::catalog::StoredExpression;
using sdb::catalog::TableDefinition;
using sdb::catalog::ViewDefinition;
using sdb::pg::ProgressMetrics;
using CreatePhase = sdb::pg::progress_phase::CreateIndex;

namespace {

constexpr std::string_view kCreateIndex = "CREATE_INDEX";
constexpr std::string_view kAlterIndex = "ALTER_INDEX";
constexpr std::string_view kReindex = "REINDEX";

constexpr std::array kBuiltinMethods{
  sdb::catalog::kIncludedKeyMethod, sdb::catalog::kIvfKeyMethod,
  sdb::catalog::kHnswKeyMethod, sdb::catalog::kGeoKeyMethod};

struct IndexableColumn {
  Oid oid = 0;
  bool is_virtual = false;
  bool seen = false;
  std::string_view name;
  const LogicalType* type = nullptr;
};

std::vector<IndexableColumn> ColumnsOf(const Object& relation) {
  std::vector<IndexableColumn> result;
  if (const auto* table = relation.If<TableDefinition>()) {
    result.reserve(table->columns.size());
    for (const auto& column : table->columns) {
      result.push_back({
        .oid = column.oid,
        .is_virtual = column.content == Column::Content::Virtual,
        .name = column.name,
        .type = &column.type,
      });
    }
    return result;
  }
  const auto& columns = relation.As<ViewDefinition>().columns;
  result.reserve(columns.size());
  for (const auto& column : columns) {
    result.push_back({
      .oid = column.oid,
      .name = column.name,
      .type = &column.type,
    });
  }
  return result;
}

const ColumnRefExpression* AsColumn(const ParsedExpression& tree) {
  if (tree.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
    return nullptr;
  }
  const auto& column = downCast<ColumnRefExpression>(tree);
  return column.fields == 0 ? &column : nullptr;
}

enum class AccessMethod : uint8_t {
  Inverted,
  Plain,
  Spatial,
};

AccessMethod MethodOf(const CreateIndexInfo& info) {
  using enum AccessMethod;
  const auto& name = info.method;
  if (name == sdb::catalog::kInvertedIndexTypeName) {
    return Inverted;
  }
  if (name.empty() || name == "btree" || name == "art") {
    return Plain;
  }
  if (name == "gist" || name == "spgist") {
    return Spatial;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                  ERR_MSG("access method \"", name, "\" does not exist"));
}

bool IsShapeOpclass(std::string_view name) {
  static constexpr auto kNames = std::to_array<std::string_view>({
    "btree_geography_ops",
    "btree_geometry_ops",
    "gist_geography_ops",
    "gist_geometry_ops_2d",
    "gist_geometry_ops_nd",
    "spgist_geography_ops_nd",
    "spgist_geometry_ops_2d",
    "spgist_geometry_ops_3d",
    "spgist_geometry_ops_nd",
  });
  return absl::c_linear_search(kNames, name);
}

class IndexBuilder final {
 public:
  IndexBuilder(Binder& binder, const Object& relation, const Object& index,
               IndexDefinition& definition, std::string_view access,
               AccessMethod method)
    : _binder{binder},
      _relation{relation},
      _index{index},
      _definition{definition},
      _columns{ColumnsOf(relation)},
      _owner{binder.ScopeAs(binder.OwnerOf(relation)).run},
      _access{access},
      _method{method} {
    _by_name.Reserve(_columns.size());
    for (size_t i = 0; i < _columns.size(); ++i) {
      _by_name.Add(Identifier{_columns[i].name}, i);
    }
  }

  std::string AutomaticName(const CreateIndexInfo& info) const {
    std::vector<std::string> names;
    names.reserve(info.keys.size() + info.included.size());
    for (const auto* keys : {&info.keys, &info.included}) {
      for (const auto& key : *keys) {
        names.push_back(sdb::catalog::FirstFree(
          NameOf(*key.expression), [&](std::string_view name) {
            return absl::c_linear_search(names, name);
          }));
      }
    }
    return absl::StrCat(_relation.header.name, "_", absl::StrJoin(names, "_"),
                        "_idx");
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
    const bool is_shape = GeoType::IsGeo(element.type);
    if (_method == AccessMethod::Spatial && !is_shape) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("data type ",
                sdb::catalog::TypeName(
                  sdb::catalog::SessionLookup(_binder.context), element.type),
                " has no default operator class for access method \"", _access,
                "\""),
        ERR_HINT("GiST and SP-GiST indexes take columns of type geometry or "
                 "geography."));
    }
    if (parsed.options) {
      const auto method = parsed.opclass->ToString();
      if (!sdb::connector::IsVectorMethod(method) &&
          method != sdb::catalog::kGeoKeyMethod &&
          method != sdb::catalog::kPlainKeyMethod) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
          ERR_MSG("Unknown built-in opclass '", method, "' on '", element.label,
                  "' (known: ", absl::StrJoin(kBuiltinMethods, ", "), ")"));
      }
      key.method = method;
      key.options = *parsed.options;
    } else if (parsed.opclass && is_shape && IsGeo(*parsed.opclass)) {
      key.method = sdb::catalog::kGeoKeyMethod;
    } else if (parsed.opclass &&
               !(is_shape && IsShapeOpclass(parsed.opclass->name))) {
      sdb::connector::CheckTakesDictionary(element.label, element.type,
                                           parsed.opclass->name);
      key.dictionary = FindDictionary(*parsed.opclass, element);
    } else if (_method != AccessMethod::Inverted &&
               !sdb::connector::HasTermDictionary(element.type)) {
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
    auto stored = Store(StoredPlace::IndexPredicate, parsed);
    auto bound =
      sdb::connector::BindOverColumns(_binder.context, _relation, *stored.tree);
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
    _definition.predicate = std::move(stored.tree);
  }

  void Finish() {
    if (_method == AccessMethod::Spatial && _definition.keys.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
        ERR_MSG("access method \"", _access, "\" has nothing to index"),
        ERR_HINT("An element with ", sdb::catalog::kIncludedKeyMethod,
                 "() is only stored: list the shape once more without it."));
    }
    auto& used = _definition.used;
    irs::containers::SortUnique(used);
    if (_session_object && !sdb::catalog::IsSession(_index.header.oid)) {
      ThrowUsesTemporary(_binder, *_session_object,
                         absl::StrCat("index \"", _index.header.name, "\""));
    }
  }

 private:
  struct Element {
    Oid column = 0;
    bool is_virtual = false;
    StoredExpression expression;
    LogicalType type;
    std::string label;
  };

  static bool IsGeo(const QualifiedName& opclass) {
    return !opclass.IsQualified() &&
           opclass.name == sdb::catalog::kGeoKeyMethod;
  }

  static bool IsIncluded(const ParsedIndexKey& parsed) {
    return parsed.opclass && !parsed.opclass->IsQualified() &&
           parsed.opclass->name == sdb::catalog::kIncludedKeyMethod;
  }

  StoredExpressionTree Store(StoredPlace place,
                             const ParsedExpression& parsed) {
    auto stored = StoreTree(_binder, {.place = place, .holder = _index}, parsed,
                            _session_object);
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
    if (!AsColumn(*stored.tree)) {
      static_cast<void>(RowBinder::BindOfRow(
        _binder.context, _owner.get(), _relation, *stored.tree,
        LogicalType::ANY, RowBinder::kIndex));
    }
    _definition.used.append_range(stored.used);
    return stored;
  }

  std::string NameOf(const ParsedExpression& key) const {
    const auto* column = AsColumn(key);
    if (column && !column->IsQualified()) {
      if (const auto match = _by_name.Find(column->GetColumnName())) {
        return std::string{_columns[match.position].name};
      }
    }
    auto name = key.GetColumnName();
    return name == BaseExpression::ANONYMOUS_COLUMN_NAME ? "expr" : name;
  }

  IndexableColumn* Find(Oid oid, std::string_view name) {
    const auto match = _by_name.FindExactly(name);
    if (!match) {
      return nullptr;
    }
    auto& column = _columns[match.position];
    return oid == 0 || column.oid == oid ? &column : nullptr;
  }

  void RequireColumn(const ColumnRefExpression& written) const {
    if (written.IsQualified()) {
      return;
    }
    const auto& name = written.GetColumnName();
    const auto match = _by_name.Find(name);
    if (match || match.is_ambiguous) {
      return;
    }
    const sdb::catalog::LocalRelation relation{
      .version = &_binder.View().VersionOf(_relation.header.oid),
      .object = &_relation,
    };
    if (!absl::c_any_of(
          sdb::connector::VirtualColumnsOf(relation),
          [&](const auto& column) { return column.second.name == name; })) {
      ThrowNoColumn(name);
    }
  }

  [[noreturn]] void ThrowNoColumn(const Identifier& name) const {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("column \"", name, "\" does not exist"),
      ERR_HINT(sdb::catalog::CaseHint(
        _columns | std::views::transform(&IndexableColumn::name), name)));
  }

  Element Take(const ParsedExpression& parsed) {
    if (const auto* column = AsColumn(parsed)) {
      RequireColumn(*column);
    }
    auto stored = Store(StoredPlace::IndexKey, parsed);
    Element element{.type = std::move(stored.types.front())};
    const auto* name = AsColumn(*stored.tree);
    if (!name) {
      element.label = stored.tree->ToString();
      element.expression = std::move(stored.tree);
      return element;
    }
    const auto* column = Find(name->column, name->GetColumnName());
    if (!column) {
      ThrowNoColumn(name->GetColumnName());
    }
    element.label = column->name;
    element.column = column->oid;
    element.is_virtual = column->is_virtual;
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

  Oid FindDictionary(const QualifiedName& name, const Element& element) {
    const auto& view = _binder.View();
    const auto schema = _relation.header.parent;
    const Object* dictionary = nullptr;
    if (!name.IsQualified()) {
      dictionary = view
                     .Holding(view.VersionOf(schema).Find(
                       {schema, NameSet::Dictionaries, name.name}))
                     .get();
    }
    if (!dictionary) {
      dictionary =
        _binder.GetLookup().Find(NameSet::Dictionaries, Asked{.name = name});
    }
    if (!dictionary) {
      if (IsGeo(name)) {
        sdb::connector::RequireShapes(element.label, element.type);
      }
      const bool builtin = !name.IsQualified() &&
                           absl::c_linear_search(kBuiltinMethods, name.name);
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("Unknown opclass '", absl::StrJoin(name.Parts(), "."),
                "' on column '", element.label,
                "': no text dictionary by that name in schema '",
                view.Get(schema).header.name, "'"),
        ERR_HINT(builtin ? absl::StrCat("'", name.name,
                                        "' is a built-in opclass; use the "
                                        "options form '",
                                        name.name, " (...)'")
                         : ""));
    }
    const auto oid = dictionary->header.oid;
    if (!_session_object) {
      _session_object = SessionObjectOf(_binder.View(), {&oid, 1});
    }
    return oid;
  }

  Binder& _binder;
  const Object& _relation;
  const Object& _index;
  IndexDefinition& _definition;
  std::vector<IndexableColumn> _columns;
  NameIndex _by_name;
  std::shared_ptr<const RunScope> _owner;
  const Object* _session_object = nullptr;
  std::string_view _access;
  AccessMethod _method;
};

NewObject MakeIndex(Binder& binder, const CreateIndexInfo& info,
                    const Object& relation) {
  const auto method = MethodOf(info);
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
  const auto without_tablespace = [&] -> std::string_view {
    if (temporary) {
      return "temporary objects cannot be placed in a tablespace";
    }
    if (!of_view) {
      return "an index on a table is stored with the table and cannot be "
             "placed in a tablespace";
    }
    return {};
  }();
  definition->tablespace =
    TablespaceFor(binder, info.tablespace, binder.View().PlaceOf(relation),
                  without_tablespace);
  definition->unique = info.unique;
  IndexBuilder builder{binder,      relation,    index,
                       *definition, info.method, method};
  if (index.header.name.empty()) {
    index.header.name = sdb::catalog::FreeRelationName(
      change, relation.header.parent, builder.AutomaticName(info));
  }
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

void KeepSources(ClientContext& context, const Object& view,
                 const IndexDefinition& index) {
  auto& transaction = sdb::ConnectionContext::Get(context).Transaction();
  transaction.ComputedFrom(view);
  for (const auto oid : index.used) {
    if (const auto& source =
          sdb::ConnectionContext::Get(context).View().Find(oid)) {
      transaction.ComputedFrom(*source);
    }
  }
}

void BuildOnTable(ClientContext& context, const Object& table,
                  std::span<const Object* const> indexes,
                  ProgressMetrics& progress) {
  sdb::search::LayoutChange layout;
  layout.indexes.reserve(indexes.size());
  for (const auto* index : indexes) {
    layout.indexes.push_back(std::make_shared<const Object>(*index));
  }
  sdb::connector::RewriteTable(context, table, layout, {}, &progress);
  for (const auto& index : layout.indexes) {
    if (index->As<IndexDefinition>().unique) {
      sdb::ConnectionContext::Get(context)
        .Transaction()
        .Writes()
        .VerifyUniqueKey(
          context, table,
          sdb::search::UniqueKeyOf(*index, table.As<TableDefinition>()));
    }
  }
}

ProgressMetrics& StartBuild(ClientContext& context, const NewObject& created) {
  auto& progress = sdb::ConnectionContext::Get(context).Progress();
  progress.SetCommand(sdb::pg::ProgressCommand::CreateIndex);
  progress.SetPhase(CreatePhase::Initializing);
  ProgressMetrics::Set(progress.relid, created.object.header.parent);
  return progress;
}

void FinishBuild(ClientContext& context) {
  auto& progress = sdb::ConnectionContext::Get(context).Progress();
  progress.SetPhase(CreatePhase::Committing);
  SDB_IF_FAILURE("crash_before_finish_creation") { SDB_IMMEDIATE_ABORT(); }
  progress.SetPhase(CreatePhase::Finalizing);
  SDB_WAIT_ON_FAILURE("pause_create_index_before_commit");
  SDB_IF_FAILURE("crash_before_commit") { SDB_IMMEDIATE_ABORT(); }
}

void CreateOnTable(ClientContext& context, const RunScope* scope,
                   const NewObject& created) {
  auto& progress = StartBuild(context, created);
  Change change{context, scope};
  const auto& table = change.Get(created.object.header.parent);
  const auto* index = Create(change, created);
  if (index) {
    progress.SetPhase(CreatePhase::BuildingIndex);
    BuildOnTable(context, table, {&index, 1}, progress);
  }
  std::move(change).Apply();
  if (index) {
    FinishBuild(context);
  }
}

class CreateOnView final : public Command {
 public:
  CreateOnView(NewObject created,
               std::shared_ptr<const sdb::search::FileManifest> manifest,
               std::shared_ptr<const RunScope> scope)
    : _created{std::move(created)},
      _manifest{std::move(manifest)},
      _scope{std::move(scope)} {}

  std::string_view Name() const noexcept final { return kCreateIndex; }

  std::unique_ptr<GlobalSinkState> Begin(ClientContext& context) const final {
    auto& progress = StartBuild(context, _created);
    Change change{context, _scope.get()};
    const auto& view = change.Get(_created.object.header.parent);
    if (const auto* index = Create(change, _created)) {
      progress.SetPhase(CreatePhase::BuildingIndex);
      KeepSources(context, view, index->As<IndexDefinition>());
    }
    std::move(change).Apply();
    return nullptr;
  }

  void Run(ClientContext& context, GlobalSinkState*) const final {
    const auto& index = sdb::ConnectionContext::Get(context).View().Find(
      _created.object.header.oid);
    if (!index) {
      return;
    }
    if (_manifest) {
      sdb::ConnectionContext::Get(context).Transaction().Writes().SetManifest(
        std::static_pointer_cast<sdb::search::Store>(index->running),
        _manifest);
    }
    FinishBuild(context);
  }

 private:
  NewObject _created;
  std::shared_ptr<const sdb::search::FileManifest> _manifest;
  std::shared_ptr<const RunScope> _scope;
};

BoundStatement BuildOnView(Binder& binder, const Object& view,
                           NewObject created) {
  auto rows = sdb::connector::BindIndexRows(binder, view, created.object);
  SDB_ASSERT(rows);
  downCast<LogicalBuildIndex>(*rows->fill.plan).command =
    std::make_unique<CreateOnView>(
      std::move(created), std::move(rows->manifest), binder.GetRunScope());
  auto& properties = binder.GetStatementProperties();
  properties.return_type = StatementReturnType::NOTHING;
  properties.result_eagerness = ResultEagerness::FORCED;
  properties.always_require_rebind = true;
  return std::move(rows->fill);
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

struct Rebuild {
  Oid relation = 0;
  std::vector<Oid> indexes;
};

struct Reindex {
  std::vector<Rebuild> rebuilds;
  std::string notice;
};

void AddRebuild(const sdb::catalog::CatalogView& view, const Object& relation,
                std::vector<Rebuild>& rebuilds) {
  const auto oid = relation.header.oid;
  std::vector<Oid> indexes;
  view.VersionOf(oid).ForEachIndex(
    oid, [&](const Object& index) { indexes.push_back(index.header.oid); });
  if (!indexes.empty()) {
    rebuilds.push_back({oid, std::move(indexes)});
  }
}

void AddSchema(const sdb::catalog::CatalogView& view, const Object& schema,
               std::vector<Rebuild>& rebuilds) {
  view.ForEachIn(schema.header.oid, NameSet::Relations,
                 [&](std::string_view, const ObjectPtr& relation) {
                   AddRebuild(view, *relation, rebuilds);
                 });
}

void RequireOwner(Binder& binder, const Object& container) {
  const auto& role = binder.CheckAs();
  if (!role.Uses(RoleCapability::Maintain)) {
    Check(binder.View(), role, container, AclMode::Own).Require();
  }
}

const Object& SoughtByReindex(Binder& binder, const ReindexStatement& statement,
                              ObjectType type, AclMode use) {
  const ObjectName written{statement.name};
  const auto found =
    FindTarget(binder, {.type = type, .name = written, .use = use});
  if (found.server) {
    sdb::catalog::ThrowRemoteCannot(*found.server, "rebuild an index");
  }
  return *found.object;
}

const Object& IndexToRebuild(Binder& binder,
                             const ReindexStatement& statement) {
  if (!statement.reference) {
    return SoughtByReindex(binder, statement, ObjectType::Index,
                           AclMode::Maintain);
  }
  const auto& name = statement.name;
  const auto index =
    binder.GetRelation(name, statement.reference,
                       {
                         .place = name.place.GetIdentifierName(),
                         .schema = name.schema.GetIdentifierName(),
                         .name = name.name.GetIdentifierName(),
                       },
                       {});
  return *std::get<sdb::catalog::LocalRelation>(index).object;
}

Reindex RebuildsOf(Binder& binder, const ReindexStatement& statement) {
  const auto& view = binder.View();
  Reindex reindex;
  auto& rebuilds = reindex.rebuilds;
  switch (statement.scope) {
    case ReindexScope::INDEX: {
      const auto& index = IndexToRebuild(binder, statement).header;
      if (index.kind == Kind::Index) {
        rebuilds.push_back({index.parent, {index.oid}});
      }
      break;
    }
    case ReindexScope::TABLE: {
      const auto& table = SoughtByReindex(binder, statement, ObjectType::Table,
                                          AclMode::Maintain);
      AddRebuild(view, table, rebuilds);
      if (rebuilds.empty() &&
          absl::c_none_of(table.As<TableDefinition>().constraints,
                          std::mem_fn(&sdb::catalog::Constraint::IsKey))) {
        reindex.notice = absl::StrCat("table \"", table.header.name,
                                      "\" has no indexes to reindex");
      }
      break;
    }
    case ReindexScope::SCHEMA: {
      const auto& schema = SoughtByReindex(
        binder, statement, ObjectType::Schema, AclMode::NoRights);
      RequireOwner(binder, schema);
      AddSchema(view, schema, rebuilds);
      break;
    }
    case ReindexScope::DATABASE:
    case ReindexScope::SYSTEM: {
      const auto& database = CurrentDatabase(binder, kReindex);
      const auto& name = statement.name.name.GetIdentifierName();
      if (!name.empty() && name != database.header.name) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("can only reindex the currently open database"));
      }
      RequireOwner(binder, database);
      if (statement.scope == ReindexScope::DATABASE) {
        view.ForEachIn(database.header.oid, NameSet::Schemas,
                       [&](std::string_view, const ObjectPtr& schema) {
                         AddSchema(view, *schema, rebuilds);
                       });
      }
      break;
    }
  }
  return reindex;
}

std::string_view RunsAlone(const ReindexStatement& statement) {
  if (statement.concurrently) {
    return "REINDEX CONCURRENTLY";
  }
  switch (statement.scope) {
    case ReindexScope::INDEX:
    case ReindexScope::TABLE:
      return {};
    case ReindexScope::SCHEMA:
      return "REINDEX SCHEMA";
    case ReindexScope::DATABASE:
      return "REINDEX DATABASE";
    case ReindexScope::SYSTEM:
      return "REINDEX SYSTEM";
  }
  SDB_UNREACHABLE();
}

}  // namespace

void CopyIndexes(ClientContext& context, const RunScope* scope, Oid table,
                 std::span<const CopiedIndex> indexes) {
  for (const auto& index : indexes) {
    const auto binder = BinderToRun(context, scope);
    auto created = MakeIndex(*binder, index.info, binder->View().Get(table));
    created.object.header.comment = index.comment;
    CreateOnTable(context, scope, created);
  }
}

BoundStatement BindCreateIndex(Binder& binder, CreateIndexInfo& info) {
  const ObjectName name{info.relation};
  auto found = FindTarget(binder, {
                                    .type = ObjectType::Table,
                                    .any_relation = true,
                                    .name = name,
                                    .use = AclMode::Own,
                                  });
  if (found.server) {
    return SendToServer(binder, kCreateIndex, *found.server,
                        std::move(found.path),
                        std::make_unique<CreateStatement>(info.Copy()));
  }
  const auto& relation = *found.object;
  const auto kind = relation.header.kind;
  if (kind == Kind::Index || kind == Kind::Type) {
    sdb::catalog::ThrowCannotOpen(relation.header.name, kind);
  }
  if (kind != Kind::Table && kind != Kind::View) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("cannot create index on relation \"", relation.header.name, "\""),
      ERR_DETAIL(sdb::catalog::NotSupportedFor(kind)));
  }
  if (info.name.empty() &&
      info.on_conflict != OnCreateConflict::ERROR_ON_CONFLICT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("CREATE INDEX with IF NOT EXISTS or OR REPLACE needs the name of "
              "the index"));
  }
  const auto& view = binder.View();
  Check(view, binder.CheckAs(), view.Get(relation.header.parent),
        AclMode::Create)
    .Require();
  if (auto skipped =
        SkipExisting(binder, kCreateIndex, info, relation.header.parent)) {
    return *std::move(skipped);
  }
  Writes(binder, relation.header.oid);
  auto created = MakeIndex(binder, info, relation);
  if (kind == Kind::View) {
    return BuildOnView(binder, relation, std::move(created));
  }
  return BindRun(binder, kCreateIndex,
                 [created = std::move(created),
                  scope = binder.GetRunScope()](ClientContext& context) {
                   CreateOnTable(context, scope.get(), created);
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
  if (const auto it = info.set.find(ReindexIntervalSetting::Name);
      it != info.set.end()) {
    refresh = sdb::catalog::RefreshInterval(context, &it->second, of_view);
  }
  auto definition =
    std::make_shared<IndexDefinition>(index.As<IndexDefinition>());
  auto& options = definition->options;
  for (const auto& [name, value] : info.set) {
    if (name != ReindexIntervalSetting::Name) {
      sdb::catalog::SetIndexOption(context, options, name, value, of_view);
    }
  }
  for (const auto& name : info.reset) {
    if (name == ReindexIntervalSetting::Name) {
      refresh = sdb::catalog::RefreshInterval(context, nullptr, of_view);
    } else {
      sdb::catalog::ResetIndexOption(context, options, name, of_view);
    }
  }
  return BindChange(binder, kAlterIndex,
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
  return BindRun(
    *this, kReindex,
    [reindex = RebuildsOf(*this, statement), alone = RunsAlone(statement),
     scope = GetRunScope()](ClientContext& context) {
      if (!alone.empty()) {
        sdb::ConnectionContext::Get(context).PreventInTransactionBlock(alone);
      }
      for (const auto& [relation, indexes] : reindex.rebuilds) {
        context.InterruptCheck();
        Change change{context, scope.get()};
        if (change.Get(relation).header.kind == Kind::View) {
          for (const auto index : indexes) {
            sdb::connector::RefreshIndex(context, index);
          }
          continue;
        }
        BuildAgain(change, relation, indexes);
        std::move(change).Apply();
      }
      if (!reindex.notice.empty()) {
        Change change{context, scope.get()};
        change.Notice(reindex.notice);
        std::move(change).Apply();
      }
    });
}

}  // namespace duckdb
