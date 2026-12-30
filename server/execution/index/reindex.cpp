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

#include "server/execution/index/reindex.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/user_settings.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/mapping.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/app/run_history.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/catalog/system/listing.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/index/reindex_removes.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/index/equality_deletes.hpp"
#include "server/planner/index/form.hpp"
#include "server/planner/index/rows.hpp"
#include "server/planner/index/view_fast_path.hpp"
#include "server/remote/iceberg/planning/multi_file_list.hpp"
#include "server/remote/plan.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/progress/registry.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/settings/settings.hpp"
#include "server/storage/file_manifest.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

enum class RefreshAction : uint8_t {
  UpToDate,
  Delta,
  Rebuild,
};

}  // namespace
}  // namespace sdb::connector
namespace magic_enum {

template<>
[[maybe_unused]] constexpr customize::customize_t
customize::enum_name<sdb::connector::RefreshAction>(
  sdb::connector::RefreshAction action) noexcept {
  switch (action) {
    using enum sdb::connector::RefreshAction;
    case UpToDate:
      return "up_to_date";
    case Delta:
      return "delta";
    case Rebuild:
      return "rebuild";
  }
  return default_tag;
}

}  // namespace magic_enum
namespace sdb::connector {
namespace {

using catalog::IndexDefinition;
using catalog::Object;
using catalog::ViewDefinition;
using duckdb::Col;
using search::FileManifest;

struct Refreshed {
  RefreshAction action = RefreshAction::Rebuild;
  int64_t added = 0;
  int64_t changed = 0;
  int64_t removed = 0;
  int64_t rescanned = 0;
};

struct ReindexRun {
  catalog::Oid place_oid = 0;
  catalog::Oid index_oid = 0;
  std::string place;
  std::string schema;
  std::string name;
  bool manual = false;
  duckdb::timestamp_t start;
  duckdb::timestamp_t finish;
  std::optional<Refreshed> done;
  std::string error;
};

utils::RunHistory<ReindexRun>& History() {
  static auto& history = *new utils::RunHistory<ReindexRun>;
  return history;
}

size_t HistorySize() {
  return duckdb::Settings::Get<"sdb_reindex_history_size", uint64_t>(
    irs::Runtime::Get().Config());
}

void Record(ReindexRun run) {
  run.finish = duckdb::Timestamp::GetCurrentTimestamp();
  History().Add(std::move(run), HistorySize());
}

const std::shared_ptr<search::Store> StoreOf(const Object& index) {
  return std::static_pointer_cast<search::Store>(index.running);
}

class ReadsCurrentFiles final {
 public:
  explicit ReadsCurrentFiles(duckdb::ClientContext& context)
    : _settings{context.config.user_settings}, _kept{_settings} {
    _settings.Set(duckdb::EnableHTTPMetadataCacheSetting::SettingIndex,
                  duckdb::Value::BOOLEAN(false));
    _settings.Set(duckdb::ValidateExternalFileCacheSetting::SettingIndex,
                  duckdb::Value{"VALIDATE_ALL"});
  }
  ReadsCurrentFiles(const ReadsCurrentFiles&) = delete;
  ReadsCurrentFiles& operator=(const ReadsCurrentFiles&) = delete;
  ~ReadsCurrentFiles() { _settings = std::move(_kept); }

 private:
  duckdb::LocalUserSettings& _settings;
  duckdb::LocalUserSettings _kept;
};

struct NextFiles {
  std::shared_ptr<const FileManifest> manifest;
  uint64_t first_id = 0;
};

bool HoldsOtherFields(const search::IcebergTableColumns& indexed,
                      const search::IcebergTableColumns& now) {
  return indexed.columns.empty() != now.columns.empty() ||
         absl::c_any_of(indexed.columns, [&](const auto& column) {
           const auto* same_name = now.Find(column.name);
           return same_name && !duckdb::Value::NotDistinctFrom(
                                 same_name->identifier, column.identifier);
         });
}

NextFiles NumberFiles(const FileManifest& manifest, const Source& source,
                      FileDiff& files) {
  auto next = std::make_shared<FileManifest>();
  next->version = files.version;
  next->table = source.table;
  next->entries.reserve(manifest.entries.size() + files.scan.size());
  const irs::TrackedFlatHashSet<uint64_t> removed{files.del_files.begin(),
                                                  files.del_files.end()};
  uint64_t first_id = 0;
  for (const auto& [id, entry] : manifest.entries) {
    if (!removed.contains(id)) {
      first_id = std::max(first_id, id + 1);
      next->entries.emplace(id, entry);
    }
  }
  for (auto& entry : files.scan) {
    entry.file_id += first_id;
    next->entries.emplace(entry.file_id, entry);
  }
  return {.manifest = std::move(next), .first_id = first_id};
}

void ScanCoveredAgain(FileDiff& files, IcebergObserve& observe) {
  irs::TrackedFlatHashSet<uint64_t> covered;
  covered.reserve(observe.eq_covered.size());
  for (auto& file : observe.eq_covered) {
    covered.insert(file.file_id);
    files.del_files.push_back(file.file_id);
    files.scan.push_back(std::move(file.live));
  }
  observe.eq_covered.clear();
  std::erase_if(observe.del_masks, [&](const IcebergObserve::DeleteMask& mask) {
    return covered.contains(mask.file_id);
  });
  absl::c_sort(files.scan, [](const search::FileManifestEntry& left,
                              const search::FileManifestEntry& right) {
    return left.file_id < right.file_id;
  });
}

class Refresh final {
 public:
  Refresh(duckdb::ClientContext& context, const Object& index)
    : _context{context},
      _binder{duckdb::Binder::CreateBinder(context)},
      _planning{ConnectionContext::Get(context),
                _binder->GetStatementProperties()},
      _writes{ConnectionContext::Get(context).Transaction().Writes()},
      _index{&index},
      _view{ConnectionContext::Get(context).View().Get(index.header.parent)},
      _store{StoreOf(index)} {}

  std::optional<Refreshed> Run() {
    _writes.RegisterWriter(_store, *_index, false);
    auto source = LookAtSource();
    if (ComputeAgain()) {
      return Rebuild();
    }
    const auto read = _writes.Read(_context, *_store);
    if (!read.manifest) {
      return Rebuild();
    }
    const auto& manifest = *read.manifest;
    if (!source || (manifest.version != 0 && manifest.entries.empty() &&
                    read.version->LiveDocs() > 0)) {
      return Rebuild();
    }
    if (HoldsOtherFields(manifest.table, source->table)) {
      return Rebuild();
    }
    if (source->version != 0 && source->version == manifest.version) {
      if (source->table != manifest.table) {
        Record(manifest, *source);
      }
      return Refreshed{.action = RefreshAction::UpToDate};
    }
    source->files = ListSourceFiles(*source->list);
    SDB_PARK_ONCE_ON_FAILURE("pause_reindex_before_pass");
    if (!source->iceberg_list) {
      StatObserve observe{_context};
      return Follow(*source, manifest, observe);
    }
    if (manifest.version != 0 && source->version != 0 &&
        !SnapshotIsAncestor(*source->iceberg_list, manifest.version)) {
      auto done = Rebuild();
      done.rescanned = std::ssize(source->files);
      return done;
    }
    IcebergObserve observe{
      *source->iceberg_list,
      irs::utils::downCast<duckdb::MultiFileBindData>(*source->bind),
      manifest.version};
    return Follow(*source, manifest, observe);
  }

 private:
  std::optional<Source> LookAtSource() const {
    const auto resolve = [&] {
      return ResolveViewFastPath(_context, _view.As<ViewDefinition>(),
                                 _index->As<IndexDefinition>().options);
    };
    auto found = resolve();
    if (found && found->server != 0) {
      catalog::DescribeRemote(
        _context, ConnectionContext::Get(_context).View().Get(found->server),
        found->path, nullptr, catalog::NameSet::Relations, true);
      found = resolve();
    }
    const auto binder = duckdb::Binder::CreateBinder(_context, _binder.get());
    const auto rows = BindRowsOf(*binder, _view);
    const auto use = UseOfSource(*rows.plan);
    if (!found || !IsFilePkSpec(found->pk_spec) || !use.alone) {
      return std::nullopt;
    }
    found->supports_delta = found->supports_delta && use.row_by_row;
    Source source{.fast_path = *std::move(found)};
    source.bind = std::move(ScanOf(*rows.plan).bind_data);
    source.list = irs::utils::downCast<duckdb::MultiFileBindData>(*source.bind)
                    .file_list.get();
    source.iceberg_list =
      dynamic_cast<duckdb::IcebergMultiFileList*>(source.list);
    if (source.iceberg_list) {
      source.version = SnapshotOf(*source.list);
      source.table = TableColumnsOf(
        irs::utils::downCast<duckdb::MultiFileBindData>(*source.bind));
    }
    return source;
  }

  void Record(const FileManifest& manifest, const Source& source) {
    auto same = std::make_shared<FileManifest>(manifest);
    same->version = source.version;
    same->table = source.table;
    _writes.SetManifest(_store, std::move(same));
  }

  bool ComputeAgain() {
    const auto& definition = _index->As<IndexDefinition>();
    const auto& view = _view.As<ViewDefinition>();
    const auto source = ResolveViewFastPath(_context, view, definition.options);
    if (definition.form->query_number == view.query_number &&
        definition.form->remote_key ==
          (source ? source->remote_key : duckdb::LogicalType{})) {
      return false;
    }
    catalog::Change change{_context};
    auto after = std::make_shared<IndexDefinition>(definition);
    after->form = MakeIndexForm(change, _view, *after);
    change.Put(*_index, std::move(after));
    std::move(change).Apply();
    _index = &ConnectionContext::Get(_context).View().Get(_index->header.oid);
    return true;
  }

  Refreshed Rebuild() {
    _writes.AddSearchTruncate(_context, _store);
    FillIndex(_context, *_index);
    return {};
  }

  template<typename Observe>
  std::optional<Refreshed> Follow(const Source& source,
                                  const FileManifest& manifest,
                                  Observe& observe) {
    auto files = DiffListing(source, manifest, observe);
    Refreshed done{
      .action = RefreshAction::UpToDate,
      .added = files.added,
      .changed = files.changed,
      .removed = files.removed,
    };
    if (files.Empty()) {
      if (files.version != manifest.version || source.table != manifest.table) {
        Record(manifest, source);
      }
      return done;
    }
    if (!source.fast_path.supports_delta ||
        _index->As<IndexDefinition>().form->pk != search::PkColumnKind::Has) {
      Rebuild();
      done.action = RefreshAction::Rebuild;
      done.rescanned = std::ssize(source.files);
      return done;
    }
    irs::TrackedVector<FileRow> rows;
    irs::TrackedVector<IcebergObserve::DeleteMask> masks;
    if constexpr (std::is_same_v<Observe, IcebergObserve>) {
      if (!observe.eq_covered.empty() && !FindDeleted(source, observe, rows)) {
        ScanCoveredAgain(files, observe);
      }
      masks = std::move(observe.del_masks);
    } else {
      for (auto& file : files.scan) {
        FillFileTail(_context, source.fast_path, file);
      }
    }
    if (!Update(manifest, source, files, std::move(masks), std::move(rows))) {
      return std::nullopt;
    }
    done.action = RefreshAction::Delta;
    done.rescanned = std::ssize(files.scan) - files.added;
    return done;
  }

  bool FindDeleted(const Source& source, const IcebergObserve& observe,
                   irs::TrackedVector<FileRow>& rows) {
    auto condition = RowsDeletedByValue(observe, source.fast_path,
                                        _view.As<ViewDefinition>().columns);
    if (!condition) {
      return false;
    }
    if (!*condition) {
      return true;
    }
    duckdb::SelectNode select;
    for (const auto column : {kFileIndexColumn, kRowNumberColumn}) {
      select.select_list.push_back(
        std::make_unique<duckdb::ColumnRefExpression>(
          duckdb::Identifier{column}));
    }
    select.from_table = std::make_unique<duckdb::BaseTableRef>(
      catalog::Printer{ConnectionContext::Get(_context).View(), 0}.NameOf(
        *_index));
    select.where_clause = *std::move(condition);
    const auto binder = duckdb::Binder::CreateBinder(_context, _binder.get());
    binder->Enter(binder->ScopeAs(catalog::RoleAccess::System()));
    try {
      const auto result = ConnectionContext::Get(_context).RunBound(
        *binder, binder->Bind(select));
      while (const auto chunk = result->Fetch()) {
        const auto files = chunk->data[0].Values<uint64_t>();
        const auto numbers = chunk->data[1].Values<int64_t>();
        for (duckdb::idx_t i = 0; i != chunk->size(); ++i) {
          if (files[i].IsValid() && numbers[i].IsValid()) {
            rows.emplace_back(files[i].GetValue(), numbers[i].GetValue());
          }
        }
      }
      return true;
    } catch (const std::exception& e) {
      const duckdb::ErrorData error{e};
      if (error.Type() == duckdb::ExceptionType::INTERRUPT) {
        throw;
      }
      ConnectionContext::Get(_context).AddNotice(SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_WARNING),
        ERR_MSG("reindex \"", _index->header.name,
                "\": removing dead rows by key failed, falling back to a "
                "rescan: ",
                error.RawMessage())));
      rows.clear();
      return false;
    }
  }

  bool Update(const FileManifest& manifest, const Source& source,
              FileDiff& files,
              irs::TrackedVector<IcebergObserve::DeleteMask> masks,
              irs::TrackedVector<FileRow> rows) {
    const auto next = NumberFiles(manifest, source, files);
    const auto binder = duckdb::Binder::CreateBinder(_context, _binder.get());
    std::optional<IndexRows> added;
    if (!files.scan.empty()) {
      const ChangedFiles changed{
        .files = files.scan,
        .first_id = next.first_id,
        .version = files.version,
      };
      added = BindIndexRows(*binder, _view, *_index, &changed);
      if (!added) {
        return false;
      }
    }
    auto removed = ResolveRemoves(_writes.PinnedVersion(_context, *_store),
                                  std::move(files.del_files), std::move(masks),
                                  std::move(rows));
    if (!removed.Empty()) {
      SDB_PARK_ONCE_ON_FAILURE("reindex_delta_removes_resolved");
      _writes.AddRemoval(_context, _store, std::move(removed));
    }
    if (added) {
      ConnectionContext::Get(_context).RunBound(*binder,
                                                std::move(added->fill));
    }
    _writes.SetManifest(_store, next.manifest);
    return true;
  }

  duckdb::ClientContext& _context;
  const std::shared_ptr<duckdb::Binder> _binder;
  const ConnectionContext::PlanningGuard _planning;
  search::Writes& _writes;
  const Object* _index;
  const Object& _view;
  std::shared_ptr<search::Store> _store;
};

duckdb::LogicalType TimeType() { return duckdb::LogicalType::TIMESTAMP_TZ; }

duckdb::Value Time(duckdb::timestamp_t value) {
  return duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{value});
}

template<auto Member>
std::optional<int64_t> Files(const ReindexRun& run) {
  return run.done ? std::optional{(*run.done).*Member} : std::nullopt;
}

constexpr std::tuple kReindexRunColumns{
  Col{"database_name",
      [](const ReindexRun& run) -> const auto& { return run.place; }},
  Col{"schema_name",
      [](const ReindexRun& run) -> const auto& { return run.schema; }},
  Col{"index_name",
      [](const ReindexRun& run) -> const auto& { return run.name; }},
  Col{"trigger",
      [](const ReindexRun& run) -> std::string_view {
        return run.manual ? "manual" : "job";
      }},
  Col{"start_time", [](const ReindexRun& run) { return Time(run.start); },
      TimeType},
  Col{"finish_time", [](const ReindexRun& run) { return Time(run.finish); },
      TimeType},
  Col{"action",
      [](const ReindexRun& run) {
        return run.done ? std::optional{magic_enum::enum_name(run.done->action)}
                        : std::nullopt;
      }},
  Col{"files_added", Files<&Refreshed::added>},
  Col{"files_changed", Files<&Refreshed::changed>},
  Col{"files_removed", Files<&Refreshed::removed>},
  Col{"files_rescanned", Files<&Refreshed::rescanned>},
  Col{"error",
      [](const ReindexRun& run) { return run.done ? nullptr : &run.error; }},
};

duckdb::ListedRows<ReindexRun> ListReindexRuns(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& view = ConnectionContext::Get(context).View();
  const auto& role = catalog::RunRole(context, input.scope);
  catalog::Observer observer{view, role};
  std::vector<ReindexRun> rows;
  for (auto& run : History().Get(HistorySize())) {
    const auto& index = view.Find(run.index_oid);
    const auto& shown = index ? index : view.Find(run.place_oid);
    if (shown && observer.Sees(*shown) && (index || role.superuser)) {
      rows.push_back(std::move(run));
    }
  }
  return rows;
}

}  // namespace

void FillIndex(duckdb::ClientContext& context, const Object& index) {
  const auto binder = duckdb::Binder::CreateBinder(context);
  const ConnectionContext::PlanningGuard planning{
    ConnectionContext::Get(context), binder->GetStatementProperties()};
  auto rows = BindIndexRows(
    *binder, ConnectionContext::Get(context).View().Get(index.header.parent),
    index);
  SDB_ASSERT(rows);
  ConnectionContext::Get(context).RunBound(*binder, std::move(rows->fill));
  if (rows->manifest) {
    ConnectionContext::Get(context).Transaction().Writes().SetManifest(
      StoreOf(index), std::move(rows->manifest));
  }
}

void RefreshIndex(duckdb::ClientContext& context, catalog::Oid oid) {
  auto& connection = ConnectionContext::Get(context);
  auto& progress = connection.Progress();
  const auto& asked = ConnectionContext::Get(context).View().Get(oid);
  progress.SetCommand(pg::ProgressCommand::Reindex);
  progress.SetPhase(pg::progress_phase::Reindex::WaitingForReindex);
  pg::ProgressMetrics::Set(progress.relid, asked.header.parent);
  pg::ProgressMetrics::Set(progress.current_relid, oid);
  ConnectionContext::Get(context).Transaction().ClaimReindex(context, asked);
  progress.SetPhase(pg::progress_phase::Reindex::Refreshing);
  const auto& view = ConnectionContext::Get(context).View();
  const auto& index = view.Get(oid);
  const auto place = view.PlaceOf(index);
  const ReadsCurrentFiles current{context};
  ReindexRun run{
    .place_oid = place,
    .index_oid = oid,
    .place = place == 0 ? std::string{} : view.Get(place).header.name,
    .schema = view.Get(view.SchemaOf(index)).header.name,
    .name = index.header.name,
    .manual = connection.job_depth == 0,
    .start = duckdb::Timestamp::GetCurrentTimestamp(),
  };
  SDB_WAIT_ON_FAILURE("pause_reindex_claimed");
  std::optional<Refreshed> done;
  try {
    do {
      context.InterruptCheck();
      done =
        Refresh{context, ConnectionContext::Get(context).View().Get(oid)}.Run();
    } while (!done);
    context.InterruptCheck();
  } catch (const std::exception& ex) {
    duckdb::ErrorData error{ex};
    ConnectionContext::Get(context).NameTimeout(error);
    run.error = irs::pg::ToSqlError(error).errmsg;
    Record(std::move(run));
    throw;
  }
  ConnectionContext::Get(context).Transaction().AtEnd(
    [run = std::move(run), done = *done](bool committed) mutable {
      if (committed) {
        run.done = done;
      } else {
        run.error = "the transaction was rolled back";
      }
      Record(std::move(run));
    });
}

void RegisterReindexFunction(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(
    duckdb::ListingFunction<kReindexRunColumns, ListReindexRuns>(
      "sdb_reindex_runs"));
}

}  // namespace sdb::connector
