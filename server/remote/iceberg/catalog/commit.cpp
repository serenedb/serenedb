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

#include "server/remote/iceberg/catalog/commit.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/functional/overload.h>
#include <absl/random/random.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cstdint>
#include <optional>
#include <tuple>
#include <utility>
#include <variant>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/catalog/manifests.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/rest/commit_transaction_request.hpp"
#include "server/remote/iceberg/utils.hpp"

namespace sdb::remote {
namespace {

namespace api = duckdb::rest_api_objects;

using duckdb::IcebergManifestContentType;
using duckdb::IcebergManifestListEntry;
using duckdb::IcebergSnapshotOperationType;

struct Retry {
  static Retry Of(duckdb::ClientContext& context,
                  const duckdb::IcebergTableMetadata& metadata) {
    const auto wait = [&](std::string_view property, int64_t otherwise) {
      return absl::Milliseconds(
        NumberOf(context, metadata, property, otherwise, 1));
    };
    return {
      .times = NumberOf(context, metadata, "commit.retry.num-retries", 4, 0),
      .shortest = wait("commit.retry.min-wait-ms", 100),
      .longest = wait("commit.retry.max-wait-ms", 60'000),
      .total = wait("commit.retry.total-timeout-ms", 1'800'000),
    };
  }

  void Join(const Retry& other) {
    times = std::max(times, other.times);
    shortest = std::min(shortest, other.shortest);
    longest = std::max(longest, other.longest);
    total = std::max(total, other.total);
  }

  int64_t times;
  absl::Duration shortest;
  absl::Duration longest;
  absl::Duration total;
};

class Backoff {
 public:
  Backoff(duckdb::ClientContext& context, const Retry& retry)
    : _context{context}, _retry{retry}, _last{retry.shortest} {}

  bool Again() {
    if (_attempts++ >= _retry.times) {
      return false;
    }
    const auto from = std::min(_retry.shortest, _retry.longest);
    const auto to = std::clamp(_last * 3, from, _retry.longest);
    _last = from + (to - from) * absl::Uniform<double>(_random, 0.0, 1.0);
    if (_attempts > 1 && absl::Now() - _start + _last > _retry.total) {
      return false;
    }
    Pause(_context, _last);
    return true;
  }

 private:
  duckdb::ClientContext& _context;
  const Retry _retry;
  const absl::Time _start = absl::Now();
  absl::BitGen _random;
  absl::Duration _last;
  int64_t _attempts = 0;
};

bool OnlyAppended(const duckdb::IcebergTableMetadata& metadata, int64_t from,
                  int64_t to) {
  const auto first = metadata.FindSnapshotByIdInternal(from);
  const auto last = metadata.FindSnapshotByIdInternal(to);
  if (!first || !last || !first->sequence_number || !last->sequence_number) {
    return false;
  }
  return absl::c_all_of(metadata.snapshots, [&](const auto& known) {
    const auto& snapshot = known.second;
    return snapshot.sequence_number &&
           (*snapshot.sequence_number <= *first->sequence_number ||
            *snapshot.sequence_number > *last->sequence_number ||
            snapshot.operation == IcebergSnapshotOperationType::APPEND);
  });
}

void CheckDeletes(const IcebergChange& change) {
  const auto& metadata = change.Metadata();
  const auto scanned = change.Scanned();
  const auto now = metadata.current_snapshot_id;
  if (!scanned || !now || *scanned == *now || !change.Deletes()) {
    return;
  }
  if (absl::EqualsIgnoreCase(
        metadata.GetTableProperty(duckdb::WRITE_DELETE_ISOLATION_LEVEL),
        "snapshot") &&
      OnlyAppended(metadata, *scanned, *now)) {
    return;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
    ERR_MSG("DELETE on \"", change.Path().back(),
            "\" conflicts with a concurrent commit (scanned snapshot ",
            *scanned, ", now at ", *now, "); re-run the DELETE. Set '",
            duckdb::WRITE_DELETE_ISOLATION_LEVEL,
            "'='snapshot' to allow re-applying deletes over concurrent "
            "appends."));
}

class Stage final {
 public:
  Stage(duckdb::ClientContext& context, const IcebergChange& change,
        irs::TrackedVector<std::string>& written)
    : _change{change},
      _metadata{change.Metadata()},
      _files{duckdb::FileSystem::GetFileSystem(context)},
      _writer{context, _metadata, written},
      _parent{_metadata.GetLatestSnapshot().get()},
      _next_sequence_number{_metadata.last_sequence_number + 1} {}

  api::CommitTableRequest Request() {
    _request.requirements = _change.Requirements();
    auto& identifier = _request.identifier.emplace();
    identifier._namespace.value = absl::StrSplit(_change.Path().front(), '.');
    identifier.name = _change.Path().back();
    if (const auto* pending = _change.Pending()) {
      CheckDeletes(_change);
      _manifests = pending->base->entries;
      _next_row_id = pending->base->next_row_id;
      MergeManifests(_writer, _manifests);
    }
    for (const auto& step : _change.Steps()) {
      std::visit(
        absl::Overload{
          [&](const std::shared_ptr<const IcebergRows>& rows) { Add(*rows); },
          [&](const IcebergChange::Update& update) {
            _request.updates.push_back(update.Copy());
          },
        },
        step);
    }
    if (_latest) {
      _request.updates.push_back(PointMainTo(*_latest->snapshot_id));
    }
    return std::move(_request);
  }

  void PointTo(duckdb::IcebergTableMetadata& metadata) {
    metadata.current_snapshot_id = _latest->snapshot_id;
    metadata.last_sequence_number = *_latest->sequence_number;
    if (metadata.iceberg_version >= duckdb::kIcebergV3) {
      metadata.next_row_id = _next_row_id;
    }
    metadata.snapshot_log.emplace_back(*_latest->snapshot_id,
                                       _latest->timestamp_ms);
    metadata.snapshots.emplace(*_latest->snapshot_id, std::move(*_latest));
  }

 private:
  int64_t BytesOfFiles() {
    irs::TrackedVector<IcebergManifestListEntry*> manifests;
    manifests.reserve(_manifests.size());
    for (auto& manifest : _manifests) {
      manifests.push_back(&manifest);
    }
    LoadEntries(_writer.context, _metadata, manifests);
    int64_t bytes = 0;
    for (const auto& manifest : _manifests) {
      for (const auto& entry : manifest.GetManifestEntries()) {
        if (entry.status != duckdb::IcebergManifestEntryStatusType::DELETED) {
          bytes = duckdb::IcebergUtils::AddFileSizeChecked(
            bytes, entry.data_file.GetContentSizeInBytes());
        }
      }
    }
    return bytes;
  }

  void Carry(const IcebergRows& rows, duckdb::IcebergManifestList& list,
             duckdb::IcebergSnapshotMetrics& metrics) {
    const auto changes = [&](const IcebergManifestListEntry& manifest) {
      return rows.replaces_data ||
             (rows.replaces_vectors &&
              manifest.file.content == IcebergManifestContentType::DELETE);
    };
    irs::TrackedVector<IcebergManifestListEntry*> read;
    for (auto& manifest : _manifests) {
      if (changes(manifest)) {
        read.push_back(&manifest);
      }
    }
    LoadEntries(_writer.context, _metadata, read);
    for (auto& manifest : _manifests) {
      if (changes(manifest)) {
        if (auto rewritten = WithoutFiles(
              _writer, manifest,
              [&](const duckdb::IcebergFileIdentity& file) {
                return rows.replaced.contains(file);
              },
              metrics)) {
          list.AddNewManifestFile(std::move(*rewritten));
          continue;
        }
      }
      if (manifest.file.added_snapshot_id) {
        list.AddExistingManifestFile(std::move(manifest));
      } else {
        list.AddNewManifestFile(std::move(manifest));
      }
    }
  }

  void Add(const IcebergRows& rows) {
    const auto* parent = _latest ? &*_latest : _parent;
    const auto id = duckdb::IcebergSnapshot::NewSnapshotId();
    const auto sequence_number = _next_sequence_number++;
    const auto path = _files.JoinPath(
      _metadata.GetMetadataPath(_files),
      absl::StrCat("snap-", id, "-",
                   duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID()),
                   ".avro"));
    duckdb::IcebergSnapshot snapshot{rows.schema_id};
    snapshot.operation = rows.operation;
    snapshot.snapshot_id = id;
    snapshot.sequence_number = sequence_number;
    snapshot.manifest_list = path;
    snapshot.timestamp_ms = duckdb::timestamp_ms_t{
      duckdb::Timestamp::GetEpochMs(duckdb::Timestamp::GetCurrentTimestamp())};
    if (parent) {
      snapshot.metrics = duckdb::IcebergSnapshotMetrics{*parent};
      snapshot.parent_snapshot_id = parent->snapshot_id;
      if (!snapshot.metrics.HasTotalFilesSize()) {
        snapshot.metrics.SetTotalFilesSize(BytesOfFiles());
      }
    }
    duckdb::IcebergManifestList list{id, sequence_number, path};
    Carry(rows, list, snapshot.metrics);
    const bool lineage = _metadata.iceberg_version >= duckdb::kIcebergV3;
    if (lineage) {
      snapshot.first_row_id = _next_row_id;
      snapshot.added_rows = 0;
    }
    for (const auto& pending : rows.manifests) {
      auto entries = pending.GetEntries();
      auto manifest = IcebergManifestListEntry::CreateFromEntries(
        _files, sequence_number, _metadata, pending.GetMetadata(),
        std::move(entries), _next_row_id);
      snapshot.metrics.AddManifestListEntry(manifest);
      if (lineage &&
          manifest.file.content == IcebergManifestContentType::DATA) {
        *snapshot.added_rows +=
          static_cast<int64_t>(*manifest.file.counts.added_rows_count);
      }
      WriteManifest(_writer, manifest);
      list.AddNewManifestFile(std::move(manifest));
    }
    duckdb::manifest_list::WriteToFile(_metadata, list, _writer.context);
    _writer.written.push_back(path);
    _manifests = list.GetManifestListEntries();
    auto& update =
      _request.updates.emplace_back().add_snapshot_update.emplace();
    update.base_update.action = "add-snapshot";
    update.snapshot = snapshot.ToRESTObject();
    _latest = std::move(snapshot);
  }

  const IcebergChange& _change;
  const duckdb::IcebergTableMetadata& _metadata;
  duckdb::FileSystem& _files;
  const IcebergWriter _writer;
  const duckdb::IcebergSnapshot* _parent;
  std::optional<duckdb::IcebergSnapshot> _latest;
  irs::TrackedVector<IcebergManifestListEntry> _manifests;
  api::CommitTableRequest _request;
  int64_t _next_sequence_number;
  int64_t _next_row_id = 0;
};

}  // namespace

void RemoveFiles(
  duckdb::ClientContext& context, std::string_view what,
  absl::FunctionRef<void(irs::TrackedVector<std::string>&)> collect) noexcept {
  const duckdb::TaskScheduler::InterruptScope held;
  irs::TrackedVector<std::string> files;
  try {
    collect(files);
    if (files.empty()) {
      return;
    }
    SDB_IF_FAILURE("iceberg_cleanup_delete_fails") {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR),
                      ERR_MSG("intentional debug error"));
    }
    duckdb::FileSystem::GetFileSystem(context).RemoveFiles(files);
    DUCKDB_LOG(context, duckdb::IcebergLogType,
               "Iceberg Transaction Cleanup, deleted %llu %s(s)", files.size(),
               what);
  } catch (const std::exception& error) {
    const auto logger = duckdb::Logger::Of(nullptr);
    DUCKDB_LOG_WARNING(
      logger,
      "Iceberg Transaction Cleanup, failed to delete one or more of %llu "
      "%s(s): %s",
      files.size(), what, irs::pg::FullMessage(irs::pg::ToSqlError(error)));
  }
}

void WriteFirstSnapshot(
  duckdb::ClientContext& context,
  const std::shared_ptr<duckdb::IcebergTableMetadata>& metadata,
  irs::TrackedVector<duckdb::IcebergManifestEntry> files,
  irs::TrackedVector<std::string>& written) {
  auto table = std::make_unique<IcebergTable>();
  table->metadata = metadata;
  IcebergChange change{{metadata->location}, std::move(table)};
  change.AddRows(context, IcebergSnapshotOperationType::APPEND,
                 {.data = std::move(files)});
  Stage stage{context, change, written};
  std::ignore = stage.Request();
  stage.PointTo(*metadata);
}

bool CommitsMany(const IcebergRest& rest) {
  return rest.Can(IcebergCan::CommitMany) && rest.Settings().multi_table_commit;
}

IcebergOutcome CommitTables(
  catalog::RemoteCall& call, IcebergRest& rest,
  std::span<IcebergChange* const> changes,
  absl::FunctionRef<std::unique_ptr<IcebergTable>(const catalog::RemotePath&)>
    load) {
  auto& context = call.session;
  const bool together = CommitsMany(rest) && !changes.front()->IsStaged();
  SDB_ASSERT(together || changes.size() == 1);
  const bool repeats = absl::c_all_of(
    changes, [](const IcebergChange* change) { return change->CanRepeat(); });
  auto retry = Retry::Of(context, changes.front()->Metadata());
  for (const auto* change : changes.subspan(1)) {
    retry.Join(Retry::Of(context, change->Metadata()));
  }
  Backoff backoff{context, retry};
  for (;;) {
    irs::TrackedVector<std::string> written;
    absl::Cleanup remove = [&] {
      if (rest.Settings().remove_files_on_delete) {
        RemoveFiles(context, "metadata file",
                    [&](auto& files) { files.swap(written); });
      }
    };
    api::CommitTransactionRequest request;
    request.table_changes.reserve(changes.size());
    for (const auto* change : changes) {
      request.table_changes.push_back(
        Stage{context, *change, written}.Request());
    }
    const auto body =
      together ? ToJson(request) : ToJson(request.table_changes.front());
    std::string conflict;
    const auto outcome = rest.Change(
      call,
      {
        .method = irs::http::Method::Post,
        .delegates = true,
        .path = together ? "/transactions/commit"
                         : rest.PathOf(changes.front()->Path(), "tables"),
        .body = body,
      },
      &conflict);
    if (outcome != IcebergOutcome::Conflict) {
      std::move(remove).Cancel();
      return outcome;
    }
    std::move(remove).Invoke();
    if (!repeats || !backoff.Again()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
        ERR_MSG("Failed to commit Iceberg transaction: server \"",
                call.server.header.name, "\" answered with ", conflict));
    }
    for (auto* change : changes) {
      change->Reload(context, load(change->Path()));
    }
  }
}

void RemoveFilesOf(duckdb::ClientContext& context,
                   const IcebergChange& change) noexcept {
  RemoveFiles(context, "data_file",
              [&](irs::TrackedVector<std::string>& files) {
                const auto* pending = change.Pending();
                if (!pending) {
                  return;
                }
                for (const auto& rows : pending->rows) {
                  for (const auto& manifest : rows->manifests) {
                    for (const auto& entry : manifest.GetEntries()) {
                      files.push_back(entry.data_file.file_path);
                    }
                  }
                }
              });
}

}  // namespace sdb::remote
