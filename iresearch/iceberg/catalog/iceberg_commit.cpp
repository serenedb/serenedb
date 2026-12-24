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

#include "iresearch/iceberg/catalog/iceberg_commit.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/random/random.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/common/types/uuid.hpp>
#include <iresearch/iceberg/catalog/iceberg_manifests.hpp>
#include <iresearch/iceberg/common/iceberg_utils.hpp>
#include <iresearch/iceberg/iceberg_logging.hpp>
#include <iresearch/iceberg/rest_catalog/objects/commit_transaction_request.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <utility>
#include <variant>

namespace sdb::remote {
namespace {

namespace api = duckdb::rest_api_objects;

using duckdb::IcebergManifestContentType;
using duckdb::IcebergManifestListEntry;
using duckdb::IcebergSnapshotOperationType;

constexpr int32_t kLineage = 3;

struct Retry {
  static Retry Of(duckdb::ClientContext& context,
                  const duckdb::IcebergTableMetadata& metadata) {
    const auto wait = [&](const char* property, int64_t otherwise) {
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
  Stage(duckdb::ClientContext& context, IcebergChange& change,
        std::vector<std::string>& written)
    : _change{change},
      _metadata{change.Metadata()},
      _files{duckdb::FileSystem::GetFileSystem(context)},
      _writer{context, _metadata, written},
      _parent{_metadata.GetLatestSnapshot().get()},
      _next_sequence_number{_metadata.last_sequence_number + 1} {}

  api::CommitTableRequest Request() {
    _request.requirements = _change.Requirements();
    auto& identifier = _request.identifier.emplace();
    identifier._namespace.value =
      absl::StrSplit(_change.Path().front(), '.');
    identifier.name = _change.Path().back();
    if (_change.Snapshots() != 0) {
      CheckDeletes(_change);
      auto& base = _change.Base();
      _manifests = std::move(base.entries);
      _next_row_id = base.next_row_id;
      MergeManifests(_writer, _manifests);
    }
    size_t snapshots = 0;
    for (const auto& step : _change.Steps()) {
      if (const auto* rows = std::get_if<IcebergChange::Snapshot>(&step)) {
        Add(*rows, snapshots++);
      } else {
        _request.updates.push_back(
          std::get<IcebergChange::Update>(step).Copy());
      }
    }
    if (_latest) {
      _request.updates.push_back(PointMainTo(*_latest->snapshot_id));
    }
    return std::move(_request);
  }

 private:
  int64_t BytesOfFiles() {
    std::vector<IcebergManifestListEntry*> manifests;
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

  void Carry(const IcebergChange::Snapshot& rows, size_t index,
             duckdb::IcebergManifestList& list,
             duckdb::IcebergSnapshotMetrics& metrics) {
    const auto changes = [&](const IcebergManifestListEntry& manifest) {
      return rows.replaces_data ||
             (rows.replaces_vectors &&
              manifest.file.content == IcebergManifestContentType::DELETE);
    };
    std::vector<IcebergManifestListEntry*> read;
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
                return _change.IsReplacedBy(file, index);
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

  void Add(const IcebergChange::Snapshot& rows, size_t index) {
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
    Carry(rows, index, list, snapshot.metrics);
    const bool lineage = _metadata.iceberg_version >= kLineage;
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
          static_cast<int64_t>(*manifest.file.counts->added_rows_count);
      }
      WriteManifest(_writer, manifest);
      list.AddNewManifestFile(std::move(manifest));
    }
    duckdb::manifest_list::WriteToFile(_metadata, list, _writer.context);
    _writer.written.push_back(path);
    _manifests = list.GetManifestListEntries();
    auto& update = _request.updates.emplace_back().add_snapshot_update.emplace();
    update.base_update.action = "add-snapshot";
    update.snapshot = snapshot.ToRESTObject();
    _latest = std::move(snapshot);
  }

  IcebergChange& _change;
  const duckdb::IcebergTableMetadata& _metadata;
  duckdb::FileSystem& _files;
  const IcebergWriter _writer;
  const duckdb::IcebergSnapshot* _parent;
  std::optional<duckdb::IcebergSnapshot> _latest;
  std::vector<IcebergManifestListEntry> _manifests;
  api::CommitTableRequest _request;
  int64_t _next_sequence_number;
  int64_t _next_row_id = 0;
};

}  // namespace

bool CanCommitTogether(const IcebergRest& rest,
                       std::span<IcebergChange* const> changes) {
  return rest.Can(IcebergCan::CommitMany) &&
         rest.Settings().multi_table_commit &&
         absl::c_none_of(changes, [](const IcebergChange* change) {
           return change->IsStaged();
         });
}

IcebergOutcome CommitTables(
  catalog::RemoteCall& call, IcebergRest& rest,
  std::span<IcebergChange* const> changes,
  absl::FunctionRef<void(IcebergChange&)> load_again) {
  auto& context = call.session;
  const bool together = CanCommitTogether(rest, changes);
  SDB_ASSERT(together || changes.size() == 1);
  const bool repeats = absl::c_all_of(
    changes, [](const IcebergChange* change) { return change->CanRepeat(); });
  auto retry = Retry::Of(context, changes.front()->Metadata());
  for (const auto* change : changes.subspan(1)) {
    retry.Join(Retry::Of(context, change->Metadata()));
  }
  Backoff backoff{context, retry};
  for (;;) {
    std::vector<std::string> written;
    absl::Cleanup remove = [&] {
      if (rest.Settings().remove_files_on_delete) {
        RemoveIcebergFiles(context, written, "metadata file");
      }
    };
    api::CommitTransactionRequest request;
    request.table_changes.reserve(changes.size());
    for (auto* change : changes) {
      request.table_changes.push_back(
        Stage{context, *change, written}.Request());
    }
    const auto body = together ? ToJson(request)
                               : ToJson(request.table_changes.front());
    std::string conflict;
    const auto outcome = rest.Change(
      call,
      {
        .method = irs::http::Method::Post,
        .path = together ? "/transactions/commit"
                         : rest.PathOf(changes.front()->Path(), "tables"),
        .body = body,
        .delegates = true,
      },
      &conflict);
    if (outcome != IcebergOutcome::Conflict) {
      std::move(remove).Cancel();
      return outcome;
    }
    std::move(remove).Invoke();
    if (!repeats || !backoff.Again()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                      ERR_MSG("Failed to commit Iceberg transaction: server \"",
                              call.server.header.name, "\" answered with ",
                              conflict));
    }
    for (auto* change : changes) {
      load_again(*change);
    }
  }
}

void RemoveIcebergFiles(duckdb::ClientContext& context,
                        const std::vector<std::string>& files,
                        std::string_view what) noexcept {
  if (files.empty()) {
    return;
  }
  try {
    SDB_IF_FAILURE("iceberg_cleanup_delete_fails") {
      throw duckdb::IOException("intentional debug error");
    }
    duckdb::FileSystem::GetFileSystem(context).RemoveFiles(files);
    DUCKDB_LOG(context, duckdb::IcebergLogType,
               "Iceberg Transaction Cleanup, deleted %llu %s(s)", files.size(),
               what);
  } catch (const std::exception& error) {
    DUCKDB_LOG_WARNING(
      context,
      "Iceberg Transaction Cleanup, failed to delete one or more of %llu "
      "%s(s): %s",
      files.size(), what, duckdb::ErrorData{error}.Message());
  }
}

}  // namespace sdb::remote
