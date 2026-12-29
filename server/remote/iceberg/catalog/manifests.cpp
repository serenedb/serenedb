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

#include "server/remote/iceberg/catalog/manifests.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <utility>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_scan.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"
#include "server/remote/iceberg/planning/snapshot_scan_info.hpp"

namespace sdb::remote {
namespace {

using duckdb::IcebergManifestContentType;
using duckdb::IcebergManifestEntryStatusType;
using duckdb::IcebergManifestListEntry;

constexpr std::string_view kMerge = "commit.manifest-merge.enabled";
constexpr std::string_view kLeast = "commit.manifest.min-count-to-merge";
constexpr std::string_view kTarget = "commit.manifest.target-size-bytes";
constexpr int64_t kLeastDefault = 100;
constexpr int64_t kTargetDefault = 8 << 20;

using Bin = std::vector<IcebergManifestListEntry*>;

struct BinKey {
  auto operator<=>(const BinKey&) const = default;

  IcebergManifestContentType content;
  int32_t partition_spec;
};

duckdb::IcebergSnapshotScanInfo CurrentSnapshot(
  const duckdb::IcebergTableMetadata& metadata) {
  return {
    .snapshot = metadata.GetLatestSnapshot(),
    .schema_id = metadata.GetCurrentSchemaId(),
  };
}

int64_t RowsOf(const duckdb::IcebergManifestFile& manifest) {
  return static_cast<int64_t>(*manifest.counts.added_rows_count +
                              *manifest.counts.existing_rows_count);
}

bool Merges(duckdb::ClientContext& context,
            const duckdb::IcebergTableMetadata& metadata) {
  const auto value = metadata.GetTableProperty(kMerge);
  if (absl::EqualsIgnoreCase(value, "false")) {
    return false;
  }
  if (!value.empty() && !absl::EqualsIgnoreCase(value, "true")) {
    DUCKDB_LOG_WARNING(context,
                       "Invalid value '%s' for Iceberg table property '%s'; "
                       "expected true or false, using default value 'true'.",
                       value, kMerge);
  }
  return true;
}

std::vector<Bin> BinsOf(std::vector<IcebergManifestListEntry>& manifests,
                        size_t least, int64_t target) {
  absl::btree_map<BinKey, Bin> groups;
  for (auto& manifest : manifests) {
    groups[{manifest.file.content, manifest.file.partition_spec_id}].push_back(
      &manifest);
  }
  std::vector<Bin> bins;
  for (const auto& [key, group] : groups) {
    for (auto end = group.size(); end >= least;) {
      auto begin = end - 1;
      auto size = group[begin]->file.manifest_length;
      while (begin != 0 &&
             size + group[begin - 1]->file.manifest_length <= target) {
        size += group[--begin]->file.manifest_length;
      }
      if (end - begin >= least) {
        bins.emplace_back(group.begin() + begin, group.begin() + end);
      }
      end = begin;
    }
  }
  return bins;
}

void SetRowIds(IcebergManifestListEntry& manifest) {
  if (!manifest.file.first_row_id) {
    return;
  }
  auto next = *manifest.file.first_row_id;
  for (auto& entry : manifest.GetManifestEntries()) {
    if (entry.status != IcebergManifestEntryStatusType::DELETED &&
        !entry.data_file.HasFirstRowId()) {
      entry.data_file.SetFirstRowId(next);
      next += entry.data_file.record_count;
    }
  }
}

void MakeExplicit(IcebergManifestListEntry& manifest) {
  SetRowIds(manifest);
  for (auto& entry : manifest.GetManifestEntries()) {
    entry.SetSnapshotId(entry.GetSnapshotId(manifest.file));
    if (entry.status == IcebergManifestEntryStatusType::ADDED) {
      entry.SetSequenceNumber(entry.GetSequenceNumber(manifest.file));
      entry.SetFileSequenceNumber(entry.GetFileSequenceNumber(manifest.file));
      entry.status = IcebergManifestEntryStatusType::EXISTING;
    }
  }
}

IcebergManifestListEntry RewriteManifest(
  const IcebergWriter& writer, const duckdb::IcebergManifestMetadata& kind,
  std::vector<duckdb::IcebergManifestEntry> entries,
  std::optional<int64_t> first_row_id) {
  int64_t next_row_id = 0;
  auto manifest = IcebergManifestListEntry::CreateFromEntries(
    duckdb::FileSystem::GetFileSystem(writer.context), 0, writer.metadata, kind,
    std::move(entries), next_row_id);
  manifest.file.first_row_id = first_row_id;
  WriteManifest(writer, manifest);
  return manifest;
}

IcebergManifestListEntry MergeBin(const IcebergWriter& writer, const Bin& bin) {
  const auto& kind = *bin.front()->manifest_metadata;
  std::vector<duckdb::IcebergManifestEntry> merged;
  std::optional<int64_t> first_row_id;
  for (auto* manifest : bin) {
    MakeExplicit(*manifest);
    if (const auto id = manifest->file.first_row_id) {
      first_row_id = std::min(first_row_id.value_or(*id), *id);
    }
    auto& entries = manifest->GetManifestEntries();
    irs::containers::ReserveMore(merged, entries.size());
    std::move(entries.begin(), entries.end(), std::back_inserter(merged));
    entries.clear();
  }
  return RewriteManifest(writer,
                         {
                           kind.schema_id,
                           bin.front()->file.partition_spec_id,
                           writer.metadata.iceberg_version,
                           kind.content,
                         },
                         std::move(merged), first_row_id);
}

}  // namespace

int64_t NumberOf(duckdb::ClientContext& context,
                 const duckdb::IcebergTableMetadata& metadata,
                 std::string_view property, int64_t otherwise, int64_t least) {
  const auto value = metadata.GetTableProperty(property);
  int64_t number = 0;
  if (value.empty()) {
    return otherwise;
  }
  if (absl::SimpleAtoi(value, &number) && number >= least) {
    return number;
  }
  DUCKDB_LOG_WARNING(
    context,
    "Invalid value '%s' for Iceberg table property '%s'; expected a %s "
    "integer, using default value '%s'.",
    value, property, least == 0 ? "non-negative" : "positive",
    absl::StrCat(otherwise));
  return otherwise;
}

void LoadEntries(duckdb::ClientContext& context,
                 const duckdb::IcebergTableMetadata& metadata,
                 std::span<IcebergManifestListEntry* const> manifests) {
  const auto snapshot = CurrentSnapshot(metadata);
  irs::ParallelFor(irs::QueryWorkers(context), manifests.size(), [&](size_t i) {
    auto& manifest = *manifests[i];
    if (manifest.HasManifestEntries()) {
      return;
    }
    std::vector<IcebergManifestListEntry> scanned;
    scanned.push_back(std::move(manifest));
    const auto scan = duckdb::AvroScan::ScanManifest(snapshot, scanned, {}, "",
                                                     metadata, context);
    duckdb::manifest_file::ManifestReader reader{*scan};
    while (!reader.Finished()) {
      reader.Read();
    }
    manifest = std::move(scanned.front());
    manifest.file.SetCountsFromEntries(manifest.GetOrCreateManifestEntries());
  });
}

IcebergManifests LoadManifests(duckdb::ClientContext& context,
                               const duckdb::IcebergTableMetadata& metadata) {
  IcebergManifests manifests{.next_row_id = metadata.next_row_id.value_or(0)};
  const auto snapshot = CurrentSnapshot(metadata);
  if (!snapshot.snapshot) {
    return manifests;
  }
  duckdb::IcebergManifestList::LoadManifestFiles(snapshot, metadata, context,
                                                 manifests.entries);
  std::vector<IcebergManifestListEntry*> without_counts;
  for (auto& manifest : manifests.entries) {
    if (!manifest.file.counts.Complete()) {
      without_counts.push_back(&manifest);
    }
  }
  LoadEntries(context, metadata, without_counts);
  if (metadata.iceberg_version < duckdb::kIcebergV3) {
    return manifests;
  }
  for (auto& manifest : manifests.entries) {
    auto& file = manifest.file;
    if (file.content != IcebergManifestContentType::DATA) {
      continue;
    }
    if (!file.first_row_id) {
      if (snapshot.snapshot->first_row_id) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATA_CORRUPTED),
          ERR_MSG("Table is corrupted, snapshot has 'first-row-id' but not "
                  "all 'manifest_file' entries have a 'first_row_id'"));
      }
      file.first_row_id = manifests.next_row_id;
    }
    manifests.next_row_id =
      std::max(manifests.next_row_id, *file.first_row_id + RowsOf(file));
  }
  return manifests;
}

void WriteManifest(const IcebergWriter& writer,
                   IcebergManifestListEntry& manifest) {
  manifest.file.manifest_length =
    static_cast<int64_t>(duckdb::manifest_file::WriteToFile(
      writer.metadata, manifest, writer.context));
  writer.written.push_back(manifest.file.manifest_path);
}

std::optional<IcebergManifestListEntry> WithoutFiles(
  const IcebergWriter& writer, IcebergManifestListEntry& manifest,
  absl::FunctionRef<bool(const duckdb::IcebergFileIdentity&)> replaced,
  duckdb::IcebergSnapshotMetrics& metrics) {
  auto& entries = manifest.GetManifestEntries();
  const auto goes = [&](const duckdb::IcebergManifestEntry& entry) {
    return entry.status != IcebergManifestEntryStatusType::DELETED &&
           replaced(
             {entry.data_file.file_path, entry.data_file.content_offset});
  };
  if (absl::c_none_of(entries, goes)) {
    return std::nullopt;
  }
  MakeExplicit(manifest);
  for (auto& entry : entries) {
    if (goes(entry)) {
      metrics.RemoveManifestEntry(entry);
      entry.status = IcebergManifestEntryStatusType::DELETED;
      entry.SetSnapshotId(std::nullopt);
    }
  }
  return RewriteManifest(writer, *manifest.manifest_metadata,
                         std::move(entries), manifest.file.first_row_id);
}

void MergeManifests(const IcebergWriter& writer,
                    std::vector<IcebergManifestListEntry>& manifests) {
  if (!Merges(writer.context, writer.metadata)) {
    return;
  }
  const auto number = [&](std::string_view property, int64_t otherwise) {
    return NumberOf(writer.context, writer.metadata, property, otherwise, 1);
  };
  const auto least =
    std::max<size_t>(static_cast<size_t>(number(kLeast, kLeastDefault)), 2);
  const auto target = number(kTarget, kTargetDefault);
  if (manifests.size() < least) {
    return;
  }
  const auto bins = BinsOf(manifests, least, target);
  std::vector<IcebergManifestListEntry> merged;
  for (const auto& bin : bins) {
    LoadEntries(writer.context, writer.metadata, bin);
    absl::btree_map<int32_t, Bin> schemas;
    for (auto* manifest : bin) {
      if (const auto schema = manifest->manifest_metadata->schema_id) {
        schemas[*schema].push_back(manifest);
      }
    }
    for (const auto& [schema, same] : schemas) {
      if (same.size() >= least &&
          absl::c_any_of(same, [](const IcebergManifestListEntry* manifest) {
            return !manifest->GetManifestEntries().empty();
          })) {
        merged.push_back(MergeBin(writer, same));
      }
    }
  }
  if (merged.empty()) {
    return;
  }
  std::erase_if(manifests, [](const IcebergManifestListEntry& manifest) {
    return manifest.HasManifestEntries() &&
           manifest.GetManifestEntries().empty();
  });
  irs::containers::ReserveMore(manifests, merged.size());
  std::move(merged.begin(), merged.end(), std::back_inserter(manifests));
}

}  // namespace sdb::remote
