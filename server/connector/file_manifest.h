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

#pragma once

#include <roaring/roaring64.h>

#include <cstdint>
#include <iresearch/common/multi_file/multi_file_data.hpp>
#include <iresearch/common/open_file_info.hpp>
#include <iresearch/iceberg/core/metadata/schema/iceberg_field_mapping.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <iresearch/storage/external_file_cache/cache_validation.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <iresearch/utils/string.hpp>
#include <memory>
#include <optional>
#include <roaring/roaring.hh>
#include <string>
#include <vector>

#include "connector/view_fast_path.h"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class BinaryDeserializer;
class BinarySerializer;

}  // namespace duckdb
namespace sdb::search {

struct FileManifestEntry {
  uint64_t file_id = 0;
  std::string path;
  std::string etag;
  int64_t mtime_micros = 0;
  std::optional<uint64_t> size;
  int64_t observed_micros = 0;
  irs::containers::NodeHashMap<int32_t, duckdb::Value> partition_constants;

  duckdb::FileVersion Version() const {
    return {
      .version_tag = etag,
      .last_modified = duckdb::timestamp_t{mtime_micros},
      .observed_at = duckdb::timestamp_t{observed_micros},
      .file_size = size ? duckdb::optional_idx{*size} : duckdb::optional_idx{},
    };
  }
};

struct IcebergTableColumns {
  std::vector<duckdb::MultiFileColumnDefinition> columns;
  std::vector<duckdb::MultiFileColumnDefinition> former_columns;
  std::vector<duckdb::IcebergFieldMapping> name_mappings;

  bool operator==(const IcebergTableColumns&) const = default;
};

struct FileManifest {
  irs::containers::NodeHashMap<uint64_t, FileManifestEntry> entries;
  // Iceberg: the indexed snapshot id (everything else -- the sequence
  // baseline, the diff -- resolves from the table metadata by it). 0 for
  // the stat regime.
  int64_t version = 0;
  IcebergTableColumns table;

  const FileManifestEntry* FindById(uint64_t id) const noexcept {
    const auto it = entries.find(id);
    return it == entries.end() ? nullptr : &it->second;
  }

  void Write(duckdb::BinarySerializer& out) const;

  static std::shared_ptr<const FileManifest> Read(
    duckdb::BinaryDeserializer& in);
};

}  // namespace sdb::search
namespace duckdb {

struct IcebergMultiFileList;
struct MultiFileBindData;
class MultiFileList;

}  // namespace duckdb
namespace sdb::connector {

void FillFileIdentity(duckdb::ClientContext& context,
                      const duckdb::OpenFileInfo& file,
                      search::FileManifestEntry& entry);

std::vector<duckdb::OpenFileInfo> ListSourceFiles(
  const duckdb::MultiFileList& list);

search::FileManifest CaptureManifest(duckdb::ClientContext& context,
                                     const ViewFastPath& fast_path,
                                     duckdb::MultiFileBindData& bind);

search::IcebergTableColumns TableColumnsOf(
  const ViewFastPath& fast_path, const duckdb::MultiFileBindData& bind);

// True when `snapshot_id` is the list's pinned snapshot or one of its
// ancestors. False = the indexed snapshot left the table's history
// (expired, rollback, replaced table): deletes may have been UNDONE, which
// no sequence-number comparison can see -- only a rebuild converges.
bool SnapshotIsAncestor(const duckdb::IcebergMultiFileList& list,
                        int64_t snapshot_id);

struct FileDiff {
  int64_t added = 0;
  int64_t changed = 0;
  int64_t removed = 0;
  std::vector<uint64_t> del_files;
  std::vector<search::FileManifestEntry> renewed;
  std::vector<search::FileManifestEntry> scan;
  int64_t version = 0;
  bool Empty() const noexcept { return !added && !changed && !removed; }
};

struct Source {
  ViewFastPath fast_path;
  std::unique_ptr<duckdb::FunctionData> bind;
  duckdb::MultiFileList* list = nullptr;
  duckdb::IcebergMultiFileList* iceberg_list = nullptr;
  std::vector<duckdb::OpenFileInfo> files;
  int64_t version = 0;
  search::IcebergTableColumns table;
};

class IcebergObserve {
 public:
  // `stored_version` is the manifest's indexed snapshot id; the sequence
  // baseline resolves from the table metadata by it.
  IcebergObserve(duckdb::IcebergMultiFileList& list,
                 const duckdb::MultiFileBindData& bind, int64_t stored_version);

  void Fill(const duckdb::OpenFileInfo& file,
            search::FileManifestEntry& live) const;

  bool Same(const search::FileManifestEntry&,
            const search::FileManifestEntry& live) const;

  struct DeleteMask {
    uint64_t file_id;
    std::shared_ptr<const roaring::api::roaring64_bitmap_t> rows;
    std::shared_ptr<
      const irs::containers::NodeHashMap<int32_t, roaring::Roaring>>
      dv;
  };

  bool TryMask(size_t listing_idx, const search::FileManifestEntry& entry,
               const search::FileManifestEntry& live);

  static bool Renews(const search::FileManifestEntry&) { return true; }

  bool IsNew(std::optional<int64_t> sequence_number) const noexcept {
    return !sequence_number ||
           static_cast<uint64_t>(*sequence_number) > _sequence_number;
  }

  duckdb::IcebergMultiFileList& List() const noexcept { return _list; }

  const std::vector<duckdb::MultiFileColumnDefinition>& GlobalColumns() const;

  std::vector<DeleteMask> del_masks;

  struct EqCovered {
    search::FileManifestEntry live;
    uint64_t file_id;
    size_t listing_idx;
  };
  std::vector<EqCovered> eq_covered;

 private:
  duckdb::IcebergMultiFileList& _list;
  const duckdb::MultiFileBindData* _bind;
  uint64_t _sequence_number;
};

struct StatObserve {
  duckdb::ClientContext& context;

  void Fill(const duckdb::OpenFileInfo& file,
            search::FileManifestEntry& live) const {
    FillFileIdentity(context, file, live);
  }

  static bool Same(const search::FileManifestEntry& entry,
                   const search::FileManifestEntry& live) {
    return duckdb::CacheValidation::Compare(entry.Version(), live.Version()) ==
           duckdb::FileVersionMatch::SAME;
  }

  static bool TryMask(size_t, const search::FileManifestEntry&,
                      const search::FileManifestEntry&) {
    return false;
  }

  static bool Renews(const search::FileManifestEntry& entry) {
    return !entry.size;
  }
};

template<typename Observe>
FileDiff DiffListing(const Source& src, const search::FileManifest& manifest,
                     Observe& observe) {
  struct Named {
    const search::FileManifestEntry* entry = nullptr;
    uint32_t recorded = 0;
    uint32_t listed = 0;
    bool dead = false;
  };
  irs::containers::FlatHashMap<std::string_view, Named> by_path;
  by_path.reserve(manifest.entries.size());
  for (const auto& [id, e] : manifest.entries) {
    auto& named = by_path[e.path];
    named.entry = &e;
    ++named.recorded;
  }
  for (const auto& file : src.files) {
    ++by_path[file.path].listed;
  }

  FileDiff files;
  files.version = src.version;
  for (size_t i = 0; i < src.files.size(); ++i) {
    const auto& file = src.files[i];
    auto& named = by_path.find(file.path)->second;
    search::FileManifestEntry live;
    live.path = file.path;
    // The listing ordinal; BuildNextManifest turns it into the file's id
    // (base + ordinal), which the pass emits as `file_index + base`.
    live.file_id = i;
    observe.Fill(file, live);
    if (!named.entry) {
      ++files.added;
      files.scan.push_back(std::move(live));
      continue;
    }
    const auto& entry = *named.entry;
    const bool once = named.recorded == 1 && named.listed == 1;
    const bool same = (once || (named.recorded == named.listed &&
                                src.table == manifest.table)) &&
                      observe.Same(entry, live);
    files.changed += !same;
    if (once && (same || observe.TryMask(i, entry, live))) {
      if (observe.Renews(entry)) {
        live.file_id = entry.file_id;
        files.renewed.push_back(std::move(live));
      }
      continue;
    }
    named.dead |= !same;
    files.scan.push_back(std::move(live));
  }
  std::erase_if(files.scan, [&](const auto& file) {
    const auto& named = by_path.find(file.path)->second;
    return named.entry && !named.dead;
  });
  for (const auto& [id, entry] : manifest.entries) {
    const auto& named = by_path.find(entry.path)->second;
    files.removed += !named.listed;
    if (!named.listed || named.dead) {
      files.del_files.push_back(id);
    }
  }
  return files;
}

}  // namespace sdb::connector
