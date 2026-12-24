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

#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "connector/file_manifest.h"
#include "search/hot_keys.h"
#include "search/key_spec.h"
#include "search/layout.h"
#include "search/search_table_changes.h"
#include "search/store.h"
#include "search/store_commit.h"
#include "search/store_version.h"

namespace sdb::search {

struct StoreWrites {
  struct Pin {
    const StoreVersion& Version() const noexcept { return own ? *own : *state; }

    const StoreVersion* state = nullptr;
    std::unique_ptr<const StoreVersion> own;
    const FileManifest* manifest = nullptr;
    uint64_t revision = 0;
  };
  struct TouchedRows {
    Tick snapshot = 0;
    std::vector<std::shared_ptr<const irs::DocRemoval>> rows;
  };
  struct RemovedKeys {
    irs::field_id field = 0;
    std::vector<duckdb::string_t> keys;
    size_t checked = 0;
    bool complete = true;
  };
  struct VerifiedKey {
    KeySpec spec;
    std::shared_ptr<const StoreVersion> seen;
  };
  struct VerifiedReference {
    KeySpec spec;
    std::shared_ptr<const StoreVersion> seen;
    std::shared_ptr<const StoreVersion> referenced;
    catalog::Oid role = 0;
  };
  struct VerifiedRules {
    std::vector<catalog::Oid> rules;
    std::shared_ptr<const StoreVersion> seen;
  };

  std::span<const KeySpec> Keys() const noexcept {
    return layout->Committed().keys;
  }
  bool HasVerified() const noexcept {
    return !verified_keys.empty() || !verified_references.empty() ||
           !verified_rules.empty();
  }
  bool HasChanges() const noexcept {
    return !changes.Empty() || !own_segments.empty() || piece.written.segment ||
           manifest || replaces_rows;
  }
  OwnWrites Own() const noexcept {
    return {
      .rows = changes.collection.get(),
      .rows_id = OwnRowsId(rows_generation),
      .row_columns = changes.column_ids,
      .piece = piece.written.segment ? &piece : nullptr,
      .segments = own_segments,
      .removals = changes.removals,
      .patches = changes.patches,
    };
  }

  mutable absl::Mutex mutex;
  std::shared_ptr<Store> store;
  LayoutPtr layout;
  bool own_layout = false;
  bool replaces_rows = false;
  bool alone = false;
  bool prepared = false;
  bool merge_inserted = false;
  bool removed_rows = false;
  std::vector<std::shared_ptr<const catalog::Definition>> definitions;
  std::vector<catalog::Oid> checked_rules;
  std::vector<catalog::Oid> unknown_rules;

  std::vector<std::unique_ptr<irs::SegmentSession>> transactions;
  LocalTableChangesEntry changes;
  std::vector<HeldSegment> own_segments;
  std::vector<irs::DocMap> own_maps;
  uint64_t rows_generation = 0;
  uint64_t revision = 0;
  std::shared_ptr<const StoreVersion> rewritten;
  std::shared_ptr<const FileManifest> manifest;
  std::vector<TouchedRows> touched;

  std::optional<Pin> pin;
  std::atomic<const Pin*> pinned{nullptr};
  StoreWrites* listed = nullptr;

  HeldSegment piece;
  uint64_t piece_id = 0;
  std::shared_ptr<duckdb::ColumnDataCollection> packed_rows;
  std::shared_ptr<const irs::DocumentMask> packed_removed;
  LoggedRows logged;
  StoreCommit commit;

  HotKeys buffered_keys;
  duckdb::idx_t keyed_rows = 0;
  uint64_t keyed_generation = 0;
  size_t checked_segments = 0;
  std::optional<LiveSegments> checked;
  std::vector<VerifiedKey> verified_keys;
  std::vector<VerifiedReference> verified_references;
  std::vector<VerifiedRules> verified_rules;
  std::vector<RemovedKeys> removed_keys;
  duckdb::StringHeap removed_heap;
  std::vector<std::vector<duckdb::string_t>> statement_references;
  duckdb::StringHeap statement_heap;
  std::optional<catalog::Oid> writer;
  irs::containers::FlatHashMap<const Store*,
                               std::shared_ptr<const StoreVersion>>
    related_checked;
};

}  // namespace sdb::search
