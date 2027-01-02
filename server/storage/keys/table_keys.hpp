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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/view.hpp"
#include "server/storage/keys/conflict_target.hpp"
#include "server/storage/keys/hot_keys.hpp"
#include "server/storage/store_commit.hpp"

namespace sdb::search {

struct ReferencingKey {
  const catalog::Object* table = nullptr;
  const catalog::Constraint* constraint = nullptr;
};

struct ConflictKey {
  irs::field_id field = 0;
  const catalog::Constraint* constraint = nullptr;
  const catalog::Object* index = nullptr;
};

std::vector<ConflictKey> ConflictKeys(const catalog::CatalogView& view,
                                      const catalog::Object& table,
                                      const ConflictTarget& target);

// Whether a row is gone: deleted by a commit, or removed by the transaction
// asking.
struct RowMasks {
  const irs::DocumentMask* deleted = nullptr;
  const irs::DocumentMask* removed = nullptr;

  bool Contains(irs::doc_id_t doc) const noexcept {
    return (deleted && deleted->Contains(doc)) ||
           (removed && removed->Contains(doc));
  }
};

struct KeyHolder {
  uint64_t segment = 0;
  irs::doc_id_t doc = 0;
};

class KeyProbe {
 public:
  struct Segment {
    uint64_t id = 0;
    irs::SegmentView sub;
    const irs::DocumentMask* removed = nullptr;
  };

  struct Hot {
    uint64_t id = 0;
    const HotKeys* keys = nullptr;
    irs::doc_id_t docs = 0;
    const irs::DocumentMask* removed = nullptr;
  };

  explicit KeyProbe(irs::field_id field) : _field{field} {}

  void Add(const Segment& segment);
  void Add(const Hot& hot) { _hots.push_back(hot); }
  void AddLive(const LiveSegments& live, const LiveSegments* since = nullptr);
  void AddLive(const LiveSegments& live,
               absl::FunctionRef<bool(uint64_t id)> skip);

  bool Empty() const noexcept { return _segments.empty() && _hots.empty(); }

  // Visits the live rows holding `key` until `visit` returns false.
  void ForEach(std::string_view key,
               absl::FunctionRef<bool(const KeyHolder&)> visit) const;
  void ForEach(const HashedKey& key,
               absl::FunctionRef<bool(const KeyHolder&)> visit) const;
  void ForEachSorted(
    std::span<const std::string_view> keys, irs::TrackedVector<uint32_t>& rest,
    absl::FunctionRef<void(size_t index, const KeyHolder& holder)> visit) const;
  bool Exists(const auto& key) const {
    bool found = false;
    ForEach(key, [&](const KeyHolder&) {
      found = true;
      return false;
    });
    return found;
  }

 private:
  // Both return whether `visit` wants more rows.
  bool ForEachInSegments(std::string_view key,
                         absl::FunctionRef<bool(const KeyHolder&)> visit) const;
  bool ForEachBuffered(const HashedKey& key,
                       absl::FunctionRef<bool(const KeyHolder&)> visit) const;

  struct Source {
    uint64_t id = 0;
    const irs::TermReader* field = nullptr;
    RowMasks masks;
  };

  irs::field_id _field;
  irs::TrackedVector<Source> _segments;
  irs::TrackedVector<Hot> _hots;
};

struct KeyRange {
  std::string_view from;
  std::string_view to;
};

// The keys of the live rows of `segments` under `field`, in ascending order:
// `visit` sees each key with the number of live rows holding it, and stops the
// walk by returning false.
void ForEachSegmentKey(
  std::span<const KeyProbe::Segment> segments, irs::field_id field,
  absl::FunctionRef<bool(std::string_view key, size_t rows)> visit,
  KeyRange range = {});

uint64_t SegmentKeyCount(std::span<const KeyProbe::Segment> segments,
                         irs::field_id field);

irs::TrackedVector<std::string> SplitSegmentKeys(
  std::span<const KeyProbe::Segment> segments, irs::field_id field,
  std::span<const duckdb::string_t> keys, size_t parts);

}  // namespace sdb::search
