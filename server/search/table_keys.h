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
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/formats/term_reader.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/segment_view.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/entry/inverted_index.h"
#include "catalog/entry/search_table.h"
#include "connector/column_id.h"
#include "search/hot_keys.h"
#include "search/key_spec.h"
#include "search/store_commit.h"

namespace sdb::search {

TableKeys ResolveTableKeys(const catalog::SearchTableEntry& table,
                           duckdb::CatalogTransaction transaction);

// The table reference key `spec` of `table` references, as `transaction`
// sees it.
const catalog::SearchTableEntry* ReferencedTable(
  const catalog::SearchTableEntry& table, const KeySpec& spec,
  duckdb::CatalogTransaction transaction);

struct ReferencingKey {
  catalog::SearchTableEntry* table = nullptr;
  const KeySpec* spec = nullptr;
};

// The foreign keys among `referencing` that reference unique key `field` of
// `table` and are still declared, as `transaction` sees them.
std::vector<ReferencingKey> LiveReferencing(
  const catalog::SearchTableEntry& table,
  std::span<const std::shared_ptr<const Referencing>> referencing,
  irs::field_id field, duckdb::CatalogTransaction transaction);

struct UniqueIndexPart {
  duckdb::Identifier column;
  std::string expression;
  std::string text;
  duckdb::LogicalType type;
};

KeySpec UniqueIndexKey(const catalog::SearchTableEntry& table,
                       irs::field_id field, std::string name,
                       std::span<const UniqueIndexPart> parts);

std::optional<KeySpec> IndexKeySpec(const catalog::SearchTableEntry& table,
                                    const catalog::ConstraintKey& key,
                                    duckdb::CatalogTransaction transaction);

std::vector<irs::field_id> ConflictArbiters(
  const catalog::SearchTableEntry& table,
  std::span<const connector::ColumnId> target,
  duckdb::CatalogTransaction transaction);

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
  void RestrictTo(std::span<const Segment> segments);
  void Add(const Hot& hot) { _hots.push_back(hot); }
  void AddLive(const LiveSegments& live, const LiveSegments* since = nullptr);
  void AddLive(const LiveSegments& live,
               absl::FunctionRef<bool(uint64_t id)> skip);

  bool Empty() const noexcept { return _segments.empty() && _hots.empty(); }

  struct Missing {
    irs::bytes_view key;
    size_t index;
  };

  void ForEachSorted(
    size_t count, irs::TermReader::TermAt key, std::vector<Missing>& missing,
    absl::FunctionRef<void(size_t index, const KeyHolder& holder)> visit) const;
  bool Exists(std::string_view key) const;
  size_t FirstMatch(size_t count, irs::TermReader::TermAt key) const;
  size_t FirstMissing(size_t count, irs::TermReader::TermAt key) const;

 private:
  struct Source {
    uint64_t id = 0;
    const irs::TermReader* field = nullptr;
    RowMasks masks;

    irs::doc_id_t LiveDoc(const irs::PostingMeta& meta) const;
    bool Holds(irs::bytes_view key) const;
    void Lookup(
      size_t count, irs::TermReader::TermAt key,
      absl::FunctionRef<void(size_t index, irs::doc_id_t doc)> visit) const;
  };

  bool Buffered(irs::bytes_view key) const;

  irs::field_id _field;
  std::vector<Source> _segments;
  std::vector<Hot> _hots;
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

std::vector<std::string> SplitSegmentKeys(
  std::span<const KeyProbe::Segment> segments, irs::field_id field,
  std::span<const duckdb::string_t> keys, size_t parts);

}  // namespace sdb::search
