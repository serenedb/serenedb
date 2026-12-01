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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <duckdb/storage/object_cache.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/merge_profile.hpp"
#include "iresearch/index/merge/merge_workers.hpp"
#include "iresearch/index/merge/postings_unit.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

enum class MergeUnitKind : uint8_t {
  Norms,
  Column,
  ColumnCopy,
  ColumnsFooter,
  NormsCommit,
  Ann,
  TermPart,
  Postings,
  Index,
};

struct MergeUnit {
  MergeUnitKind kind;
  field_id id = field_limits::invalid();
  uint64_t cost = 0;
  uint32_t part = 0;
  std::vector<size_t> deps;
};

inline constexpr uint64_t kMergeDocsMax =
  doc_limits::eof() - doc_limits::min() - (uint64_t{1} << 16);

struct MergedMember {
  IndexFeatures features = IndexFeatures::None;
  bytes_view single;
  bool present = false;
  bool keyed = false;
};

struct MergedField {
  DictLayout layout = DictLayout::String;
  std::array<MergedMember, kDictMembers> members;
};

using MergedFieldMap = containers::NodeHashMap<field_id, MergedField>;

struct MergeKeptRange {
  uint64_t first = 0;
  uint64_t begin = 0;
  uint64_t rows = 0;
};

class MergePlan {
 public:
  MergePlan(std::shared_ptr<const SegmentDirectory> directory,
            FileTracker& tracker, MergeDocMap& doc_map,
            const SegmentWriterOptions& options, const MergeProgress& progress,
            bool presorted = true);

  MergePlan(const MergePlan&) = delete;
  MergePlan& operator=(const MergePlan&) = delete;

  bool Prepare(duckdb::shared_ptr<duckdb::DedicatedPool> pool);

  std::span<const MergeUnit> Units() const noexcept { return _units; }

  bool RunUnit(size_t unit);

  void Abort() noexcept { _aborted.store(true, std::memory_order_relaxed); }

  const MergeProfile& Profile() const noexcept { return _profile; }

  doc_id_t Docs() const noexcept { return _docs; }

  std::shared_ptr<const SegmentColumns> TakeColumns() noexcept {
    return std::move(_col_reader);
  }

  IndexInputs TakeInputs() noexcept { return std::move(_inputs); }

  std::vector<ColumnBytes> DecodedColumns() const;

  MergeWorkers Workers() const {
    return {duckdb::TaskScheduler::GetScheduler(_db), _pool, _threads};
  }

 private:
  static constexpr size_t kEncode = std::numeric_limits<size_t>::max();

  struct ColumnRange {
    uint64_t begin = 0;
    uint64_t end = 0;
    size_t input = kEncode;
    uint64_t first = 0;
    uint64_t cost = 0;
  };

  struct TermPartRef {
    uint32_t split = 0;
    uint32_t part = 0;
  };

  const MergeOrder* Order() const noexcept {
    return _key_order ? &_key_order->Order() : nullptr;
  }

  MergedDocOrder DocsOrder() const noexcept {
    if (!_key_order) {
      return MergedDocOrder::Concatenated;
    }
    return _key_order->Order().Permuted() ? MergedDocOrder::Permuted
                                          : MergedDocOrder::Interleaved;
  }

  size_t AddUnit(MergeUnit unit);

  std::vector<ColumnRange> RangesOf(field_id id) const;

  std::vector<ColumnRange> SplitStretches(field_id id,
                                          std::vector<ColumnRange> unsplit,
                                          uint64_t target) const;

  uint64_t AddColumns(const std::vector<size_t>& after_norms);

  bool PlanTermSplits();

  void PlanUnits(std::span<const field_id> norm_fields);

  bool MergeColumn(const MergeUnit& unit);

  uint32_t OrdinalWidth() const;

  bool MergePostings(size_t link);

  bool WriteIndex(MergeStepClock& clock);

  std::shared_ptr<const SegmentDirectory> _directory;
  FileTracker& _tracker;
  MergeDocMap& _doc_map;
  ScorerPtr _scorer;
  duckdb::DatabaseInstance& _db;
  duckdb::ObjectCache _cache;
  const IndexFieldOptions* _field_options;
  std::optional<irs::Workers> _serial;
  const irs::Workers* _workers;
  bool _record_decoded;
  std::atomic_bool _aborted{false};
  MergeProgress _progress;
  size_t _threads = 1;
  duckdb::shared_ptr<duckdb::DedicatedPool> _pool;
  MergeProfile _profile;
  doc_id_t _docs = 0;
  IndexFeatures _index_features{IndexFeatures::None};
  MergedFieldMap _field_meta_map;
  std::unique_ptr<KeyOrder> _key_order;
  std::vector<MergeSource> _sources;
  std::vector<uint64_t> _begins;
  std::vector<std::vector<MergeKeptRange>> _kept;
  std::unique_ptr<ColWriter> _col_writer;
  std::unique_ptr<ColumnMerger> _columns;
  containers::FlatHashMap<field_id, std::vector<ColumnRange>> _ranges;
  MergedNormIdMap _merged_norm_ids;
  std::vector<MergeUnit> _units;
  std::optional<SegmentNormsWriter> _norms_writer;
  std::optional<IndexWriter> _idx;
  std::shared_ptr<const SegmentColumns> _col_reader;
  WrittenNorms _norms;
  PostingsInputs _postings;
  IndexInputs _inputs;
  std::string _part_root;
  std::vector<std::unique_ptr<SplitDict>> _splits;
  std::vector<TermPartRef> _term_parts;
  uint64_t _term_volume = 0;
  bool _ivf = false;
  std::unique_ptr<PostingsItem> _postings_item;
};

}  // namespace irs
