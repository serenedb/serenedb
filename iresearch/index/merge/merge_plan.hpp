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

#include <absl/functional/any_invocable.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iresearch/storage/object_cache.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merge_memory.hpp"
#include "iresearch/index/merge/merge_profile.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/merge/norms_unit.hpp"
#include "iresearch/index/merge/postings_unit.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/segment_directory.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/index/segment_writer.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

enum class MergeUnitKind : uint8_t {
  Norms,
  Column,
  ColumnCopy,
  ColumnsCommit,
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
  uint64_t memory = 0;
  uint64_t rows = 0;
  uint64_t reads = 0;
  uint32_t slot = 0;
};

inline constexpr uint32_t kPlanGroup = std::numeric_limits<uint32_t>::max();

enum class MergeStage : uint8_t {
  Setup,
  Prep,
  Work,
};

struct PrepUnit {
  uint32_t group = 0;
  uint32_t phase = 0;
  uint32_t index = 0;
  uint64_t cost = 0;
  uint64_t memory = 0;
};

class MergeUnitItem final : public MergeItem {
 public:
  MergeUnitItem(MergeProfile& profile, MergeStep step,
                const MergeProgress& progress, std::unique_ptr<MergeItem> steps,
                absl::AnyInvocable<bool()> finish) noexcept
    : _profile{profile},
      _step{step},
      _progress{progress},
      _steps{std::move(steps)},
      _finish{std::move(finish)} {}

  bool Step() final;

  bool Failed() const noexcept { return _failed; }

 private:
  MergeProfile& _profile;
  MergeStep _step;
  const MergeProgress& _progress;
  std::unique_ptr<MergeItem> _steps;
  absl::AnyInvocable<bool()> _finish;
  bool _failed = false;
};

struct MergedMember {
  IndexFeatures features = IndexFeatures::None;
  bool present = false;
  bool keyed = false;
  bool normed = false;
  bytes_view single;
  uint64_t terms = 0;
  uint64_t volume = 0;
};

struct MergedField {
  DictLayout layout = DictLayout::String;
  std::array<MergedMember, kDictMembers> members;
};

using MergedFieldMap = containers::NodeHashMap<field_id, MergedField>;

std::unique_ptr<MergeItem> MergeFieldIds(MergeDocMap& inputs,
                                         const IndexFieldOptions* field_options,
                                         PathKeys& paths);

void ComputeFieldMeta(MergedFieldMap& field_meta_map,
                      IndexFeatures& index_features, const MergeInput& input);

bool MergesNorms(const MergedField& field) noexcept;

uint64_t KeyedDicts(const MergedFieldMap& field_meta_map,
                    size_t paths) noexcept;

std::unique_ptr<MergeItem> RemapDocs(MergeInput& input);

std::vector<MergeSource> MergeSources(std::span<const MergeInput> inputs);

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

  std::unique_ptr<MergeUnitItem> StartSetupUnit(size_t threads);

  MergeStage Stage() const noexcept { return _stage; }

  std::span<const PrepUnit> PrepUnits() const noexcept { return _prep_units; }

  uint64_t PrepMemory(size_t unit) const noexcept;

  std::unique_ptr<MergeUnitItem> StartPrepUnit(size_t unit);

  std::span<const MergeUnit> Units() const noexcept { return _units; }

  uint64_t UnitMemory(size_t unit) const noexcept;

  bool Ivf() const noexcept { return _ivf; }

  std::unique_ptr<MergeUnitItem> StartUnit(size_t unit);

  void Abort() noexcept { _aborted.store(true, std::memory_order_relaxed); }

  MergeMemory& Memory() noexcept { return _memory; }

  const MergeProfile& Profile() const noexcept { return _profile; }

  uint32_t Docs() const noexcept { return _docs; }

  std::shared_ptr<SegmentReader> TakeColumns() noexcept {
    return std::move(_col_reader);
  }

  IndexInputs TakeInputs() noexcept { return std::move(_inputs); }

  size_t Threads() const noexcept { return _threads; }

 private:
  struct ColumnParts {
    std::vector<ColumnRange> ranges;
    std::vector<uint32_t> starts;
  };

  struct TermPartRef {
    uint32_t split = 0;
    uint32_t part = 0;
  };

  enum class PrepKind : uint8_t {
    Order,
    Remap,
    Terms,
  };

  enum class TermsPhase : uint32_t {
    Sample,
    Cut,
  };

  struct PrepGroup {
    PrepKind kind;
    uint32_t split = 0;
  };

  const MergeOrder* Order() const noexcept {
    return _key_order ? &_key_order->Order() : nullptr;
  }

  MergedDocOrder DocsOrder() const noexcept {
    if (!_key_order) {
      return MergedDocOrder::Concatenated;
    }
    return _key_order->Permuted() ? MergedDocOrder::Permuted
                                  : MergedDocOrder::Interleaved;
  }

  bool Aborted() const noexcept {
    return _aborted.load(std::memory_order_relaxed);
  }

  void FinishSetup(uint64_t live_docs);

  uint32_t AddPrepGroup(PrepGroup group);

  void AddPrepUnits(uint32_t group, uint32_t phase, uint32_t count,
                    uint64_t cost);

  void PlanPrep(uint64_t live_docs);

  bool Plan();

  size_t AddUnit(MergeUnit unit);

  std::vector<ColumnRange> RangesOf(field_id id) const;

  std::vector<ColumnRange> SplitStretches(field_id id,
                                          std::vector<ColumnRange> unsplit,
                                          uint64_t target) const;

  void AddNorms();

  uint64_t AddColumns();

  void PlanTermSplits();

  void PlanUnits();

  std::unique_ptr<MergeItem> MergeNorms(uint32_t run);

  std::unique_ptr<MergeItem> MergeColumn(const MergeUnit& unit);

  uint32_t OrdinalWidth() const;

  std::unique_ptr<MergeItem> MergePostings(size_t link);

  bool EndPostings(size_t link);

  bool WriteIndex();

  std::shared_ptr<const SegmentDirectory> _directory;
  FileTracker& _tracker;
  MergeDocMap& _doc_map;
  ScorerPtr _scorer;
  duckdb::GlobalObjectCache::Scope _cache;
  const IndexFieldOptions* _field_options;
  std::optional<irs::Workers> _serial;
  const irs::Workers* _workers;
  std::atomic_bool _aborted{false};
  MergeProgress _progress;
  size_t _threads = 1;
  MergeMemory _memory;
  MergeProfile _profile;
  uint32_t _docs = 0;
  IndexFeatures _index_features{IndexFeatures::None};
  MergedFieldMap _field_meta_map;
  PathKeys _paths;
  std::unique_ptr<KeyOrder> _key_order;
  std::vector<MergeSource> _sources;
  std::vector<uint64_t> _begins;
  std::vector<std::vector<MergeKeptRange>> _kept;
  std::unique_ptr<ColWriter> _col_writer;
  std::unique_ptr<ColumnMerger> _columns;
  std::unique_ptr<std::atomic_uint64_t[]> _row_bytes;
  containers::FlatHashMap<field_id, ColumnParts> _parts;
  MergedNormIdMap _merged_norm_ids;
  std::vector<PrepGroup> _prep_groups;
  std::vector<PrepUnit> _prep_units;
  std::vector<size_t> _remapped;
  std::vector<field_id> _norm_fields;
  std::vector<uint32_t> _norm_starts;
  std::vector<std::unique_ptr<SplitDict>> _candidates;
  MergeStage _stage = MergeStage::Setup;
  std::vector<MergeUnit> _units;
  std::optional<SegmentNormsWriter> _norms_writer;
  std::optional<IndexWriter> _idx;
  std::shared_ptr<SegmentReader> _col_reader;
  WrittenNorms _norms;
  PostingsInputs _postings;
  IndexInputs _inputs;
  std::string _part_root;
  std::vector<std::unique_ptr<SplitDict>> _splits;
  std::vector<TermPartRef> _term_parts;
  uint64_t _term_volume = 0;
  uint64_t _keyed_dicts = 0;
  bool _ivf = false;
  PostingsSteps _write_postings;
};

}  // namespace irs
