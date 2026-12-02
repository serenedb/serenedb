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

#include "iresearch/index/merge/merge_plan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <iterator>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merge_order.hpp"
#include "iresearch/index/merge/norms_unit.hpp"
#include "iresearch/index/merge/partition_tasks.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/merge/term_split.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr uint64_t kAnnCostPerByte = 32;
constexpr uint64_t kCopyCostDivisor = 10;
constexpr double kEncodeCostPerRow = 0.3;
constexpr uint64_t kRangesPerThread = 4;
constexpr uint64_t kRowsPerOrderPartition = uint64_t{1} << 18;
constexpr uint64_t kTermsPerPart = 4096;
constexpr uint64_t kPartsPerThread = 4;

class FunctionItem final : public MergeItem {
 public:
  explicit FunctionItem(absl::AnyInvocable<bool()> step) noexcept
    : _step{std::move(step)} {}

  bool Step() final { return _step(); }

 private:
  absl::AnyInvocable<bool()> _step;
};

uint64_t NextPartRoot() noexcept {
  static constinit std::atomic_uint64_t gNext{0};
  return gNext.fetch_add(1, std::memory_order_relaxed);
}

bool BuildsLevels(IndexFeatures features,
                  std::span<const SplitInput> inputs) noexcept {
  if (!IsSubsetOf(IndexFeatures::Ranges, features)) {
    return false;
  }
  const auto width = inputs.front().terms->key_width;
  return width != 0 && width <= term_dict::kMaxStride &&
         absl::c_all_of(inputs, [&](const SplitInput& input) {
           return input.terms->key_width == width;
         });
}

uint64_t EncodeCost(uint64_t bytes, uint64_t rows) {
  return bytes +
         static_cast<uint64_t>(static_cast<double>(rows) * kEncodeCostPerRow);
}

auto& Member(auto& field, DictMember member) noexcept {
  return field.members[static_cast<size_t>(member)];
}

void ComputeFieldMeta(MergedFieldMap& field_meta_map,
                      IndexFeatures& index_features, const SegmentView& reader,
                      const IndexFieldOptions* field_options) {
  for (auto id : reader.FieldIds()) {
    if (!IsIndexField(field_options, id)) {
      continue;
    }
    const auto fields = reader.Fields(id);
    if (fields.empty()) {
      continue;
    }
    const auto layout = fields.front()->meta().dict.layout;
    auto& field = field_meta_map.try_emplace(id, MergedField{.layout = layout})
                    .first->second;
    if (field.layout != layout) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                      ERR_MSG("merge: field ", id,
                              " has different dictionary layouts in its "
                              "segments"));
    }
    for (const auto* term_reader : fields) {
      auto& merged = Member(field, term_reader->meta().dict.member);
      const auto features = term_reader->meta().index_features;
      index_features |= features;
      if (!merged.present) {
        merged = {
          .features = features,
          .single = term_reader->min(),
          .present = true,
          .keyed = term_reader->size() != 1,
        };
        continue;
      }
      merged.features &= features;
      merged.keyed = merged.keyed || term_reader->size() != 1 ||
                     merged.single != term_reader->min();
    }
  }
}

uint64_t KeyedDicts(const MergedFieldMap& field_meta_map) noexcept {
  uint64_t count = 0;
  for (const auto& [id, field] : field_meta_map) {
    count += static_cast<uint64_t>(absl::c_count_if(
      field.members, [](const MergedMember& member) { return member.keyed; }));
  }
  return count;
}

class DocIdsItem final : public MergeItem {
 public:
  explicit DocIdsItem(MergeDocMap& doc_map) noexcept : _doc_map{doc_map} {}

  bool Step() final {
    for (; _input != _doc_map.size(); ++_input) {
      auto& input = _doc_map[_input];
      const auto& reader = *input.reader;
      if (_first == doc_limits::min()) {
        input.remap.base_id = _next;
        if (!reader.HasDeletes()) {
          _next += reader.Docs();
          continue;
        }
        input.remap.id_map.resize(reader.Docs() + doc_limits::min(),
                                  doc_limits::eof());
      }
      auto mask = MakeGenericDocsMask(reader);
      const auto end = static_cast<doc_id_t>(
        std::min<uint64_t>(LiveEnd(reader), _first + kMergeStepRows));
      VisitLive(mask, _first, end,
                [&](doc_id_t window, std::span<const uint32_t> live) {
                  auto* IRS_RESTRICT out = input.remap.id_map.data() + window;
                  for (const auto doc : live) {
                    out[doc] = _next++;
                  }
                });
      _first = end;
      if (_first == LiveEnd(reader)) {
        _first = doc_limits::min();
        ++_input;
      }
      return _input != _doc_map.size();
    }
    return false;
  }

  uint64_t Docs() const noexcept { return _next - doc_limits::min(); }

 private:
  MergeDocMap& _doc_map;
  size_t _input = 0;
  doc_id_t _first = doc_limits::min();
  doc_id_t _next = doc_limits::min();
};

std::vector<uint64_t> PlanRowGroups(
  std::span<const MergeSource> sources, std::span<const uint64_t> begins,
  uint64_t rows, uint64_t row_group_size,
  std::vector<std::vector<MergeKeptRange>>& kept) {
  kept.assign(sources.size(), {});
  std::vector<size_t> isolated;
  for (size_t si = 0; si != sources.size(); ++si) {
    if (begins[si] != KeyOrder::kNotIsolated && sources[si].col_reader &&
        sources[si].reader->Docs() >= row_group_size) {
      isolated.push_back(si);
    }
  }
  absl::c_sort(isolated,
               [&](size_t l, size_t r) { return begins[l] < begins[r]; });
  std::vector<uint64_t> starts;
  uint64_t pos = 0;
  const auto encode = [&](uint64_t end) {
    for (; pos < end; pos = std::min(end, pos + row_group_size)) {
      starts.push_back(pos);
    }
  };
  for (const auto si : isolated) {
    const auto& source = sources[si];
    const auto* deleted = source.reader->Deleted();
    const uint64_t docs = source.reader->Docs();
    const auto groups = SourceRowGroupStarts(source, row_group_size);
    auto out = begins[si];
    for (size_t i = 0; i != groups.size(); ++i) {
      const auto first = groups[i];
      const auto end = i + 1 != groups.size() ? groups[i + 1] : docs;
      const auto live =
        end - first -
        (deleted ? deleted->CountInRange(
                     static_cast<doc_id_t>(first + doc_limits::min()),
                     static_cast<doc_id_t>(end + doc_limits::min()))
                 : 0);
      if (live == end - first) {
        encode(out);
        starts.push_back(out);
        pos = out + live;
        auto& ranges = kept[si];
        if (!ranges.empty() && ranges.back().begin + ranges.back().rows == out &&
            ranges.back().first + ranges.back().rows == first) {
          ranges.back().rows += live;
        } else {
          ranges.push_back({.first = first, .begin = out, .rows = live});
        }
      }
      out += live;
    }
  }
  encode(rows);
  starts.push_back(rows);
  bool uniform = true;
  for (size_t i = 0; uniform && i + 1 < starts.size(); ++i) {
    uniform = starts[i] == i * row_group_size;
  }
  if (uniform) {
    starts.clear();
  }
  return starts;
}

}  // namespace

MergePlan::MergePlan(std::shared_ptr<const SegmentDirectory> directory,
                     FileTracker& tracker, MergeDocMap& doc_map,
                     const SegmentWriterOptions& options,
                     const MergeProgress& progress, bool presorted)
  : _directory{std::move(directory)},
    _tracker{tracker},
    _doc_map{doc_map},
    _scorer{options.scorer},
    _db{_directory->Db()},
    _cache{_db.GetObjectCache().GetMaxMemory(),
           duckdb::BufferManager::GetBufferManager(_db).GetBufferPool()},
    _field_options{options.field_options},
    _serial{options.workers
              ? std::nullopt
              : std::optional<irs::Workers>{
                  std::in_place, duckdb::TaskScheduler::GetScheduler(_db)}},
    _workers{options.workers ? options.workers : &*_serial},
    _record_decoded{options.record_decoded_sizes},
    _progress{[this, outer = progress] {
      return !_aborted.load(std::memory_order_relaxed) && (!outer || outer());
    }},
    _key_order{options.sort ? std::make_unique<KeyOrder>(
                                doc_map, *options.sort, &_cache, presorted)
                            : nullptr} {
  SDB_ASSERT(!options.sort || !options.sort->empty());
}

size_t MergePlan::AddUnit(MergeUnit unit) {
  _units.push_back(std::move(unit));
  return _units.size() - 1;
}

std::vector<MergePlan::ColumnRange> MergePlan::RangesOf(field_id id) const {
  std::vector<ColumnRange> copies;
  for (size_t input = 0; input != _sources.size(); ++input) {
    if (!_columns->Copyable(id, input)) {
      continue;
    }
    const auto bytes = _columns->StoredBytes(id, input);
    const auto rows = std::max<uint64_t>(_sources[input].alive_count, 1);
    for (const auto& kept : _kept[input]) {
      copies.push_back({
        .begin = kept.begin,
        .end = kept.begin + kept.rows,
        .input = input,
        .first = kept.first,
        .cost = math::Proportion(bytes, kept.rows, rows) / kCopyCostDivisor,
      });
    }
  }
  absl::c_sort(copies, [](const ColumnRange& l, const ColumnRange& r) {
    return l.begin < r.begin;
  });
  uint64_t pooled_bytes = 0;
  uint64_t pooled_rows = 0;
  for (size_t input = 0; input != _sources.size(); ++input) {
    if (_begins[input] == KeyOrder::kNotIsolated) {
      pooled_bytes += _columns->StoredBytes(id, input);
      pooled_rows += _sources[input].alive_count;
    }
  }
  std::vector<ColumnRange> out;
  uint64_t row = 0;
  const auto stretch = [&](uint64_t end) {
    if (row == end) {
      return;
    }
    uint64_t placed_bytes = 0;
    uint64_t placed_rows = 0;
    for (size_t input = 0; input != _sources.size(); ++input) {
      const auto begin = _begins[input];
      if (begin == KeyOrder::kNotIsolated) {
        continue;
      }
      const auto rows = _sources[input].alive_count;
      const auto first = std::max(row, begin);
      const auto last = std::min(end, begin + rows);
      if (first < last) {
        placed_rows += last - first;
        placed_bytes += math::Proportion(_columns->StoredBytes(id, input),
                                         last - first, rows);
      }
    }
    const auto pooled = math::Proportion(
      pooled_bytes, end - row - placed_rows, std::max<uint64_t>(pooled_rows, 1));
    out.push_back({
      .begin = row,
      .end = end,
      .input = kEncode,
      .cost = EncodeCost(placed_bytes + pooled, end - row),
    });
  };
  for (const auto& copy : copies) {
    stretch(copy.begin);
    out.push_back(copy);
    row = copy.end;
  }
  stretch(_docs);
  return out;
}

std::vector<MergePlan::ColumnRange> MergePlan::SplitStretches(
  field_id id, std::vector<ColumnRange> unsplit, uint64_t target) const {
  if (target == 0 || !_columns->Splittable(id)) {
    return unsplit;
  }
  const uint64_t row_group_size = _columns->RowGroupSize();
  std::vector<ColumnRange> out;
  for (const auto& range : unsplit) {
    if (range.input != kEncode || range.cost <= target) {
      out.push_back(range);
      continue;
    }
    std::vector<uint64_t> starts;
    for (auto row = range.begin; row < range.end;
         row += _col_writer->RowGroupRows(row, row_group_size)) {
      starts.push_back(row);
    }
    const uint64_t row_groups = starts.size();
    const uint64_t parts =
      std::min(math::DivCeil64(range.cost, target), row_groups);
    const auto part_begin = [&](uint64_t part) {
      return part == parts ? range.end : starts[part * row_groups / parts];
    };
    for (uint64_t part = 0; part != parts; ++part) {
      out.push_back({
        .begin = part_begin(part),
        .end = part_begin(part + 1),
        .input = kEncode,
        .cost = range.cost / parts,
      });
    }
  }
  return out;
}

uint64_t MergePlan::AddColumns() {
  std::vector<std::vector<ColumnRange>> unsplit;
  uint64_t bytes = 0;
  uint64_t total = 0;
  for (const auto id : _columns->Columns()) {
    bytes += _columns->StoredBytes(id);
    for (const auto& range : unsplit.emplace_back(RangesOf(id))) {
      total += range.cost;
    }
  }
  const uint64_t target =
    _threads > 1 && DocsOrder() != MergedDocOrder::Permuted
      ? total / (kRangesPerThread * _threads)
      : 0;
  for (size_t i = 0; const auto id : _columns->Columns()) {
    auto column_ranges = SplitStretches(id, std::move(unsplit[i++]), target);
    if (column_ranges.empty()) {
      continue;
    }
    if (column_ranges.size() == 1 && column_ranges[0].input == kEncode) {
      _columns->Open(id, *_col_writer);
      AddUnit({
        .kind = MergeUnitKind::Column,
        .id = id,
        .cost = column_ranges[0].cost,
      });
      continue;
    }
    _col_writer->PlanParts(id, static_cast<uint32_t>(column_ranges.size()));
    for (uint32_t part = 0; part != column_ranges.size(); ++part) {
      const auto& range = column_ranges[part];
      AddUnit({
        .kind = range.input == kEncode ? MergeUnitKind::Column
                                       : MergeUnitKind::ColumnCopy,
        .id = id,
        .cost = range.cost,
        .part = part,
      });
    }
    _ranges.emplace(id, std::move(column_ranges));
  }
  return bytes;
}

bool MergePlan::PlanTermSplits() {
  struct Candidate {
    DictKey key;
    IndexFeatures features;
    std::vector<SplitInput> inputs;
    uint64_t terms = 0;
    uint64_t volume = 0;
  };
  if (_threads < 2 || _docs == 0) {
    return true;
  }
  std::vector<Candidate> candidates;
  for (const auto& [id, field] : _field_meta_map) {
    for (const auto member : {DictMember::Strings, DictMember::Numbers}) {
      const auto& merged = Member(field, member);
      if (!merged.present) {
        continue;
      }
      Candidate candidate{
        .key = {.id = id, .member = member},
        .features = merged.features,
      };
      for (const auto& input : _doc_map) {
        if (const auto* terms = MemberTerms(*input.reader, id, member)) {
          candidate.terms += terms->size();
          candidate.volume += TermVolume(*terms);
          candidate.inputs.push_back({.terms = terms, .remap = &input.remap});
        }
      }
      _term_volume += candidate.volume;
      if (candidate.inputs.empty() ||
          IsSubsetOf(IndexFeatures::Vec, merged.features) ||
          BuildsLevels(merged.features, candidate.inputs)) {
        continue;
      }
      candidates.push_back(std::move(candidate));
    }
  }
  absl::c_sort(candidates, [](const Candidate& lhs, const Candidate& rhs) {
    return lhs.key < rhs.key;
  });
  const uint64_t max_parts = _threads * kPartsPerThread;
  const uint64_t target = std::max<uint64_t>(_term_volume / max_parts, 1);
  std::vector<std::unique_ptr<SplitDict>> splits;
  for (auto& candidate : candidates) {
    const auto parts = std::min({math::DivCeil64(candidate.volume, target),
                                 candidate.terms / kTermsPerPart, max_parts});
    if (parts < 2) {
      continue;
    }
    if (_part_root.empty()) {
      _part_root = absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "merge/",
                                NextPartRoot());
    }
    auto& split = splits.emplace_back(std::make_unique<SplitDict>(
      candidate.key,
      MergedFieldProperties(candidate.key.id, candidate.features,
                            _merged_norm_ids),
      std::move(candidate.inputs),
      SplitDict::Target{
        .fs = _db.GetInternalFileSystem(),
        .root = _part_root,
        .norms = &_norms.norms,
        .scorer = _scorer,
        .docs = _docs,
        .order = DocsOrder(),
      },
      _progress));
    split->BeginPartition(parts);
  }
  if (splits.empty()) {
    return true;
  }
  struct SplitInputRef {
    size_t split;
    size_t input;
  };
  std::vector<SplitInputRef> inputs;
  for (size_t s = 0; s != splits.size(); ++s) {
    for (size_t i = 0; i != splits[s]->Inputs().size(); ++i) {
      inputs.push_back({.split = s, .input = i});
    }
  }
  const auto workers = Workers();
  if (!RunStepsOnEach(inputs.size(), workers, _progress, [&](size_t i) {
        splits[inputs[i].split]->Sample(inputs[i].input);
        return false;
      }) ||
      !_progress()) {
    return false;
  }
  for (const auto& split : splits) {
    split->Split();
  }
  if (!RunStepsOnEach(inputs.size(), workers, _progress, [&](size_t i) {
        splits[inputs[i].split]->Locate(inputs[i].input);
        return false;
      }) ||
      !_progress()) {
    return false;
  }
  for (auto& split : splits) {
    if (split->EndPartition() > 1) {
      _splits.push_back(std::move(split));
    }
  }
  if (!RunStepsOnEach(_splits.size(), workers, _progress, [&](size_t s) {
        _splits[s]->Train();
        return false;
      })) {
    return false;
  }
  for (uint32_t s = 0; s != _splits.size(); ++s) {
    for (uint32_t p = 0; p != _splits[s]->PartCount(); ++p) {
      _term_parts.push_back({.split = s, .part = p});
    }
  }
  return true;
}

void MergePlan::PlanUnits(std::span<const field_id> norm_fields) {
  for (const auto id : norm_fields) {
    AddUnit({.kind = MergeUnitKind::Norms, .id = id, .cost = _docs});
  }
  const auto column_bytes = AddColumns();
  AddUnit({.kind = MergeUnitKind::ColumnsFooter});
  AddUnit({.kind = MergeUnitKind::NormsCommit});
  if (_field_options) {
    uint64_t vector_bytes = 0;
    bool vectors = false;
    bool ivf = false;
    for (const auto id : _columns->Columns()) {
      const auto anns = _field_options->AnnFields(id);
      vector_bytes += _columns->StoredBytes(id) * kAnnCostPerByte * anns.size();
      for (const auto ann : anns) {
        vectors = true;
        ivf = ivf || _field_options->GetColumnOptions(ann).ann_info->kind ==
                       AnnKind::Ivf;
      }
    }
    if (vectors) {
      AddUnit({.kind = MergeUnitKind::Ann, .cost = vector_bytes});
      _ivf = ivf;
    }
  }
  uint64_t input_bytes = 0;
  for (const auto& input : _doc_map) {
    input_bytes += input.reader->Base().Bytes();
  }
  const uint64_t postings_bytes =
    input_bytes > column_bytes ? input_bytes - column_bytes : 0;
  uint64_t split_bytes = 0;
  std::vector<uint64_t> part_costs;
  part_costs.reserve(_term_parts.size());
  for (uint32_t i = 0; i != _term_parts.size(); ++i) {
    const auto& split = *_splits[_term_parts[i].split];
    const auto bytes =
      math::Proportion(postings_bytes, split.Volume(), _term_volume) /
      split.PartCount();
    split_bytes += bytes;
    part_costs.push_back(bytes);
    AddUnit({
      .kind = MergeUnitKind::TermPart,
      .id = split.Key().id,
      .cost = bytes,
      .part = i,
    });
  }
  const auto links = std::max<size_t>(part_costs.size(), 1);
  for (uint32_t link = 0; link != links; ++link) {
    uint64_t cost = link < part_costs.size() ? part_costs[link] / kCopyCostDivisor : 0;
    if (link + 1 == links) {
      cost += postings_bytes - std::min(postings_bytes, split_bytes);
    }
    AddUnit({.kind = MergeUnitKind::Postings, .cost = cost, .part = link});
  }
  AddUnit({.kind = MergeUnitKind::Index});
}

std::unique_ptr<MergeItem> MergePlan::MergeColumn(const MergeUnit& unit) {
  const auto it = _ranges.find(unit.id);
  if (it == _ranges.end()) {
    return _columns->MergeColumn(unit.id, *_col_writer);
  }
  const auto& range = it->second[unit.part];
  return range.input == kEncode
           ? _columns->MergeRange(unit.id, unit.part, range.begin, range.end,
                                  *_col_writer)
           : _columns->CopyRange(unit.id, unit.part, range.input, range.first,
                                 range.begin, range.end, *_col_writer);
}

uint32_t MergePlan::OrdinalWidth() const {
  return term_dict::OrdinalBytes(KeyedDicts(_field_meta_map) +
                                 (_ivf ? _idx->Clusters().size() : 0));
}

std::unique_ptr<MergeItem> MergePlan::MergePostings(size_t link) {
  if (!_postings_item) {
    for (const auto* reader : _idx->Clusters()) {
      _index_features |= reader->properties().index_features;
    }
    if (_docs == 0) {
      return nullptr;
    }
    const FlushState state{
      .tracker = _tracker,
      .norms = &_norms.norms,
      .scorer = _scorer,
      .doc_count = _docs,
      .index_features = _index_features,
      .index = &*_idx,
      .clusters = _idx->Clusters(),
    };
    _postings_item = WritePostings(
      state, _doc_map, DocsOrder(), _field_options, _progress,
      _merged_norm_ids, KeyedDicts(_field_meta_map), _splits, _postings);
  }
  _postings_item->AllowParts(std::min(link + 1, _term_parts.size()));
  return std::make_unique<FunctionItem>([this] { return _postings_item->Step(); });
}

bool MergePlan::EndPostings(size_t link) {
  if (!_postings_item) {
    return true;
  }
  if (_postings_item->Failed()) {
    return false;
  }
  if (link + 1 >= _term_parts.size()) {
    _postings_item.reset();
  }
  return true;
}

bool MergePlan::WriteIndex() {
  _inputs = _idx->Commit(std::move(_postings), std::move(_norms));
  return _progress() && _docs != 0;
}

bool MergePlan::Prepare(duckdb::shared_ptr<duckdb::DedicatedPool> pool) {
  SDB_ASSERT(pool);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(_db);
  const auto threads = pool->Threads();
  return Prepare(MergeWorkers{
    .scheduler = scheduler,
    .account = scheduler.CreateAccount(std::move(pool)),
    .threads = threads,
  });
}

bool MergePlan::Prepare(MergeWorkers workers) {
  SDB_ASSERT(workers.account);
  _threads = std::max<size_t>(workers.threads, 1);
  _merge_workers.emplace(std::move(workers));
  MergeStepClock clock{_profile};
  uint64_t live_docs = 0;
  for (const auto& input : _doc_map) {
    live_docs += input.reader->LiveDocs();
  }
  if (live_docs > kMergeDocsMax) {
    SDB_ERROR(IRESEARCH, "Refusing to merge ", _doc_map.size(),
              " segments: their ", live_docs,
              " live documents exceed the segment limit of ", kMergeDocsMax);
    return false;
  }
  if (_key_order) {
    if (_doc_map.size() > kSortedMergeInputsMax) {
      SDB_ERROR(IRESEARCH, "Refusing to merge ", _doc_map.size(),
                " segments in key order: a sorted merge takes at most ",
                kSortedMergeInputsMax);
      return false;
    }
    const auto partitions =
      _threads > 1
        ? std::clamp<uint64_t>(live_docs / kRowsPerOrderPartition, 1, _threads)
        : 1;
    if (!_key_order->Prepare(partitions, _progress, Workers())) {
      return false;
    }
    _docs = static_cast<doc_id_t>(_key_order->Order().Rows());
  } else {
    DocIdsItem item{_doc_map};
    if (!RunSteps(item, _progress)) {
      return false;
    }
    SDB_ASSERT(item.Docs() == live_docs);
    _docs = static_cast<doc_id_t>(item.Docs());
  }
  for (const auto& input : _doc_map) {
    ComputeFieldMeta(_field_meta_map, _index_features, *input.reader,
                     _field_options);
  }

  if (!_progress()) {
    return false;
  }

  _sources.reserve(_doc_map.size());
  for (const auto& input : _doc_map) {
    _sources.push_back(MergeSource{
      .reader = input.reader,
      .col_reader = &input.reader->Base().Columns(),
      .alive_count = static_cast<uint64_t>(input.reader->LiveDocs()),
      .remap = &input.remap,
    });
  }
  _col_writer = std::make_unique<ColWriter>(_db, _tracker, WriteTier::Merge);
  _col_writer->SetFieldOptions(_field_options);
  _columns =
    std::make_unique<ColumnMerger>(_sources, _field_options, Order(), _cache);
  _begins.reserve(_sources.size());
  for (uint64_t row = 0; const auto& source : _sources) {
    _begins.push_back(
      _key_order ? _key_order->IsolatedBegin(_begins.size()) : row);
    row += source.alive_count;
  }
  _col_writer->SetRowGroupStarts(PlanRowGroups(
    _sources, _begins, _docs, _columns->RowGroupSize(), _kept));
  _norms_writer.emplace(_tracker);
  _idx.emplace(_tracker);

  std::vector<field_id> norm_fields;
  if (_field_options) {
    for (const auto& [id, field] : _field_meta_map) {
      if (const auto& strings = Member(field, DictMember::Strings);
          strings.present &&
          IsSubsetOf(IndexFeatures::Norm, strings.features)) {
        norm_fields.emplace_back(id);
      }
    }
  }
  absl::c_sort(norm_fields);
  std::vector<field_id> merged_norms;
  for (const auto id : norm_fields) {
    LiveNormStats stats;
    if (!RunSteps(*CountLiveNorms(id, _sources, stats), _progress)) {
      return false;
    }
    if (!stats.present) {
      continue;
    }
    const auto out = _field_options->GetNormColumnId(id);
    SDB_ENSURE(field_limits::valid(out),
               "MergePlan: GetNormColumnId did not mint a valid id for field ",
               id);
    _merged_norm_ids.emplace(id, out);
    merged_norms.push_back(id);
  }
  if (!PlanTermSplits()) {
    return false;
  }
  PlanUnits(merged_norms);
  clock.Lap(MergeStep::Prepare);
  return true;
}

std::vector<ColumnBytes> MergePlan::DecodedColumns() const {
  std::vector<ColumnBytes> decoded;
  if (!_columns) {
    return decoded;
  }
  decoded.reserve(_columns->Columns().size());
  for (const auto id : _columns->Columns()) {
    const duckdb::LogicalType* type = nullptr;
    uint64_t bytes = 0;
    uint64_t missing = 0;
    for (const auto& source : _sources) {
      const auto* column =
        source.col_reader ? source.reader->Column(id) : nullptr;
      if (!column) {
        missing += source.alive_count;
        continue;
      }
      type = &column->Type();
      bytes += source.col_reader->DecodedBytes(id);
    }
    SDB_ASSERT(type);
    decoded.push_back({.id = id, .bytes = bytes + missing * NullRowBytes(*type)});
  }
  return decoded;
}

bool MergeUnitItem::Step() {
  const auto begin = std::chrono::steady_clock::now();
  bool more = false;
  if (!_progress()) {
    _failed = true;
  } else if (_steps && _steps->Step()) {
    more = true;
  } else {
    _failed = !_finish();
  }
  _profile.Add(_step, static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                          std::chrono::steady_clock::now() - begin)
                          .count()));
  return more;
}

std::unique_ptr<MergeUnitItem> MergePlan::StartUnit(size_t unit) {
  SDB_ASSERT(unit < _units.size());
  SDB_PARK_ONCE_ON_FAILURE("pause_merge_unit");
  SDB_IF_FAILURE("irs::MergeUnit") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  const auto make = [&](MergeStep step, std::unique_ptr<MergeItem> steps,
                        absl::AnyInvocable<bool()> finish) {
    return std::make_unique<MergeUnitItem>(_profile, step, _progress,
                                           std::move(steps), std::move(finish));
  };
  const auto done = [] { return true; };
  const auto& work = _units[unit];
  SDB_IF_FAILURE("irs::MergeUnit::Skip") {
    return make(MergeStep::Prepare, nullptr, done);
  }
  switch (work.kind) {
    case MergeUnitKind::Norms: {
      const auto it = _merged_norm_ids.find(work.id);
      SDB_ASSERT(it != _merged_norm_ids.end());
      return make(MergeStep::Norms,
                  MergeNormColumn(_norms_writer->Stream(it->second), work.id,
                                  _sources, Order()),
                  done);
    }
    case MergeUnitKind::NormsCommit:
      return make(MergeStep::Postings, nullptr, [this] {
        _norms = _norms_writer->Commit(_docs);
        return true;
      });
    case MergeUnitKind::Column:
    case MergeUnitKind::ColumnCopy:
      return make(MergeStep::Columns, MergeColumn(work), done);
    case MergeUnitKind::ColumnsFooter:
      return make(MergeStep::ColumnsCommit, nullptr, [this] {
        if (_record_decoded) {
          _col_writer->SetDecodedBytes(DecodedColumns());
        }
        if (!_col_writer->Commit(_docs, _progress)) {
          return false;
        }
        _col_reader = _col_writer->TakeReader();
        return true;
      });
    case MergeUnitKind::Ann:
      return make(MergeStep::Ann, nullptr, [this] {
        return _idx->BuildVectors(
          *_col_reader, _field_options,
          _key_order ? std::span<const MergeSource>{} : _sources,
          _directory->Hnsw(), *_workers, _progress);
      });
    case MergeUnitKind::TermPart: {
      const auto [split, part] = _term_parts[work.part];
      return make(MergeStep::Postings,
                  _splits[split]->StartPart(part, OrdinalWidth()),
                  [this, split, part] {
                    return !_splits[split]->PartFailed(part);
                  });
    }
    case MergeUnitKind::Postings:
      return make(MergeStep::Postings, MergePostings(work.part),
                  [this, link = work.part] { return EndPostings(link); });
    case MergeUnitKind::Index:
      return make(MergeStep::Commit, nullptr, [this] { return WriteIndex(); });
  }
  SDB_UNREACHABLE();
}

bool MergePlan::RunUnit(size_t unit) {
  const auto item = StartUnit(unit);
  while (item->Step()) {
  }
  return !item->Failed();
}

}  // namespace irs
