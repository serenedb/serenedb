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
#include <absl/container/flat_hash_map.h>

#include <algorithm>
#include <atomic>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <iterator>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/ann_writer.hpp"
#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/column/col_reader.hpp"
#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/idx_writer.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/index_meta.hpp"
#include "iresearch/index/merge/input_norms.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/merge_order.hpp"
#include "iresearch/index/merge/norms_unit.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/merge/term_ranges.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/async.hpp"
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

uint64_t EncodeCost(uint64_t bytes, uint64_t rows) {
  return bytes +
         static_cast<uint64_t>(static_cast<double>(rows) * kEncodeCostPerRow);
}

auto& Member(auto& field, DictMember member) noexcept {
  return field.members[static_cast<size_t>(member)];
}

void ComputeFieldMeta(MergedFieldMap& field_meta_map,
                      IndexFeatures& index_features, const SubReader& reader,
                      const IndexFieldOptions* field_options) {
  for (auto id : reader.field_ids()) {
    if (!IsIndexField(field_options, id)) {
      continue;
    }
    const auto fields = reader.fields(id);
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

doc_id_t ComputeDocIds(ManagedVector<doc_id_t>& doc_id_map,
                       const SubReader& reader, doc_id_t next_id) {
  doc_id_map.resize(reader.docs_count() + doc_limits::min(), doc_limits::eof());
  auto mask = MakeGenericDocsMask(reader);
  VisitLive(mask, doc_limits::min(), LiveEnd(reader),
            [&](doc_id_t window, std::span<const uint32_t> live) {
              auto* IRS_RESTRICT out = doc_id_map.data() + window;
              for (const auto doc : live) {
                out[doc] = next_id++;
              }
            });
  return next_id;
}

std::vector<uint64_t> SourceRowGroupStarts(const MergeSource& source,
                                           uint64_t row_group_size) {
  if (const auto recorded = source.col_reader->RowGroupStarts();
      !recorded.empty()) {
    return {recorded.begin(), recorded.end()};
  }
  std::vector<uint64_t> starts;
  for (uint64_t start = 0; start < source.alive_count;
       start += row_group_size) {
    starts.push_back(start);
  }
  return starts;
}

struct RowGroupPlan {
  std::vector<uint64_t> starts;
  std::vector<std::vector<uint64_t>> kept;
};


RowGroupPlan PlanRowGroups(std::span<const MergeSource> sources,
                           std::span<const uint64_t> begins, uint64_t rows,
                           uint64_t row_group_size) {
  RowGroupPlan plan;
  plan.kept.resize(sources.size());
  std::vector<size_t> kept;
  for (size_t si = 0; si != sources.size(); ++si) {
    const auto& source = sources[si];
    if (begins[si] != KeyOrder::kNotIsolated && source.col_reader &&
        !HasRemovals(source.reader->Meta()) &&
        source.alive_count >= row_group_size) {
      kept.push_back(si);
    }
  }
  absl::c_sort(kept, [&](size_t l, size_t r) { return begins[l] < begins[r]; });
  uint64_t pos = 0;
  const auto encode = [&](uint64_t end) {
    for (; pos < end; pos = std::min(end, pos + row_group_size)) {
      plan.starts.push_back(pos);
    }
  };
  for (const auto si : kept) {
    encode(begins[si]);
    SDB_ASSERT(pos == begins[si]);
    auto starts = SourceRowGroupStarts(sources[si], row_group_size);
    for (const auto start : starts) {
      plan.starts.push_back(pos + start);
    }
    pos += sources[si].alive_count;
    plan.kept[si] = std::move(starts);
  }
  encode(rows);
  plan.starts.push_back(rows);
  bool uniform = true;
  for (size_t i = 0; uniform && i + 1 < plan.starts.size(); ++i) {
    uniform = plan.starts[i] == i * row_group_size;
  }
  if (uniform) {
    plan.starts.clear();
  }
  return plan;
}

}  // namespace

MergePlan::MergePlan(FileTracker& tracker, MergeDocMap& doc_map,
                     SegmentMeta& segment, ScorerPtr scorer,
                     duckdb::DatabaseInstance& db,
                     const IndexFieldOptions* field_options,
                     const MergeProgress& progress, const AnnBuildEnv* env,
                     const std::vector<SortKey>* sort, HnswBases* hnsw_bases,
                     bool presorted)
  : _tracker{tracker},
    _doc_map{doc_map},
    _segment{segment},
    _scorer{scorer},
    _db{db},
    _cache{db.GetObjectCache().GetMaxMemory(),
           duckdb::BufferManager::GetBufferManager(db).GetBufferPool()},
    _field_options{field_options},
    _progress{[this, outer = progress] {
      return !_aborted.load(std::memory_order_relaxed) && (!outer || outer());
    }},
    _env{env},
    _hnsw_bases{hnsw_bases},
    _key_order{sort ? std::make_unique<KeyOrder>(doc_map, *sort, &_cache,
                                                 presorted)
                    : nullptr} {
  SDB_ASSERT(!sort || !sort->empty());
}

size_t MergePlan::AddUnit(MergeUnit unit) {
  _units.push_back(std::move(unit));
  return _units.size() - 1;
}

std::vector<MergePlan::InputColumn> MergePlan::InputColumns(field_id id) const {
  std::vector<InputColumn> inputs;
  inputs.reserve(_sources.size());
  for (size_t input = 0; input != _sources.size(); ++input) {
    inputs.push_back({
      .input = input,
      .begin = _begins[input],
      .rows = _sources[input].alive_count,
      .bytes = _columns->StoredBytes(id, input),
      .copyable = _columns->Copyable(id, input, _row_groups[input]),
    });
  }
  absl::c_sort(inputs, [](const InputColumn& l, const InputColumn& r) {
    return l.begin != r.begin ? l.begin < r.begin : l.input < r.input;
  });
  return inputs;
}

std::vector<MergePlan::ColumnRange> MergePlan::RangesOf(
  std::span<const InputColumn> inputs) const {
  uint64_t pooled_bytes = 0;
  uint64_t pooled_rows = 0;
  for (const auto& column : inputs) {
    if (column.begin == KeyOrder::kNotIsolated) {
      pooled_bytes += column.bytes;
      pooled_rows += column.rows;
    }
  }
  std::vector<ColumnRange> out;
  uint64_t row = 0;
  uint64_t placed_bytes = 0;
  uint64_t placed_rows = 0;
  const auto stretch = [&](uint64_t end) {
    SDB_ASSERT(row + placed_rows <= end);
    if (row == end) {
      return;
    }
    const auto pooled =
      math::Proportion(pooled_bytes, end - row - placed_rows, pooled_rows);
    out.push_back({
      .begin = row,
      .end = end,
      .input = kEncode,
      .cost = EncodeCost(placed_bytes + pooled, end - row),
    });
  };
  for (const auto& column : inputs) {
    if (column.begin == KeyOrder::kNotIsolated) {
      continue;
    }
    if (!column.copyable) {
      placed_bytes += column.bytes;
      placed_rows += column.rows;
      continue;
    }
    stretch(column.begin);
    out.push_back({
      .begin = column.begin,
      .end = column.begin + column.rows,
      .input = column.input,
      .cost = column.bytes / kCopyCostDivisor,
    });
    row = column.begin + column.rows;
    placed_bytes = 0;
    placed_rows = 0;
  }
  stretch(_segment.docs_count);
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

uint64_t MergePlan::AddColumns(const std::vector<size_t>& after_norms) {
  std::vector<std::vector<ColumnRange>> unsplit;
  uint64_t bytes = 0;
  uint64_t total = 0;
  for (const auto id : _columns->Columns()) {
    const auto inputs = InputColumns(id);
    for (const auto& input : inputs) {
      bytes += input.bytes;
    }
    for (const auto& range : unsplit.emplace_back(RangesOf(inputs))) {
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
        .deps = after_norms,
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
        .deps = after_norms,
      });
    }
    _ranges.emplace(id, std::move(column_ranges));
  }
  return bytes;
}

void MergePlan::PlanUnits(std::span<const field_id> norm_fields,
                          uint64_t term_volume) {
  std::vector<size_t> after_norms;
  for (const auto id : norm_fields) {
    const auto norms = AddUnit({
      .kind = MergeUnitKind::Norms,
      .id = id,
      .cost = _segment.docs_count,
      .deps = after_norms,
    });
    after_norms = {norms};
  }
  const auto column_bytes = AddColumns(after_norms);
  const auto footer = AddUnit({.kind = MergeUnitKind::ColumnsFooter});
  for (size_t unit = 0; unit != footer; ++unit) {
    _units[footer].deps.push_back(unit);
  }
  size_t last_ann = footer;
  if (_field_options) {
    for (const auto id : _columns->Columns()) {
      const auto anns = _field_options->AnnFields(id);
      if (anns.empty()) {
        continue;
      }
      last_ann = AddUnit({
        .kind = MergeUnitKind::Ann,
        .id = id,
        .cost = _columns->StoredBytes(id) * kAnnCostPerByte * anns.size(),
        .deps = {last_ann},
      });
      for (const auto ann : anns) {
        _ivf = _ivf || _field_options->GetColumnOptions(ann).ann_info->kind ==
                         AnnKind::Ivf;
      }
    }
  }
  uint64_t input_bytes = 0;
  for (const auto& input : _doc_map) {
    input_bytes += input.reader->Meta().byte_size;
  }
  const uint64_t postings_bytes =
    input_bytes > column_bytes ? input_bytes - column_bytes : 0;
  uint64_t ranged_bytes = 0;
  std::vector<size_t> before_postings;
  for (const auto& range : _term_ranges) {
    const auto bytes =
      math::Proportion(postings_bytes, range->Volume(), term_volume);
    ranged_bytes += bytes;
    for (uint32_t part = 0; part != range->PartCount(); ++part) {
      before_postings.push_back(AddUnit({
        .kind = MergeUnitKind::TermRange,
        .id = range->Key().id,
        .member = range->Key().member,
        .cost = bytes / range->PartCount(),
        .part = part,
      }));
    }
  }
  if (_ivf) {
    before_postings.push_back(last_ann);
  }
  AddUnit({
    .kind = MergeUnitKind::Postings,
    .cost = postings_bytes - ranged_bytes + ranged_bytes / kCopyCostDivisor,
    .deps = std::move(before_postings),
  });
  const auto index = AddUnit({.kind = MergeUnitKind::Index});
  for (size_t unit = footer; unit != index; ++unit) {
    _units[index].deps.push_back(unit);
  }
}

uint64_t MergePlan::PlanTermRanges() {
  if (_threads < 2) {
    return 0;
  }
  std::vector<DictKey> ranged;
  for (const auto& [id, field] : _field_meta_map) {
    for (const auto member : {DictMember::Strings, DictMember::Numbers}) {
      const auto& merged = Member(field, member);
      if (merged.present && !IsSubsetOf(IndexFeatures::Vec, merged.features)) {
        ranged.push_back({.id = id, .member = member});
      }
    }
  }
  absl::c_sort(ranged);
  uint64_t volume = 0;
  for (const auto key : ranged) {
    std::vector<TermRangeMerge::Input> inputs;
    uint64_t terms = 0;
    for (const auto& input : _doc_map) {
      const auto* reader = MemberTerms(*input.reader, key.id, key.member);
      if (!reader) {
        continue;
      }
      terms += reader->size();
      volume += TermVolume(*reader);
      inputs.push_back({.terms = reader, .remap = &input.remap});
    }
    const auto parts =
      std::min<uint64_t>(terms / kTermsPerPart, _threads * kPartsPerThread);
    if (parts < 2) {
      continue;
    }
    if (!_term_sink) {
      _term_sink =
        std::make_unique<TermRangeSink>(_tracker, _db, _index_features);
    }
    _term_ranges.emplace_back(std::make_unique<TermRangeMerge>(
      key,
      MergedFieldProperties(
        key.id, Member(_field_meta_map[key.id], key.member).features,
        _merged_norm_ids),
      std::move(inputs), DocsOrder(), _progress, parts,
      TermRangeMerge::Target{
        .norms = &*_norms,
        .scorer = _scorer,
        .doc_count = _segment.docs_count,
        .sink = _term_sink.get(),
      },
      Workers()));
  }
  return volume;
}

bool MergePlan::MergeColumn(const MergeUnit& unit) {
  const auto it = _ranges.find(unit.id);
  if (it == _ranges.end()) {
    return _columns->Merge(unit.id, *_col_writer, _progress);
  }
  const auto& range = it->second[unit.part];
  return range.input == kEncode
           ? _columns->MergeRange(unit.id, unit.part, range.begin, range.end,
                                  *_col_writer, _progress)
           : _columns->CopyRange(unit.id, unit.part, range.input, range.begin,
                                 range.end, *_col_writer, _progress);
}

bool MergePlan::MergePostings(MergeStepClock& clock) {
  std::vector<const BasicTermReader*> cluster_readers;
  if (_ivf && _segment.docs_count != 0) {
    _ann_writers = _col_writer->TakeAnnWriters();
    cluster_readers =
      PrepareIvfClusterReaders(_ann_writers, _col_reader.get(), _ivf_ctx);
    for (const auto* reader : cluster_readers) {
      _index_features |= reader->properties().index_features;
    }
  }
  clock.Lap(MergeStep::Ann);
  if (!_progress()) {
    return false;
  }
  const FlushState state{
    .tracker = _tracker,
    .norms = &*_norms,
    .scorer = _scorer,
    .doc_count = _segment.docs_count,
    .index_features = _index_features,
  };
  return _segment.docs_count == 0 ||
         WritePostings(
           state,
           _term_sink ? std::move(_term_sink->Outputs()) : PostingsOutputs{},
           _doc_map, DocsOrder(), _field_options, _progress,
           _merged_norm_ids, *_idx, cluster_readers, _term_ranges,
           KeyedDicts(_field_meta_map), Workers(), _inputs.postings);
}

bool MergePlan::WriteIndex(MergeStepClock& clock) {
  if (_ann_writers.empty()) {
    _ann_writers = _col_writer->TakeAnnWriters();
  }
  for (const auto& writer : _ann_writers) {
    writer->Flush();
  }
  _inputs.col = std::move(_col_reader);
  _inputs.idx = _idx->Commit(_hnsw_bases);
  if (!_progress()) {
    return false;
  }
  _segment.kinds = _tracker.Kinds();
  _segment.byte_size = _tracker.Bytes();
  clock.Lap(MergeStep::Commit);
  if (_segment.live_docs_count == 0) {
    return false;
  }
  SDB_ASSERT(_segment.kinds != 0);
  return true;
}

bool MergePlan::Prepare(duckdb::shared_ptr<duckdb::DedicatedPool> pool) {
  SDB_ASSERT(pool);
  _pool = std::move(pool);
  _threads = _pool->Threads();
  MergeStepClock clock{_profile};
  uint64_t live_docs = 0;
  for (const auto& input : _doc_map) {
    live_docs += input.reader->live_docs_count();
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
    _segment.docs_count = _key_order->Order().Rows();
  } else {
    doc_id_t base_id = doc_limits::min();
    for (auto& input : _doc_map) {
      const auto& reader = *input.reader;
      const auto docs_count = reader.docs_count();
      input.remap.base_id = base_id;
      if (reader.live_docs_count() == docs_count) {
        base_id += static_cast<doc_id_t>(docs_count);
      } else {
        base_id = ComputeDocIds(input.remap.id_map, reader, base_id);
      }
      if (!doc_limits::valid(base_id)) {
        return false;
      }
    }
    _segment.docs_count = base_id - doc_limits::min();
  }
  for (const auto& input : _doc_map) {
    ComputeFieldMeta(_field_meta_map, _index_features, *input.reader,
                     _field_options);
  }
  _segment.live_docs_count = _segment.docs_count;

  if (!_progress()) {
    return false;
  }

  _sources.reserve(_doc_map.size());
  for (const auto& input : _doc_map) {
    _sources.push_back(MergeSource{
      .reader = input.reader,
      .col_reader = input.reader->GetColReader(),
      .alive_count = static_cast<uint64_t>(input.reader->live_docs_count()),
      .remap = &input.remap,
    });
  }
  _col_writer = std::make_unique<ColWriter>(_db, _tracker, WriteTier::Merge);
  _col_writer->SetFieldOptions(_field_options);
  _col_writer->SetHnswBases(_hnsw_bases);
  _columns =
    std::make_unique<ColumnMerger>(_sources, _field_options, Order(), _cache);
  _begins.reserve(_sources.size());
  for (uint64_t row = 0; const auto& source : _sources) {
    _begins.push_back(
      _key_order ? _key_order->IsolatedBegin(_begins.size()) : row);
    row += source.alive_count;
  }
  auto row_groups = PlanRowGroups(_sources, _begins, _segment.docs_count,
                                  _columns->RowGroupSize());
  _col_writer->SetRowGroupStarts(std::move(row_groups.starts));
  _row_groups = std::move(row_groups.kept);
  _norms.emplace(_sources, _doc_map.get_allocator().Manager(), Order());
  _idx = std::make_unique<IdxWriter>(_tracker);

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
    const auto stats = ComputeLiveNormStats(id, _sources);
    if (!stats.present) {
      continue;
    }
    const auto out = _field_options->GetNormColumnId(id);
    SDB_ENSURE(field_limits::valid(out),
               "MergePlan: GetNormColumnId did not mint a valid id for field ",
               id);
    _merged_norm_ids.emplace(id, out);
    _norms->AddField(out, id, stats.sum, stats.non_zero);
    merged_norms.push_back(id);
  }
  const auto term_volume = PlanTermRanges();
  PlanUnits(merged_norms, term_volume);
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
        source.col_reader ? source.col_reader->Column(id) : nullptr;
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

bool MergePlan::RunUnit(size_t unit) {
  SDB_ASSERT(unit < _units.size());
  SDB_PARK_ONCE_ON_FAILURE("pause_merge_unit");
  SDB_IF_FAILURE("irs::MergeUnit") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  SDB_IF_FAILURE("irs::MergeUnit::Skip") { return true; }
  if (!_progress()) {
    return false;
  }
  MergeStepClock clock{_profile};
  const auto lap = [&](MergeStep step) {
    clock.Lap(step);
    return true;
  };
  const auto& work = _units[unit];
  switch (work.kind) {
    case MergeUnitKind::Norms: {
      const auto it = _merged_norm_ids.find(work.id);
      SDB_ASSERT(it != _merged_norm_ids.end());
      MergeNormColumn(_col_writer->StreamNormColumn(it->second), work.id,
                      _sources, Order());
      return lap(MergeStep::Norms);
    }
    case MergeUnitKind::Column:
    case MergeUnitKind::ColumnCopy:
      return MergeColumn(work) && lap(MergeStep::Columns);
    case MergeUnitKind::ColumnsFooter:
      _col_writer->SetIdxWriter(*_idx);
      if (!_col_writer->Commit(_segment.docs_count, _progress)) {
        return false;
      }
      _col_reader = _col_writer->TakeReader();
      return lap(MergeStep::ColumnsCommit);
    case MergeUnitKind::Ann:
      GetBlocking(
        _col_writer->ComputeAnn(work.id, *_col_reader, _env).ToFuture());
      return lap(MergeStep::Ann);
    case MergeUnitKind::TermRange: {
      auto* range =
        FindTermRange(_term_ranges, {.id = work.id, .member = work.member});
      SDB_ASSERT(range);
      return range->MergePart(work.part) && lap(MergeStep::Postings);
    }
    case MergeUnitKind::Postings:
      return MergePostings(clock) && lap(MergeStep::Postings);
    case MergeUnitKind::Index:
      return WriteIndex(clock);
  }
  SDB_UNREACHABLE();
}

}  // namespace irs
