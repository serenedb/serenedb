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
#include <functional>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/common/sorting/loser_tree.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iterator>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_part.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merge_order.hpp"
#include "iresearch/index/merge/norms_unit.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/merge/term_split.hpp"
#include "iresearch/index/path_fields.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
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

class RemapItem final : public MergeItem {
 public:
  explicit RemapItem(MergeInput& input) noexcept
    : _input{input}, _next{input.remap.base_id} {}

  bool Step() final {
    const auto& reader = *_input.reader;
    const auto docs = reader.Docs();
    auto& id_map = _input.remap.id_map;
    if (id_map.size() != docs) {
      id_map.resize(docs, doc_limits::kEOF);
      return true;
    }
    auto mask = MakeGenericDocsMask(reader);
    const uint32_t end = std::min<uint64_t>(docs, _first + kMergeStepRows);
    VisitLive(mask, _first, end,
              [&](uint32_t window, std::span<const uint32_t> live) {
                auto* IRS_RESTRICT out = id_map.data() + window;
                for (const auto doc : live) {
                  out[doc] = _next++;
                }
              });
    _first = end;
    return _first != docs;
  }

 private:
  MergeInput& _input;
  uint32_t _first = 0;
  doc_id_t _next;
};

class FieldIdsItem final : public MergeItem {
 public:
  FieldIdsItem(MergeDocMap& inputs, const IndexFieldOptions* field_options,
               PathKeys& paths) noexcept
    : _inputs{inputs}, _field_options{field_options}, _paths{paths} {}

  bool Step() final {
    const auto before = [this](size_t lhs, size_t rhs) {
      return Before(lhs, rhs);
    };
    if (!_opened) {
      Open();
      _tree.Build(_cursors.size(), std::identity{}, before);
      return Pending();
    }
    for (auto budget = MergeStepBudget(); budget != 0 && Pending(); --budget) {
      const auto input = _tree.winner;
      auto& cursor = _cursors[input];
      Add(_inputs[input], cursor);
      Advance(cursor);
      _tree.Replay(input, before);
    }
    return Pending();
  }

 private:
  struct Cursor {
    SeekTermIterator::ptr it;
    bytes_view key;
  };

  static void Advance(Cursor& cursor) {
    if (cursor.it->next()) {
      cursor.key = cursor.it->value();
    } else {
      cursor.it.reset();
    }
  }

  void Open() {
    _opened = true;
    _cursors.reserve(_inputs.size());
    for (auto& input : _inputs) {
      const auto& ids = input.reader->FieldIds();
      input.fields.clear();
      input.fields.reserve(ids.size());
      for (const auto id : ids) {
        if (id >= field_limits::kFirstPath) {
          break;
        }
        if (IsIndexField(_field_options, id)) {
          input.fields.emplace_back(id, id);
        }
      }
      auto& cursor = _cursors.emplace_back();
      if (const auto* dict = input.reader->Field(field_limits::kPaths)) {
        cursor.it = dict->iterator();
        Advance(cursor);
      }
    }
  }

  void Add(MergeInput& input, const Cursor& cursor) {
    const auto root = PathKeyRoot(cursor.key);
    if (root != _root) {
      _root = root;
      _indexed = IsIndexField(_field_options, root);
    }
    if (!_indexed) {
      return;
    }
    if (_paths.Empty() || _paths.LastKey() != cursor.key) {
      _paths.Add(cursor.key, static_cast<uint32_t>(_paths.Size()));
    }
    input.fields.emplace_back(
      PathFieldOf(static_cast<uint32_t>(_paths.Size() - 1)),
      ReadPathField(root, cursor.it->cookie()));
  }

  bool Before(size_t lhs, size_t rhs) const noexcept {
    const auto& l = _cursors[lhs];
    const auto& r = _cursors[rhs];
    if (!l.it || !r.it) {
      return static_cast<bool>(l.it);
    }
    return l.key < r.key;
  }

  bool Pending() const noexcept {
    return !_cursors.empty() && _cursors[_tree.winner].it;
  }

  MergeDocMap& _inputs;
  const IndexFieldOptions* _field_options;
  PathKeys& _paths;
  std::vector<Cursor> _cursors;
  duckdb::LoserTree<> _tree;
  field_id _root = field_limits::invalid();
  bool _indexed = false;
  bool _opened = false;
};

std::vector<uint64_t> PlanRowGroups(
  std::span<const MergeSource> sources, std::span<const uint64_t> begins,
  uint64_t rows, uint64_t row_group_size,
  std::vector<std::vector<MergeKeptRange>>& kept) {
  kept.assign(sources.size(), {});
  std::vector<size_t> isolated;
  for (size_t si = 0; si != sources.size(); ++si) {
    SDB_ASSERT(sources[si].col_reader);
    if (begins[si] != KeyOrder::kNotIsolated &&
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
        end - first - (deleted ? deleted->CountInRange(first, end) : 0);
      if (live == end - first) {
        encode(out);
        starts.push_back(out);
        pos = out + live;
        auto& ranges = kept[si];
        if (!ranges.empty() &&
            ranges.back().begin + ranges.back().rows == out &&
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

void ComputeFieldMeta(MergedFieldMap& field_meta_map,
                      IndexFeatures& index_features, const MergeInput& input) {
  for (const auto& [id, source] : input.fields) {
    const auto fields = input.reader->Fields(source);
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
      merged.normed |= field_limits::valid(term_reader->meta().norm);
      merged.terms += term_reader->size();
      merged.volume += TermVolume(*term_reader);
      if (!merged.present) {
        merged.features = features;
        merged.present = true;
        merged.keyed = term_reader->size() != 1;
        merged.single = term_reader->min();
        continue;
      }
      merged.features &= features;
      merged.keyed = merged.keyed || term_reader->size() != 1 ||
                     merged.single != term_reader->min();
    }
  }
}

bool MergesNorms(const MergedField& field) noexcept {
  const auto& strings = Member(field, DictMember::Strings);
  return strings.normed && IsSubsetOf(IndexFeatures::Norm, strings.features);
}

uint64_t KeyedDicts(const MergedFieldMap& field_meta_map,
                    size_t paths) noexcept {
  uint64_t count = term_dict::KeyedDictsOf(IndexFeatures::None, paths);
  for (const auto& [id, field] : field_meta_map) {
    for (const auto& member : field.members) {
      count += member.keyed ? term_dict::KeyedDictsOf(member.features) : 0;
    }
  }
  return count;
}

std::unique_ptr<MergeItem> RemapDocs(MergeInput& input) {
  return std::make_unique<RemapItem>(input);
}

std::unique_ptr<MergeItem> MergeFieldIds(MergeDocMap& inputs,
                                         const IndexFieldOptions* field_options,
                                         PathKeys& paths) {
  return std::make_unique<FieldIdsItem>(inputs, field_options, paths);
}

std::vector<MergeSource> MergeSources(const MergeDocMap& inputs) {
  std::vector<MergeSource> sources;
  sources.reserve(inputs.size());
  for (const auto& input : inputs) {
    sources.push_back(MergeSource{
      .reader = input.reader,
      .col_reader = &input.reader->Base().Reader(),
      .alive_count = input.reader->LiveDocs(),
      .remap = &input.remap,
      .fields = input.fields,
    });
  }
  return sources;
}

MergePlan::MergePlan(std::shared_ptr<const SegmentDirectory> directory,
                     FileTracker& tracker, MergeDocMap& doc_map,
                     const SegmentWriterOptions& options,
                     const MergeProgress& progress, bool presorted)
  : _directory{std::move(directory)},
    _tracker{tracker},
    _doc_map{doc_map},
    _scorer{options.scorer},
    _field_options{options.field_options},
    _serial{options.workers
              ? std::nullopt
              : std::optional<irs::Workers>{std::in_place,
                                            Runtime::Get().Scheduler()}},
    _workers{options.workers ? options.workers : &*_serial},
    _progress{[this, outer = progress] {
      if (Aborted()) {
        return false;
      }
      if (outer && !outer()) {
        Abort();
        return false;
      }
      return true;
    }},
    _key_order{options.sort ? std::make_unique<KeyOrder>(doc_map, *options.sort,
                                                         &_cache, presorted)
                            : nullptr} {
  SDB_ASSERT(!options.sort || !options.sort->empty());
}

size_t MergePlan::AddUnit(MergeUnit unit) {
  _units.push_back(std::move(unit));
  return _units.size() - 1;
}

std::vector<ColumnRange> MergePlan::RangesOf(field_id id) const {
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
    const auto pooled = math::Proportion(pooled_bytes, end - row - placed_rows,
                                         std::max<uint64_t>(pooled_rows, 1));
    out.push_back({
      .begin = row,
      .end = end,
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

std::vector<ColumnRange> MergePlan::SplitStretches(
  field_id id, std::vector<ColumnRange> unsplit, uint64_t target) const {
  if (target == 0 || !_columns->Splittable(id)) {
    return unsplit;
  }
  const uint64_t row_group_size = _columns->RowGroupSize();
  std::vector<ColumnRange> out;
  for (const auto& range : unsplit) {
    if (range.input != ColumnRange::kEncode || range.cost <= target) {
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
        .cost = range.cost / parts,
      });
    }
  }
  return out;
}

void MergePlan::AddNorms() {
  bool open = false;
  for (uint32_t field = 0; const auto id : _norm_fields) {
    const auto norms = PlannedNorms(_sources, id);
    const bool sparse = PickNormLayout(norms).sparse;
    if (!open || !sparse) {
      AddUnit({
        .kind = MergeUnitKind::Norms,
        .id = id,
        .part = static_cast<uint32_t>(_norm_starts.size()),
      });
      _norm_starts.push_back(field);
    }
    auto& unit = _units.back();
    unit.cost += sparse ? norms.non_zero : _docs;
    unit.memory = std::max(
      unit.memory, NormMergeBytes(DocsOrder(), norms, _docs, _doc_map.size()));
    open = sparse && unit.cost < _docs;
    ++field;
  }
  _norm_starts.push_back(static_cast<uint32_t>(_norm_fields.size()));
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
  const auto ids = _columns->Columns();
  const uint64_t row_group_size = _columns->RowGroupSize();
  _row_bytes = std::make_unique<std::atomic_uint64_t[]>(ids.size());
  for (uint32_t slot = 0; slot != ids.size(); ++slot) {
    const auto id = ids[slot];
    _row_bytes[slot].store(_columns->RowBytes(id), std::memory_order_relaxed);
    const auto reads = _columns->ReadRows(id);
    auto ranges = SplitStretches(id, std::move(unsplit[slot]), target);
    if (ranges.empty()) {
      continue;
    }
    const bool splits = target != 0 && _columns->Splittable(id);
    std::vector<uint32_t> starts{0};
    uint64_t part_cost = 0;
    for (uint32_t i = 0; i != ranges.size(); ++i) {
      if (splits && i != starts.back() && part_cost + ranges[i].cost > target) {
        starts.push_back(i);
        part_cost = 0;
      }
      part_cost += ranges[i].cost;
    }
    starts.push_back(static_cast<uint32_t>(ranges.size()));
    const auto parts = static_cast<uint32_t>(starts.size() - 1);
    const auto encoded = [](const ColumnRange& range) {
      return range.input == ColumnRange::kEncode;
    };
    if (parts == 1 && absl::c_all_of(ranges, encoded)) {
      _columns->Open(id, *_col_writer);
      AddUnit({
        .kind = MergeUnitKind::Column,
        .id = id,
        .cost = part_cost,
        .rows = std::min<uint64_t>(_docs, row_group_size),
        .reads = reads,
        .slot = slot,
      });
      continue;
    }
    _col_writer->AddColumn(id, parts);
    for (uint32_t part = 0; part != parts; ++part) {
      MergeUnit unit{
        .kind = MergeUnitKind::ColumnCopy,
        .id = id,
        .part = part,
        .slot = slot,
      };
      for (auto i = starts[part]; i != starts[part + 1]; ++i) {
        const auto& range = ranges[i];
        unit.cost += range.cost;
        if (!encoded(range)) {
          unit.memory =
            std::max(unit.memory, _columns->LargestBlock(id, range.input));
          continue;
        }
        unit.kind = MergeUnitKind::Column;
        unit.rows = std::max(unit.rows,
                             std::min(range.end - range.begin, row_group_size));
        unit.reads = reads;
      }
      AddUnit(unit);
    }
    _parts.emplace(id, ColumnParts{std::move(ranges), std::move(starts)});
  }
  return bytes;
}

void MergePlan::PlanTermSplits() {
  if (_threads <= 1 || _docs == 0) {
    return;
  }
  const auto visit_dicts = [&](auto&& visit) {
    for (const auto& [id, field] : _field_meta_map) {
      for (const auto member : LayoutMembers(field.layout)) {
        if (IsTermMember(member)) {
          visit(DictKey{.id = id, .member = member}, Member(field, member));
        }
      }
    }
  };
  visit_dicts([&](DictKey, const MergedMember& merged) {
    _term_volume += merged.volume;
  });
  const uint64_t max_parts = _threads * kPartsPerThread;
  const uint64_t target = std::max<uint64_t>(_term_volume / max_parts, 1);
  visit_dicts([&](DictKey key, const MergedMember& merged) {
    const auto parts = std::min({math::DivCeil64(merged.volume, target),
                                 merged.terms / kTermsPerPart, max_parts});
    if (IsSubsetOf(IndexFeatures::Vec, merged.features) || parts <= 1) {
      return;
    }
    std::vector<SplitInput> inputs;
    inputs.reserve(_doc_map.size());
    for (const auto& input : _doc_map) {
      if (const auto* terms = MemberTerms(
            *input.reader, SourceFieldOf(input.fields, key.id), key.member)) {
        inputs.push_back({
          .terms = terms,
          .remap = &input.remap,
          .segment = input.reader,
        });
      }
    }
    if (BuildsLevels(merged.features, inputs)) {
      return;
    }
    if (_part_root.empty()) {
      _part_root = absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "merge/",
                                NextPartRoot());
    }
    _candidates.push_back(std::make_unique<SplitDict>(
      key, FieldProperties{.index_features = merged.features},
      std::move(inputs), parts,
      SplitDict::Target{
        .fs = irs::Runtime::Get().InternalFiles(),
        .root = _part_root,
        .norms = &_norms.norms,
        .scorer = _scorer,
        .docs = _docs,
        .order = DocsOrder(),
        .memory = &_memory,
      },
      _progress));
  });
  absl::c_sort(_candidates, [](const auto& lhs, const auto& rhs) {
    return lhs->Key() < rhs->Key();
  });
}

void MergePlan::PlanUnits() {
  const auto permuted = DocsOrder() == MergedDocOrder::Permuted;
  AddNorms();
  const auto column_bytes = AddColumns();
  AddUnit({.kind = MergeUnitKind::ColumnsCommit});
  AddUnit({.kind = MergeUnitKind::NormsCommit});
  if (_field_options) {
    uint64_t vector_bytes = 0;
    uint64_t decoded = 0;
    bool vectors = false;
    bool ivf = false;
    for (const auto id : _columns->Columns()) {
      const auto anns = _field_options->AnnFields(id);
      vector_bytes += _columns->StoredBytes(id) * kAnnCostPerByte * anns.size();
      if (!anns.empty()) {
        decoded += _columns->RowBytes(id) * _docs;
      }
      for (const auto ann : anns) {
        vectors = true;
        ivf = ivf || _field_options->GetColumnOptions(ann).ann_info->kind ==
                       AnnKind::Ivf;
      }
    }
    if (vectors) {
      AddUnit(
        {.kind = MergeUnitKind::Ann, .cost = vector_bytes, .memory = decoded});
      _ivf = ivf;
    }
  }
  uint64_t term_buffer = 0;
  if (permuted) {
    for (const auto& input : _doc_map) {
      term_buffer += InputTermBuffer(*input.reader);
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
      .memory = bytes + split.DocsBytes() + term_buffer,
    });
  }
  const auto links = std::max<size_t>(part_costs.size(), 1);
  for (uint32_t link = 0; link != links; ++link) {
    uint64_t cost =
      link < part_costs.size() ? part_costs[link] / kCopyCostDivisor : 0;
    if (link + 1 == links) {
      cost += postings_bytes - std::min(postings_bytes, split_bytes);
    }
    AddUnit({
      .kind = MergeUnitKind::Postings,
      .cost = cost,
      .part = link,
      .memory = term_buffer,
    });
  }
  AddUnit({.kind = MergeUnitKind::Index});
}

std::unique_ptr<MergeItem> MergePlan::MergeNorms(uint32_t run) {
  return MakeFunctionItem([this, field = _norm_starts[run],
                           end = _norm_starts[run + 1],
                           column = std::unique_ptr<MergeItem>{}] mutable {
    if (!column) {
      const auto id = _norm_fields[field];
      const auto it = _merged_norm_ids.find(id);
      SDB_ASSERT(it != _merged_norm_ids.end());
      column = MergeNormColumn(_norms_writer->Stream(it->second), id, _sources,
                               Order());
    }
    if (column->Step()) {
      return true;
    }
    column.reset();
    return ++field != end;
  });
}

std::unique_ptr<MergeItem> MergePlan::MergeColumn(const MergeUnit& unit) {
  auto& row_bytes = _row_bytes[unit.slot];
  const StagingBudget budget{
    _memory, row_bytes, unit.rows * row_bytes.load(std::memory_order_relaxed)};
  const auto it = _parts.find(unit.id);
  if (it == _parts.end()) {
    return _columns->MergeColumn(unit.id, *_col_writer, budget);
  }
  const auto& parts = it->second;
  const auto first = parts.starts[unit.part];
  return _columns->MergePart(
    unit.id, unit.part,
    std::span{parts.ranges}.subspan(first, parts.starts[unit.part + 1] - first),
    *_col_writer, budget);
}

uint64_t MergePlan::PrepMemory(size_t unit) const noexcept {
  const auto& work = _prep_units[unit];
  if (work.group == kPlanGroup ||
      _prep_groups[work.group].kind != PrepKind::Order) {
    return work.memory;
  }
  return _key_order->Memory(work.phase, work.index).open;
}

uint64_t MergePlan::UnitMemory(size_t unit) const noexcept {
  const auto& work = _units[unit];
  if (work.kind != MergeUnitKind::Column) {
    return work.memory;
  }
  return work.memory + (work.rows + work.reads) *
                         _row_bytes[work.slot].load(std::memory_order_relaxed);
}

uint32_t MergePlan::OrdinalWidth() const {
  return term_dict::OrdinalBytes(_keyed_dicts +
                                 (_ivf ? _idx->Clusters().size() : 0));
}

std::unique_ptr<MergeItem> MergePlan::MergePostings(size_t link) {
  if (!_write_postings) {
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
      .paths = static_cast<uint32_t>(_paths.Size()),
      .index_features = _index_features,
      .index = &*_idx,
      .clusters = _idx->Clusters(),
    };
    _write_postings =
      WritePostings(state, _doc_map, DocsOrder(), _progress, _merged_norm_ids,
                    _keyed_dicts, _paths, _splits, _postings);
  }
  return MakeFunctionItem(
    [this, parts = std::min(link + 1, _term_parts.size())] {
      return _write_postings(parts);
    });
}

bool MergePlan::EndPostings(size_t link) {
  if (Aborted()) {
    return false;
  }
  if (link + 1 >= _term_parts.size()) {
    _write_postings = nullptr;
  }
  return true;
}

bool MergePlan::WriteIndex() {
  _inputs = _idx->Commit(std::move(_postings), std::move(_norms));
  return _progress();
}

std::unique_ptr<MergeUnitItem> MergePlan::StartSetupUnit(size_t threads) {
  SDB_ASSERT(_stage == MergeStage::Setup);
  _threads = std::max<size_t>(threads, 1);
  const auto make = [&](std::unique_ptr<MergeItem> steps,
                        absl::AnyInvocable<bool()> finish) {
    return std::make_unique<MergeUnitItem>(_profile, MergeStep::Prepare,
                                           _progress, std::move(steps),
                                           std::move(finish));
  };
  uint64_t live_docs = 0;
  for (const auto& input : _doc_map) {
    live_docs += input.reader->LiveDocs();
  }
  if (live_docs > doc_limits::kMaxDocs) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("cannot merge ", _doc_map.size(), " segments: their ", live_docs,
              " live documents exceed the segment limit of ",
              doc_limits::kMaxDocs));
  }
  if (_key_order && _doc_map.size() > kSortedMergeInputsMax) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("cannot merge ", _doc_map.size(),
                            " segments in key order: a sorted merge takes at "
                            "most ",
                            kSortedMergeInputsMax));
  }
  std::unique_ptr<MergeItem> inputs;
  if (!_doc_map.empty()) {
    inputs = MakeFunctionItem(
      [this, ids = MergeFieldIds(_doc_map, _field_options, _paths),
       input = size_t{0}] mutable {
        if (ids && ids->Step()) {
          return true;
        }
        ids.reset();
        ComputeFieldMeta(_field_meta_map, _index_features, _doc_map[input]);
        return ++input != _doc_map.size();
      });
  }
  return make(std::move(inputs), [this, live_docs] {
    FinishSetup(live_docs);
    return true;
  });
}

void MergePlan::FinishSetup(uint64_t live_docs) {
  _docs = live_docs;
  _sources = MergeSources(_doc_map);
  _keyed_dicts = KeyedDicts(_field_meta_map, _paths.Size());
  PlanPrep(live_docs);
  _field_meta_map = {};
  _stage = MergeStage::Prep;
}

uint32_t MergePlan::AddPrepGroup(PrepGroup group) {
  _prep_groups.push_back(group);
  return static_cast<uint32_t>(_prep_groups.size() - 1);
}

void MergePlan::AddPrepUnits(uint32_t group, uint32_t phase, uint32_t count,
                             uint64_t cost) {
  for (uint32_t index = 0; index != count; ++index) {
    _prep_units.push_back(
      {.group = group, .phase = phase, .index = index, .cost = cost});
  }
}

void MergePlan::PlanPrep(uint64_t live_docs) {
  if (_key_order) {
    _key_order->Begin(
      _threads > 1
        ? std::clamp<uint64_t>(live_docs / kRowsPerOrderPartition, 1, _threads)
        : 1);
    const auto group = AddPrepGroup({.kind = PrepKind::Order});
    for (uint32_t phase = 0; const auto& order : _key_order->Phases()) {
      for (uint32_t index = 0; index != order.items; ++index) {
        _prep_units.push_back({
          .group = group,
          .phase = phase,
          .index = index,
          .cost = order.cost,
        });
      }
      ++phase;
    }
  } else {
    uint32_t base = 0;
    for (size_t i = 0; i != _doc_map.size(); ++i) {
      auto& input = _doc_map[i];
      input.remap.base_id = base;
      base += input.reader->LiveDocs();
      if (input.reader->HasDeletes()) {
        _remapped.push_back(i);
      }
    }
    if (!_remapped.empty()) {
      const auto group = AddPrepGroup({.kind = PrepKind::Remap});
      for (uint32_t index = 0; const auto input : _remapped) {
        _prep_units.push_back({
          .group = group,
          .index = index++,
          .cost = _doc_map[input].reader->Docs(),
          .memory = IdMapBytes(*_doc_map[input].reader),
        });
      }
    }
  }
  if (_field_options) {
    for (const auto& [id, field] : _field_meta_map) {
      if (MergesNorms(field)) {
        _norm_fields.emplace_back(id);
      }
    }
  }
  absl::c_sort(_norm_fields);
  PlanTermSplits();
  for (uint32_t split = 0; split != _candidates.size(); ++split) {
    const auto group = AddPrepGroup({.kind = PrepKind::Terms, .split = split});
    const auto inputs =
      static_cast<uint32_t>(_candidates[split]->Inputs().size());
    AddPrepUnits(group, std::to_underlying(TermsPhase::Sample), inputs, 1);
    AddPrepUnits(group, std::to_underlying(TermsPhase::Cut), 1, 1);
  }
  _prep_units.push_back({.group = kPlanGroup, .cost = 1});
}

std::unique_ptr<MergeUnitItem> MergePlan::StartPrepUnit(size_t unit) {
  SDB_ASSERT(unit < _prep_units.size());
  const auto& work = _prep_units[unit];
  const auto make = [&](std::unique_ptr<MergeItem> steps,
                        absl::AnyInvocable<bool()> finish) {
    return std::make_unique<MergeUnitItem>(_profile, MergeStep::Prepare,
                                           _progress, std::move(steps),
                                           std::move(finish));
  };
  if (work.group == kPlanGroup) {
    return make(nullptr, [this] { return Plan(); });
  }
  const auto& group = _prep_groups[work.group];
  const auto hold = [this](uint64_t bytes) {
    return [this, bytes] {
      _memory.Hold(bytes);
      return true;
    };
  };
  switch (group.kind) {
    case PrepKind::Order:
      return make(_key_order->StartItem(work.phase, work.index),
                  hold(_key_order->Memory(work.phase, work.index).held));
    case PrepKind::Remap: {
      auto& input = _doc_map[_remapped[work.index]];
      return make(std::make_unique<RemapItem>(input),
                  hold(IdMapBytes(*input.reader)));
    }
    case PrepKind::Terms:
      break;
  }
  auto& split = *_candidates[group.split];
  switch (TermsPhase{work.phase}) {
    case TermsPhase::Sample:
      return make(nullptr, [&split, input = work.index] {
        split.Sample(input);
        return true;
      });
    case TermsPhase::Cut:
      return make(nullptr, [&split] {
        split.Cut();
        if (split.PartCount() > 1) {
          split.Train();
        }
        return true;
      });
  }
  SDB_UNREACHABLE();
}

bool MergePlan::Plan() {
  SDB_ASSERT(!_key_order || _key_order->Order().Rows() == _docs);
  _col_writer = std::make_unique<ColWriter>(_tracker, WriteTier::Merge);
  _col_writer->SetFieldOptions(_field_options);
  _columns =
    std::make_unique<ColumnMerger>(_sources, _field_options, Order(), _cache);
  if (!_columns->Columns().empty()) {
    _memory.Hold(absl::c_accumulate(
      _sources, uint64_t{0}, [](uint64_t bytes, const MergeSource& source) {
        return source.reader->HasDeletes()
                 ? bytes + ColumnMerger::KeptRowsBytes(source.reader->Docs(),
                                                       source.alive_count)
                 : bytes;
      }));
  }
  _begins.reserve(_sources.size());
  for (uint64_t row = 0; const auto& source : _sources) {
    _begins.push_back(_key_order ? _key_order->IsolatedBegin(_begins.size())
                                 : row);
    row += source.alive_count;
  }
  _col_writer->SetRowGroupStarts(
    PlanRowGroups(_sources, _begins, _docs, _columns->RowGroupSize(), _kept));
  _norms_writer.emplace(_tracker);
  _idx.emplace(_tracker);
  for (const auto id : _norm_fields) {
    const auto out = NormColumnOf(*_field_options, id);
    SDB_ENSURE(field_limits::valid(out),
               "MergePlan: GetNormColumnId did not mint a valid id for field ",
               id);
    _merged_norm_ids.emplace(id, out);
  }
  for (auto& split : _candidates) {
    if (split->PartCount() < 2) {
      continue;
    }
    split->SetProperties(MergedFieldProperties(
      split->Key().id, split->Properties().index_features, _merged_norm_ids));
    _splits.push_back(std::move(split));
  }
  _candidates.clear();
  for (uint32_t s = 0; s != _splits.size(); ++s) {
    for (uint32_t p = 0; p != _splits[s]->PartCount(); ++p) {
      _term_parts.push_back({.split = s, .part = p});
    }
  }
  PlanUnits();
  _stage = MergeStage::Work;
  return true;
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
    case MergeUnitKind::Norms:
      return make(MergeStep::Norms, MergeNorms(work.part), done);
    case MergeUnitKind::NormsCommit:
      return make(MergeStep::Norms, nullptr, [this] {
        _norms = _norms_writer->Commit(_docs);
        return true;
      });
    case MergeUnitKind::Column:
    case MergeUnitKind::ColumnCopy:
      return make(MergeStep::Columns, MergeColumn(work), done);
    case MergeUnitKind::ColumnsCommit:
      return make(MergeStep::ColumnsCommit, nullptr, [this] {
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
                  [this] { return !Aborted(); });
    }
    case MergeUnitKind::Postings:
      return make(MergeStep::Postings, MergePostings(work.part),
                  [this, link = work.part] { return EndPostings(link); });
    case MergeUnitKind::Index:
      return make(MergeStep::Commit, nullptr, [this] { return WriteIndex(); });
  }
  SDB_UNREACHABLE();
}

}  // namespace irs
