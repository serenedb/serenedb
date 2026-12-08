////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include "merge_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/internal/resize_uninitialized.h>

#include <bit>
#include <duckdb/common/exception.hpp>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/hot_column_reader.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/norm_column_reader.hpp"
#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/formats/index/idx_footer.hpp"
#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/formats/norm_reader_impl.hpp"
#include "iresearch/formats/piece_fields.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/misc.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

struct MergedMember {
  IndexFeatures features = IndexFeatures::None;
  bytes_view single;
  bool present = false;
  bool keyed = false;
};

struct MergedField {
  std::optional<DictLayout> layout;
  std::array<MergedMember, kDictMembers> members;
};

using FieldMetaMapT = containers::NodeHashMap<
  field_id, MergedField, containers::NodeHashMap<field_id, MergedField>::hasher,
  containers::NodeHashMap<field_id, MergedField>::key_equal,
  TrackedAllocator<std::pair<const field_id, MergedField>>>;

struct DictKey {
  field_id id;
  DictMember member;

  auto operator<=>(const DictKey&) const = default;
};

class ProgressTracker {
 public:
  explicit ProgressTracker(const MergeWriter::FlushProgress& progress,
                           size_t count) noexcept
    : _progress(&progress), _count(count) {
    SDB_ASSERT(progress);
  }

  bool operator()(size_t hits = 1) {
    _hits += hits;
    if (_hits > _count) {
      _hits = 0;
      _valid = (*_progress)();
    }
    return _valid;
  }

  explicit operator bool() const noexcept { return _valid; }

 private:
  const MergeWriter::FlushProgress* _progress;
  const size_t _count;
  size_t _hits{0};
  bool _valid{true};
};

class CompoundPostings : public TermPostings {
 public:
  struct PostingsT {
    TermPostings* it;
    const DocRemap* remap;
  };
  using IteratorsT = TrackedVector<PostingsT>;

  static constexpr auto kProgressStepDocs = size_t{1} << size_t{14};

  CompoundPostings(const MergeWriter::FlushProgress& progress,
                   TrackedAllocator<> alloc) noexcept
    : _iterators{alloc}, _progress(progress, kProgressStepDocs) {}

  template<typename Func>
  void Reset(Func&& func, IndexFeatures features) {
    func(_iterators);
    _current_itr = 0;
    _at = 0;
    _size = 0;
    _has_freq = IndexFeatures::None != (features & IndexFeatures::Freq);
    _has_pos = IndexFeatures::None != (features & IndexFeatures::Pos);
  }

  void Clear() noexcept { _iterators.clear(); }

  size_t Size() const noexcept { return _iterators.size(); }

  bool Aborted() const noexcept { return !static_cast<bool>(_progress); }

  uint32_t NextDocs(doc_id_t* docs, uint32_t* freqs) final;

  void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                     uint32_t n) final {
    SDB_ASSERT(_current_itr < _iterators.size());
    _iterators[_current_itr].it->NextPositions(pos, offs_start, offs_len, n);
  }

 private:
  uint32_t NextLive(TermPostings& it, const DocRemap& remap, doc_id_t* docs,
                    uint32_t* freqs);

  IteratorsT _iterators;
  size_t _current_itr{0};
  ProgressTracker _progress;
  doc_id_t _docs[doc_limits::kBlockSize];
  uint32_t _freqs[doc_limits::kBlockSize];
  uint32_t _at{0};
  uint32_t _size{0};
  bool _has_freq{false};
  bool _has_pos{false};
};

uint32_t CompoundPostings::NextDocs(doc_id_t* docs, uint32_t* freqs) {
  for (; _current_itr < _iterators.size(); ++_current_itr) {
    auto& [it, remap] = _iterators[_current_itr];
    uint32_t n = 0;
    if (remap->id_map.empty()) {
      n = it->NextDocs(docs, freqs);
      const auto shift = remap->base_id - doc_limits::min();
      for (uint32_t i = 0; i != n; ++i) {
        docs[i] += shift;
      }
    } else {
      n = NextLive(*it, *remap, docs, freqs);
    }
    if (n != 0) {
      if (!_progress(n)) {
        _iterators.clear();
        return 0;
      }
      return n;
    }
  }
  return 0;
}

uint32_t CompoundPostings::NextLive(TermPostings& it, const DocRemap& remap,
                                    doc_id_t* docs, uint32_t* freqs) {
  while (true) {
    if (_at == _size) {
      _size = it.NextDocs(_docs, _freqs);
      _at = 0;
      if (_size == 0) {
        return 0;
      }
    }
    uint64_t skip = 0;
    for (; _at != _size && remap.IsMasked(_docs[_at]); ++_at) {
      if (_has_pos) {
        skip += _freqs[_at];
      }
    }
    if (skip != 0) {
      it.SkipPositions(skip);
    }
    uint32_t n = 0;
    for (; _at != _size && !remap.IsMasked(_docs[_at]); ++_at, ++n) {
      docs[n] = remap.Remap(_docs[_at]);
      if (_has_freq) {
        freqs[n] = _freqs[_at];
      }
    }
    if (n != 0) {
      return n;
    }
  }
}

class CompoundTermIterator : public TermOnlyIterator {
 public:
  CompoundTermIterator(const CompoundTermIterator&) = delete;
  CompoundTermIterator& operator=(const CompoundTermIterator&) = delete;

  static constexpr const size_t kProgressStepTerms = size_t{1} << 7;

  CompoundTermIterator(const MergeWriter::FlushProgress& progress,
                       TrackedAllocator<> alloc)
    : _arena{alloc.Budget()},
      _term_iterator_mask{alloc},
      _term_iterators{alloc},
      _doc_itr{progress, alloc},
      _progress{progress, kProgressStepTerms} {}

  bool Aborted() const {
    return !static_cast<bool>(_progress) || _doc_itr.Aborted();
  }

  void Reset(const FieldMeta& meta) noexcept {
    _current_term = {};
    _meta = &meta;
    _doc_itr.Clear();
    _term_iterator_mask.clear();
    _term_iterators.clear();
    _arena.Rewind();
  }

  const FieldMeta& Meta() const noexcept { return *_meta; }

  void Add(const TermReader& reader, const DocRemap& remap);

  Attribute* GetMutable(TypeInfo::type_id) noexcept final {
    SDB_ASSERT(false);
    return nullptr;
  }

  bool next() final;

  TermPostings& postings(IndexFeatures) final;

  bytes_view value() const noexcept final { return _current_term; }

 private:
  struct TermIteratorImpl {
    SeekTermIterator::ptr it;
    const DocRemap* remap;
  };

  ArenaAllocator _arena;
  bytes_view _current_term;
  const FieldMeta* _meta{};
  TrackedVector<size_t> _term_iterator_mask;
  TrackedVector<TermIteratorImpl> _term_iterators;
  CompoundPostings _doc_itr;
  ProgressTracker _progress;
};

void CompoundTermIterator::Add(const TermReader& reader,
                               const DocRemap& remap) {
  _term_iterator_mask.emplace_back(_term_iterators.size());
  _term_iterators.emplace_back(reader.iterator(_arena), &remap);
}

bool CompoundTermIterator::next() {
  _progress();

  if (Aborted()) {
    _term_iterators.clear();
    _term_iterator_mask.clear();
    return false;
  }

  for (const auto itr_id : _term_iterator_mask) {
    auto& it = _term_iterators[itr_id].it;
    SDB_ASSERT(it);
    if (!it->next()) {
      it = nullptr;
    }
  }

  _term_iterator_mask.clear();
  _current_term = {};

  for (size_t i = 0, count = _term_iterators.size(); i != count; ++i) {
    auto& it = _term_iterators[i].it;
    if (!it) {
      continue;
    }
    const bytes_view value = it->value();
    SDB_ASSERT(!IsNull(value));
    SDB_ASSERT(_term_iterator_mask.empty() == IsNull(_current_term));
    if (!IsNull(_current_term)) {
      const auto cmp = value.compare(_current_term);
      if (cmp > 0) {
        continue;
      }
      if (cmp < 0) {
        _term_iterator_mask.clear();
      }
    }
    _current_term = value;
    _term_iterator_mask.emplace_back(i);
  }

  return !IsNull(_current_term);
}

TermPostings& CompoundTermIterator::postings(IndexFeatures) {
  auto add_iterators = [this](CompoundPostings::IteratorsT& itrs) {
    itrs.clear();
    itrs.reserve(_term_iterator_mask.size());
    for (const auto itr_id : _term_iterator_mask) {
      const auto& term_itr = _term_iterators[itr_id];
      SDB_ASSERT(term_itr.it);
      itrs.emplace_back(&term_itr.it->postings(Meta().index_features),
                        term_itr.remap);
    }
  };

  _doc_itr.Reset(add_iterators, Meta().index_features);
  return _doc_itr;
}

class CompoundFieldIterator final : public BasicTermReader {
 public:
  static constexpr const size_t kProgressStepFields = size_t{1};

  CompoundFieldIterator(size_t size, const MergeWriter::FlushProgress& progress,
                        const IndexFieldOptions* field_options,
                        TrackedAllocator<> alloc)
    : _field_iterator_mask{alloc},
      _field_iterators{alloc},
      _term_itr(progress, alloc),
      _progress(progress, kProgressStepFields),
      _field_options{field_options} {
    _field_iterators.reserve(size);
    _field_iterator_mask.reserve(size);
  }

  void Add(const SegmentView& reader, const DocRemap& remap);
  bool Next();
  size_t Size() const noexcept { return _field_iterators.size(); }

  const FieldMeta& Meta() const noexcept {
    SDB_ASSERT(_current_meta);
    return *_current_meta;
  }

  DictRef Dict() const noexcept {
    return {.layout = _layout, .member = _current.member};
  }

  field_id id() const noexcept final { return Meta().id; }
  FieldProperties properties() const noexcept final { return _props; }
  void SampleTerms(
    uint64_t bytes, TrackedAllocator<> alloc,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final;
  TermOnlyIterator& iterator() const final;

  bool Aborted() const {
    return !static_cast<bool>(_progress) || _term_itr.Aborted();
  }

  void SetProperties(FieldProperties props) noexcept { _props = props; }

 private:
  struct FieldIteratorImpl {
    std::span<const field_id> ids;
    size_t pos;
    size_t at;
    const SegmentView* reader;
    const DocRemap* remap;
  };

  struct TermIteratorImpl {
    size_t itr_id;
    const TermReader* reader;
  };

  const TermReader* Current(FieldIteratorImpl& it) const;

  FieldProperties _props;
  DictKey _current{.id = field_limits::invalid(), .member = {}};
  DictLayout _layout = DictLayout::String;
  FieldMeta _synthesized_meta;
  const FieldMeta* _current_meta{&FieldMeta::kEmpty};
  TrackedVector<TermIteratorImpl> _field_iterator_mask;
  TrackedVector<FieldIteratorImpl> _field_iterators;
  mutable CompoundTermIterator _term_itr;
  ProgressTracker _progress;
  const IndexFieldOptions* _field_options;
};

void CompoundFieldIterator::Add(const SegmentView& reader,
                                const DocRemap& remap) {
  _field_iterators.emplace_back(reader.FieldIds(), size_t{0}, size_t{0},
                                &reader, &remap);
}

const TermReader* CompoundFieldIterator::Current(FieldIteratorImpl& it) const {
  for (; it.pos < it.ids.size(); ++it.pos, it.at = 0) {
    const auto id = it.ids[it.pos];
    if (_field_options &&
        _field_options->GetFieldKind(id) != FieldKind::Index) {
      continue;
    }
    if (const auto fields = it.reader->Fields(id); it.at < fields.size()) {
      return fields[it.at];
    }
  }
  return nullptr;
}

bool CompoundFieldIterator::Next() {
  _progress();

  const DictKey none{.id = field_limits::invalid(), .member = {}};
  if (Aborted()) {
    _field_iterator_mask.clear();
    _field_iterators.clear();
    _current = none;
    return false;
  }

  for (auto& entry : _field_iterator_mask) {
    ++_field_iterators[entry.itr_id].at;
  }

  _field_iterator_mask.clear();
  _current = none;

  for (size_t i = 0, count = _field_iterators.size(); i != count; ++i) {
    auto& field_itr = _field_iterators[i];
    const auto* field_terms = Current(field_itr);
    if (!field_terms) {
      continue;
    }
    const auto dict = field_terms->meta().dict;
    const DictKey key{.id = field_itr.ids[field_itr.pos],
                      .member = dict.member};
    const bool first = !field_limits::valid(_current.id) || key < _current;
    if (!first && key != _current) {
      continue;
    }
    if (first) {
      _field_iterator_mask.clear();
      _layout = dict.layout;
    }
    SDB_ASSERT(dict.layout == _layout);
    const auto features = field_terms->meta().index_features;
    _synthesized_meta.index_features =
      _field_iterator_mask.empty()
        ? features
        : _synthesized_meta.index_features & features;
    key_width =
      _field_iterator_mask.empty() || key_width == field_terms->key_width
        ? field_terms->key_width
        : 0;
    _current = key;
    _field_iterator_mask.emplace_back(TermIteratorImpl{i, field_terms});
  }

  if (!field_limits::valid(_current.id)) {
    _current_meta = &FieldMeta::kEmpty;
    return false;
  }
  _synthesized_meta.id = _current.id;
  _current_meta = &_synthesized_meta;
  return true;
}

void CompoundFieldIterator::SampleTerms(
  uint64_t bytes, TrackedAllocator<> alloc,
  absl::FunctionRef<void(std::span<const bytes_view>)> visit) const {
  if (_field_iterator_mask.empty()) {
    return;
  }
  const uint64_t share = bytes / _field_iterator_mask.size();
  for (const auto& segment : _field_iterator_mask) {
    segment.reader->SampleTerms(share, alloc, visit);
  }
}

TermOnlyIterator& CompoundFieldIterator::iterator() const {
  _term_itr.Reset(Meta());
  for (const auto& segment : _field_iterator_mask) {
    _term_itr.Add(*(segment.reader), *(_field_iterators[segment.itr_id].remap));
  }
  return _term_itr;
}

bool ComputeFieldMeta(FieldMetaMapT& field_meta_map,
                      IndexFeatures& index_features, const SegmentView& reader,
                      const IndexFieldOptions* field_options) {
  for (auto id : reader.FieldIds()) {
    if (field_options && field_options->GetFieldKind(id) != FieldKind::Index) {
      continue;
    }
    const auto fields = reader.Fields(id);
    if (fields.empty()) {
      continue;
    }
    auto& field = field_meta_map[id];
    const auto layout = fields.front()->meta().dict.layout;
    if (!field.layout) {
      field.layout = layout;
    } else if (*field.layout != layout) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                      ERR_MSG("merge: field ", id,
                              " has different dictionary layouts in its "
                              "segments"));
    }
    for (const auto* term_reader : fields) {
      auto& merged =
        field.members[static_cast<size_t>(term_reader->meta().dict.member)];
      const auto features = term_reader->meta().index_features;
      index_features |= features;
      merged.features = merged.present ? merged.features & features : features;
      merged.keyed = merged.keyed || term_reader->size() != 1 ||
                     (merged.present && merged.single != term_reader->min());
      if (!merged.present) {
        merged.single = term_reader->min();
        merged.present = true;
      }
    }
  }
  return true;
}

uint64_t KeyedDicts(const FieldMetaMapT& field_meta_map) noexcept {
  uint64_t count = 0;
  for (const auto& [id, field] : field_meta_map) {
    for (const auto& member : field.members) {
      count += member.keyed ? term_dict::KeyedDictsOf(member.features) : 0;
    }
  }
  return count;
}

doc_id_t ComputeDocIds(std::span<doc_id_t>& doc_id_map,
                       const SegmentView& reader, doc_id_t next_id) {
  SDB_ASSERT(doc_id_map.size() == reader.Docs() + doc_limits::min());
  auto mask = MakeGenericDocsMask(reader);
  uint32_t live[detail::kWindowDocs + doc_limits::kDocsSlack];
  const auto end = LiveEnd(reader);
  for (auto window = doc_limits::min(); window < end;) {
    const auto count = std::min(end - window, detail::kWindowDocs);
    const auto alive = mask.FillLive(window, count, live);
    auto* IRS_RESTRICT out = doc_id_map.data() + window;
    for (uint32_t i = 0; i != alive; ++i) {
      out[live[i]] = next_id + i;
    }
    next_id += alive;
    window += count;
  }
  return next_id;
}

const MergeWriter::FlushProgress kProgressNoop = [] { return true; };

struct NormPiece {
  const MergeSource* source;
  const NormColumnReader* reader;
  size_t region;
  NormStats planned;
};

constexpr size_t kNormMergeChunk = 64 * 1024;

void MergeNormPiece(const NormPiece& piece, NormColumnWriter& writer,
                    TrackedVector<uint32_t>& values) {
  if (piece.reader == nullptr) {
    for (auto left = piece.planned.rows; left != 0;) {
      const auto n = std::min<uint64_t>(left, kNormMergeChunk);
      values.assign(n, 0);
      writer.Write(values);
      left -= n;
    }
    return;
  }
  const auto& src = *piece.source;
  const auto& region = piece.reader->Region(piece.region);
  const bool has_mask = src.reader->HasDeletes();
  auto mask = MakeGenericDocsMask(*src.reader);
  uint32_t live[detail::kWindowDocs + doc_limits::kDocsSlack];
  for (auto doc = region.first_doc; doc != region.end_doc;) {
    const auto n = std::min<size_t>(region.end_doc - doc, kNormMergeChunk);
    values.resize(n);
    piece.reader->Decode(doc, n, values.data());
    if (has_mask) {
      size_t kept = 0;
      for (size_t at = 0; at < n;) {
        const auto count =
          static_cast<doc_id_t>(std::min<size_t>(n - at, detail::kWindowDocs));
        const auto alive =
          mask.FillLive(static_cast<doc_id_t>(doc + at), count, live);
        const auto* from = values.data() + at;
        for (uint32_t i = 0; i != alive; ++i) {
          values[kept++] = from[live[i]];
        }
        at += count;
      }
      values.resize(kept);
    }
    writer.Write(values);
    doc += static_cast<doc_id_t>(n);
  }
}

field_id MergeNormColumnFromSources(SegmentNormsWriter& norms, field_id id,
                                    DictRef dict,
                                    std::span<const MergeSource> sources,
                                    const IndexFieldOptions* field_options,
                                    TrackedAllocator<> alloc) {
  TrackedVector<NormPiece> pieces{alloc};
  bool any_source_has_norm = false;
  for (const auto& src : sources) {
    const NormColumnReader* reader = nullptr;
    if (const auto* source_terms = src.reader->Field(id, dict);
        source_terms && field_limits::valid(source_terms->meta().norm)) {
      reader =
        src.reader->Base().Index().Norms().Column(source_terms->meta().norm);
    }
    if (!reader) {
      if (src.alive_count != 0) {
        pieces.push_back(
          {&src, nullptr, 0, NormStats{.rows = src.alive_count, .min = 0}});
      }
      continue;
    }
    SDB_ASSERT(reader->RowCount() == src.reader->Docs());
    any_source_has_norm = true;
    for (size_t r = 0; r != reader->RegionCount(); ++r) {
      pieces.push_back({&src, reader, r, reader->Stats(r)});
    }
  }
  if (!any_source_has_norm || !field_options) {
    return field_limits::invalid();
  }
  const auto out_id = field_options->GetNormColumnId(id);
  SDB_ENSURE(field_limits::valid(out_id),
             "MergeNormColumnFromSources: GetNormColumnId did not "
             "mint a valid id for field ",
             id);
  auto& writer = norms.Stream(out_id);
  TrackedVector<uint32_t> values{alloc};
  for (size_t i = 0; i != pieces.size();) {
    auto planned = pieces[i].planned;
    const auto layout = PickNormLayout(planned);
    size_t j = i + 1;
    for (; j != pieces.size(); ++j) {
      const auto next = PickNormLayout(pieces[j].planned);
      if (next.bits != layout.bits || next.value != layout.value) {
        break;
      }
      planned.Merge(pieces[j].planned);
    }
    writer.OpenRegion(planned);
    for (; i != j; ++i) {
      MergeNormPiece(pieces[i], writer, values);
    }
    writer.CloseRegion();
  }
  writer.Finalize();
  return out_id;
}

using MergedNormIdMap = containers::TrackedFlatHashMap<field_id, field_id>;

MergedNormIdMap MergeNorms(SegmentNormsWriter& norms,
                           std::span<const MergeSource> sources,
                           const FieldMetaMapT& field_meta_map,
                           const IndexFieldOptions* field_options,
                           TrackedAllocator<> alloc) {
  MergedNormIdMap out{alloc};
  for (const auto& [id, field] : field_meta_map) {
    const auto& strings =
      field.members[static_cast<size_t>(DictMember::Strings)];
    if (!strings.present ||
        !IsSubsetOf(IndexFeatures::Norm, strings.features)) {
      continue;
    }
    const DictRef dict{.layout = *field.layout, .member = DictMember::Strings};
    const auto new_norm_id = MergeNormColumnFromSources(
      norms, id, dict, sources, field_options, alloc);
    if (field_limits::valid(new_norm_id)) {
      out.emplace(id, new_norm_id);
    }
  }
  return out;
}

bool WriteFields(FieldSink& field_writer, const irs::FlushState& flush_state,
                 CompoundFieldIterator& field_itr,
                 const MergedNormIdMap& merged_norm_ids, uint64_t keyed_dicts) {
  field_writer.prepare(flush_state, keyed_dicts);

  while (field_itr.Next()) {
    const auto dict = field_itr.Dict();
    const DictKey key{.id = field_itr.Meta().id, .member = dict.member};
    if (!IsTermMember(dict.member)) {
      if (auto& terms = field_itr.iterator(); terms.next()) {
        SDB_ASSERT(terms.value() == kSlotTerm);
        field_writer.WriteSlot(key.id, dict,
                               terms.postings(IndexFeatures::None));
      }
      continue;
    }

    FieldProperties props;
    props.index_features = field_itr.Meta().index_features;

    if (IsSubsetOf(IndexFeatures::Norm, props.index_features)) {
      const auto it = merged_norm_ids.find(key.id);
      if (it != merged_norm_ids.end()) {
        props.norm = it->second;
      }
    }

    field_itr.SetProperties(props);
    field_writer.write(dict, field_itr);
  }

  field_writer.end();

  return !field_itr.Aborted();
}

void CarveIdMaps(std::span<MergeWriter::ReaderCtx> readers,
                 TrackedUniquePtr<doc_id_t[]>& pool, TrackedAllocator<> alloc) {
  if (pool) {
    return;
  }
  size_t total = 0;
  for (const auto& ctx : readers) {
    if (ctx.reader->LiveDocs() != ctx.reader->Docs()) {
      total += ctx.reader->Docs() + doc_limits::min();
    }
  }
  if (total == 0) {
    return;
  }
  pool = MakeTrackedUniqueForOverwrite<doc_id_t[]>(alloc, total);
  absl::c_fill(std::span{pool.get(), total}, doc_limits::eof());
  size_t offset = 0;
  for (auto& ctx : readers) {
    if (ctx.reader->LiveDocs() != ctx.reader->Docs()) {
      const size_t size = ctx.reader->Docs() + doc_limits::min();
      ctx.remap.id_map = {pool.get() + offset, size};
      offset += size;
    }
  }
}

bool ComputeDocMappingsAndFieldMeta(std::span<MergeWriter::ReaderCtx> readers,
                                    TrackedUniquePtr<doc_id_t[]>& id_maps,
                                    TrackedAllocator<> alloc, doc_id_t& docs,
                                    FieldMetaMapT& field_meta_map,
                                    CompoundFieldIterator& fields_itr,
                                    IndexFeatures& index_features,
                                    const IndexFieldOptions* field_options) {
  CarveIdMaps(readers, id_maps, alloc);
  doc_id_t base_id = doc_limits::min();
  for (auto& reader_ctx : readers) {
    SDB_ASSERT(reader_ctx.reader);
    auto& reader = *reader_ctx.reader;
    const auto docs_count = reader.Docs();
    SDB_ENSURE(
      base_id - doc_limits::min() + reader.LiveDocs() <= doc_limits::kMaxDocs,
      "a merge into one segment of more than ", doc_limits::kMaxDocs,
      " documents");
    reader_ctx.remap.base_id = base_id;
    if (reader.LiveDocs() == docs_count) {
      base_id += static_cast<doc_id_t>(docs_count);
    } else {
      base_id = ComputeDocIds(reader_ctx.remap.id_map, reader, base_id);
    }
    if (!doc_limits::valid(base_id)) {
      return false;
    }
    if (!ComputeFieldMeta(field_meta_map, index_features, reader,
                          field_options)) {
      return false;
    }
    fields_itr.Add(reader, reader_ctx.remap);
  }
  docs = base_id - doc_limits::min();
  return true;
}

TrackedVector<MergeSource> Sources(
  std::span<const MergeWriter::ReaderCtx> readers, TrackedAllocator<> alloc) {
  TrackedVector<MergeSource> sources{alloc};
  sources.reserve(readers.size());
  for (const auto& ctx : readers) {
    sources.push_back(MergeSource{
      .reader = ctx.reader,
      .col_reader = &ctx.reader->Base().Columns(),
      .alive_count = static_cast<uint64_t>(ctx.reader->LiveDocs()),
    });
  }
  return sources;
}

}  // namespace

MergeWriter::MergeWriter(std::shared_ptr<const SegmentDirectory> directory,
                         const SegmentWriterOptions& options,
                         TrackedAllocator<> alloc)
  : _directory{std::move(directory)},
    _alloc{alloc},
    _readers{alloc},
    _scorer{options.scorer},
    _field_options{options.field_options} {}

void MergeWriter::Reset(std::span<const SegmentView> sources) {
  for (auto& ctx : _readers) {
    ctx.remap.id_map = {};
  }
  _id_maps.reset();
  _readers.reserve(_readers.size() + sources.size());
  for (const auto& source : sources) {
    _readers.push_back(ReaderCtx{.reader = &source});
  }
}

WrittenSegment MergeWriter::Flush(uint64_t id, const FlushProgress& progress,
                                  const Workers* workers) {
  bool result = false;
  FileTracker tracker{_directory->Fs(), _directory->Root(), FileName(id), 0,
                      _directory->Released()};
  Finally remove = [&]() noexcept {
    if (!result) [[unlikely]] {
      tracker.Remove();
    }
  };

  const auto& progress_callback = progress ? progress : kProgressNoop;

  FieldMetaMapT field_meta_map{FieldMetaMapT::allocator_type{_alloc}};
  CompoundFieldIterator fields_itr{_readers.size(), progress_callback,
                                   _field_options, _alloc};
  IndexFeatures index_features{IndexFeatures::None};
  doc_id_t docs = 0;
  if (!ComputeDocMappingsAndFieldMeta(_readers, _id_maps, _alloc, docs,
                                      field_meta_map, fields_itr,
                                      index_features, _field_options) ||
      !progress_callback()) {
    return {};
  }

  const auto sources = Sources(_readers, _alloc);
  ColWriter col_writer{_directory->Db(), tracker, _alloc, WriteTier::Merge};
  col_writer.SetFieldOptions(_field_options);
  SegmentNormsWriter norms_writer{tracker, _alloc};
  const auto merged_norm_ids =
    MergeNorms(norms_writer, sources, field_meta_map, _field_options, _alloc);
  if (!progress_callback() ||
      (!sources.empty() &&
       !MergeInto(sources, col_writer, _field_options, progress_callback)) ||
      !col_writer.Commit(docs, progress_callback)) {
    return {};
  }
  auto columns = col_writer.TakeReader();

  const Workers serial{duckdb::TaskScheduler::GetScheduler(_directory->Db())};
  const auto& build = workers ? *workers : serial;
  IndexWriter idx{tracker, _alloc};
  if (!idx.BuildVectors(*columns, _field_options, sources, _directory->Hnsw(),
                        build, progress_callback)) {
    return {};
  }
  auto norms = norms_writer.Commit(docs);
  if (!progress_callback()) {
    return {};
  }

  const auto& readable =
    norms.readable.emplace(GlobalAccount(), norms.file, norms.specs);
  PostingsInputs postings;
  if (docs != 0) {
    const FlushState state{
      .tracker = tracker,
      .norms = &readable,
      .scorer = _scorer,
      .doc_count = docs,
      .index_features = index_features,
      .index = &idx,
      .clusters = idx.Clusters(),
      .alloc = _alloc,
    };
    term_dict::FieldWriter field_writer{/*compaction=*/true, _alloc};
    if (!WriteFields(field_writer, state, fields_itr, merged_norm_ids,
                     KeyedDicts(field_meta_map))) {
      return {};
    }
    postings = field_writer.TakePostings();
  }
  auto inputs = idx.Commit(std::move(postings), std::move(norms));
  if (!progress_callback() || docs == 0) {
    return {};
  }
  WrittenSegment written{
    .segment = OpenWritten(_directory, tracker, id, docs, std::move(columns),
                           std::move(inputs), {}),
  };
  result = true;
  return written;
}

WrittenSegment MergeWriter::FlushPiece(uint64_t id) {
  FileTracker tracker{_directory->Fs(), _directory->Root(), FileName(id)};
  const absl::Cleanup remove = [&] { tracker.Remove(); };
  FieldMetaMapT field_meta_map{FieldMetaMapT::allocator_type{_alloc}};
  CompoundFieldIterator fields_itr{_readers.size(), kProgressNoop,
                                   _field_options, _alloc};
  IndexFeatures index_features{IndexFeatures::None};
  doc_id_t docs = 0;
  if (!ComputeDocMappingsAndFieldMeta(_readers, _id_maps, _alloc, docs,
                                      field_meta_map, fields_itr,
                                      index_features, _field_options) ||
      docs == 0) {
    return {};
  }

  const auto sources = Sources(_readers, _alloc);
  SegmentNormsWriter norms_writer{tracker, _alloc};
  const auto merged_norm_ids =
    MergeNorms(norms_writer, sources, field_meta_map, _field_options, _alloc);
  auto norms = norms_writer.Commit(docs);
  auto columns = MakeTrackedShared<const SegmentColumns>(
    GlobalAccount(), _directory->Db(), [&](ArenaAllocator& arena) {
      return ConcatInMemory(_directory->Db(), sources, _field_options, arena);
    });
  auto index = MakeTrackedShared<SegmentIndex>(GlobalAccount());
  PieceFieldWriter field_writer{*index, /*compaction=*/true, _alloc};
  const FlushState state{
    .tracker = tracker,
    .doc_count = docs,
    .index_features = index_features,
    .alloc = _alloc,
  };
  if (!WriteFields(field_writer, state, fields_itr, merged_norm_ids,
                   KeyedDicts(field_meta_map))) {
    return {};
  }
  return MakePiece(*_directory, tracker, id, docs, std::move(columns),
                   std::move(norms), std::move(index),
                   field_writer.TakePostings(), nullptr);
}

}  // namespace irs
