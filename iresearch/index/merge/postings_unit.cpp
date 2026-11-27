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

#include "iresearch/index/merge/postings_unit.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/synchronization/mutex.h>

#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/formats/index/idx_writer.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/index/index_reader.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/index/merge/merged_terms.tpp"
#include "iresearch/index/merge/partition_tasks.hpp"
#include "iresearch/index/merge/term_ranges.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/memory.hpp"

namespace irs {
namespace {

template<typename Postings>
class CompoundFieldIterator final : public BasicTermReader {
 public:
  static constexpr size_t kProgressStepFields = size_t{1};

  CompoundFieldIterator(const MergeDocMap& inputs,
                        const MergeProgress& progress,
                        const IndexFieldOptions* field_options)
    : _term_itr(progress),
      _progress(progress, kProgressStepFields),
      _field_options{field_options} {
    _field_iterators.reserve(inputs.size());
    _field_iterator_mask.reserve(inputs.size());
    for (const auto& input : inputs) {
      _field_iterators.emplace_back(input.reader->field_ids(), size_t{0},
                                    size_t{0}, input.reader, &input.remap);
    }
  }

  bool Next();

  const FieldMeta& Meta() const noexcept { return _synthesized_meta; }

  DictKey Key() const noexcept {
    return {.id = _synthesized_meta.id,
            .member = _synthesized_meta.dict.member};
  }

  field_id id() const noexcept final { return Meta().id; }
  FieldProperties properties() const noexcept final { return _props; }
  void SampleTerms(
    uint64_t bytes,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final;
  TermOnlyIterator::ptr iterator() const final;

  bool Aborted() const {
    return !static_cast<bool>(_progress) || _term_itr.Aborted();
  }

  void SetProperties(FieldProperties props) noexcept { _props = props; }

 private:
  struct FieldIteratorImpl {
    std::span<const field_id> ids;
    size_t pos;
    size_t at;
    const SubReader* reader;
    const DocRemap* remap;
  };

  struct TermIteratorImpl {
    size_t itr_id;
    const TermReader* reader;
  };

  const TermReader* Current(FieldIteratorImpl& it) const;

  FieldProperties _props;
  FieldMeta _synthesized_meta;
  std::vector<TermIteratorImpl> _field_iterator_mask;
  std::vector<FieldIteratorImpl> _field_iterators;
  mutable CompoundTermIterator<Postings> _term_itr;
  ProgressTracker _progress;
  const IndexFieldOptions* _field_options;
};

template<typename Postings>
const TermReader* CompoundFieldIterator<Postings>::Current(
  FieldIteratorImpl& it) const {
  for (; it.pos < it.ids.size(); ++it.pos, it.at = 0) {
    const auto id = it.ids[it.pos];
    if (!IsIndexField(_field_options, id)) {
      continue;
    }
    if (const auto fields = it.reader->fields(id); it.at < fields.size()) {
      return fields[it.at];
    }
  }
  return nullptr;
}

template<typename Postings>
bool CompoundFieldIterator<Postings>::Next() {
  if (Aborted() || !_progress()) {
    _field_iterator_mask.clear();
    _field_iterators.clear();
    return false;
  }

  for (auto& entry : _field_iterator_mask) {
    ++_field_iterators[entry.itr_id].at;
  }

  _field_iterator_mask.clear();

  for (size_t i = 0, count = _field_iterators.size(); i != count; ++i) {
    auto& field_itr = _field_iterators[i];
    const auto* field_terms = Current(field_itr);
    if (!field_terms) {
      continue;
    }
    const auto& meta = field_terms->meta();
    const DictKey key{.id = field_itr.ids[field_itr.pos],
                      .member = meta.dict.member};
    if (_field_iterator_mask.empty() || key < Key()) {
      _field_iterator_mask.clear();
      _synthesized_meta.id = key.id;
      _synthesized_meta.dict = meta.dict;
      _synthesized_meta.index_features = meta.index_features;
      key_width = field_terms->key_width;
    } else if (key == Key()) {
      SDB_ASSERT(meta.dict.layout == _synthesized_meta.dict.layout);
      _synthesized_meta.index_features &= meta.index_features;
      if (key_width != field_terms->key_width) {
        key_width = 0;
      }
    } else {
      continue;
    }
    _field_iterator_mask.emplace_back(i, field_terms);
  }

  return !_field_iterator_mask.empty();
}

template<typename Postings>
void CompoundFieldIterator<Postings>::SampleTerms(
  uint64_t bytes,
  absl::FunctionRef<void(std::span<const bytes_view>)> visit) const {
  if (_field_iterator_mask.empty()) {
    return;
  }
  const uint64_t share = bytes / _field_iterator_mask.size();
  for (const auto& segment : _field_iterator_mask) {
    segment.reader->SampleTerms(share, visit);
  }
}

template<typename Postings>
TermOnlyIterator::ptr CompoundFieldIterator<Postings>::iterator() const {
  _term_itr.Reset(Meta());
  for (const auto& segment : _field_iterator_mask) {
    _term_itr.Add(*segment.reader, *_field_iterators[segment.itr_id].remap);
  }
  return memory::to_managed<TermOnlyIterator>(_term_itr);
}

void WriteParts(term_dict::FieldWriter& writer,
                const term_dict::PartsField& field,
                const MergeWorkers& workers) {
  const auto count = field.parts.size();
  std::vector<std::unique_ptr<term_dict::PartBlocks>> built(count);
  absl::Mutex mutex;
  size_t appended = 0;
  ForEachPartition(count, workers, [&](size_t part) {
    auto run = std::make_unique<term_dict::PartBlocks>(field, part);
    absl::MutexLock lock{&mutex};
    built[part] = std::move(run);
    for (; appended != count && built[appended]; ++appended) {
      writer.AppendPart(*built[appended]);
      built[appended].reset();
    }
  });
  writer.EndParts(field);
}

template<typename Postings>
bool WriteFields(const FlushState& flush_state, PostingsOutputs outputs,
                 const MergeDocMap& inputs,
                 const IndexFieldOptions* field_options,
                 const MergeProgress& progress,
                 const MergedNormIdMap& merged_norm_ids, IdxWriter& idx,
                 std::span<const BasicTermReader* const> extra,
                 std::span<const std::unique_ptr<TermRangeMerge>> ranges,
                 uint64_t keyed_dicts, const MergeWorkers& workers,
                 PostingsInputs& postings) {
  CompoundFieldIterator<Postings> field_itr{inputs, progress, field_options};
  term_dict::FieldWriter field_writer{/*compaction=*/true};
  field_writer.SetIdxWriter(idx);
  field_writer.prepare(flush_state, keyed_dicts + extra.size(),
                       std::move(outputs));

  std::vector<const BasicTermReader*> sorted_extra(extra.begin(), extra.end());
  absl::c_sort(sorted_extra,
               [](const BasicTermReader* lhs, const BasicTermReader* rhs) {
                 return lhs->id() < rhs->id();
               });
  const auto extra_key = [](const BasicTermReader* reader) {
    return DictKey{.id = reader->id(), .member = DictMember::Strings};
  };
  const auto write_extra = [&](const BasicTermReader& reader) {
    field_writer.write(StringLayout::kStrings, reader);
  };
  size_t ei = 0;
  const size_t en = sorted_extra.size();

  while (field_itr.Next()) {
    const auto& meta = field_itr.Meta();
    const auto key = field_itr.Key();
    while (ei < en && extra_key(sorted_extra[ei]) < key) {
      write_extra(*sorted_extra[ei]);
      ++ei;
    }

    if (ei < en && extra_key(sorted_extra[ei]) == key) {
      SDB_ASSERT(meta.dict.layout == DictLayout::String);
      write_extra(*sorted_extra[ei]);
      ++ei;
      continue;
    }

    if (IsSubsetOf(IndexFeatures::Vec, meta.index_features)) {
      continue;
    }

    if (!IsTermMember(meta.dict.member)) {
      if (auto terms = field_itr.iterator(); terms->next()) {
        SDB_ASSERT(terms->value() == kSlotTerm);
        field_writer.WriteSlot(key.id, meta.dict,
                               *terms->postings(IndexFeatures::None));
      }
      continue;
    }

    field_itr.SetProperties(
      MergedFieldProperties(key.id, meta.index_features, merged_norm_ids));

    if (auto* range = FindTermRange(ranges, key)) {
      const auto parts = range->Parts();
      WriteParts(
        field_writer,
        field_writer.BeginParts(meta.dict, field_itr, parts, range->DocCount()),
        workers);
      range->ReleaseParts();
      continue;
    }

    field_writer.write(meta.dict, field_itr);
  }

  while (ei < en) {
    write_extra(*sorted_extra[ei]);
    ++ei;
  }

  field_writer.end();
  postings = field_writer.TakePostings();
  return !field_itr.Aborted();
}

}  // namespace

FieldProperties MergedFieldProperties(field_id id, IndexFeatures features,
                                      const MergedNormIdMap& merged_norm_ids) {
  FieldProperties props{.index_features = features};
  if (IsSubsetOf(IndexFeatures::Norm, features)) {
    if (const auto it = merged_norm_ids.find(id); it != merged_norm_ids.end()) {
      props.norm = it->second;
    }
  }
  return props;
}

bool WritePostings(const FlushState& flush_state, PostingsOutputs outputs,
                   const MergeDocMap& inputs, MergedDocOrder order,
                   const IndexFieldOptions* field_options,
                   const MergeProgress& progress,
                   const MergedNormIdMap& merged_norm_ids, IdxWriter& idx,
                   std::span<const BasicTermReader* const> extra,
                   std::span<const std::unique_ptr<TermRangeMerge>> ranges,
                   uint64_t keyed_dicts, const MergeWorkers& workers,
                   PostingsInputs& postings) {
  const auto write = [&] {
    switch (order) {
      case MergedDocOrder::Concatenated:
        return WriteFields<CompoundPostings>;
      case MergedDocOrder::Interleaved:
        return WriteFields<SortedPostings>;
      case MergedDocOrder::Permuted:
        return WriteFields<ReorderedPostings>;
    }
    SDB_UNREACHABLE();
  }();
  return write(flush_state, std::move(outputs), inputs, field_options, progress,
               merged_norm_ids, idx, extra, ranges, keyed_dicts, workers,
               postings);
}

}  // namespace irs
