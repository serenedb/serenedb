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

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/index/merge/merged_terms.tpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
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
      _field_iterators.emplace_back(input.reader->FieldIds(), size_t{0},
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
    const SegmentView* reader;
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
    if (const auto fields = it.reader->Fields(id); it.at < fields.size()) {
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

template<typename Postings>
class FieldsItem final : public PostingsItem {
 public:
  FieldsItem(const FlushState& flush_state, const MergeDocMap& inputs,
             const IndexFieldOptions* field_options,
             const MergeProgress& progress,
             const MergedNormIdMap& merged_norm_ids, uint64_t keyed_dicts,
             std::span<const std::unique_ptr<SplitDict>> splits,
             PostingsInputs& postings)
    : _fields{inputs, progress, field_options},
      _merged_norm_ids{merged_norm_ids},
      _splits{splits},
      _postings{postings} {
    _writer.prepare(flush_state, keyed_dicts);
  }

  bool Step() final {
    SDB_ASSERT(!_done);
    if (Failed()) {
      return false;
    }
    if (_writer.Step(PostingsStepBudget())) {
      return !Failed();
    }
    _slot.reset();
    _slot_terms.reset();
    if (_written) {
      _written->Release();
      _written = nullptr;
    }
    if (_split) {
      return StepSplit();
    }
    if (_ended) {
      _postings = _writer.TakePostings();
      _done = true;
      return false;
    }
    while (_fields.Next()) {
      const auto& meta = _fields.Meta();
      const auto key = _fields.Key();
      if (IsSubsetOf(IndexFeatures::Vec, meta.index_features)) {
        continue;
      }
      if (!IsTermMember(meta.dict.member)) {
        auto terms = _fields.iterator();
        if (!terms->next()) {
          continue;
        }
        SDB_ASSERT(terms->value() == kSlotTerm);
        _slot = terms->postings(IndexFeatures::None);
        _slot_terms = std::move(terms);
        _writer.StartSlot(key.id, meta.dict, *_slot);
        return true;
      }
      _fields.SetProperties(
        MergedFieldProperties(key.id, meta.index_features, _merged_norm_ids));
      if (_next_split != _splits.size() && _splits[_next_split]->Key() == key) {
        _split = _splits[_next_split++].get();
        SDB_ASSERT(_fields.key_width == _split->KeyWidth());
        _split_part = 0;
        _writer.StartSplit(meta.dict, _fields, _split->Fsst(), _split->Docs());
        return true;
      }
      _writer.Start(meta.dict, _fields);
      return true;
    }
    if (Failed()) {
      return false;
    }
    SDB_ASSERT(_next_split == _splits.size());
    _writer.StartEnd();
    _ended = true;
    return true;
  }

  bool Failed() const noexcept final { return _fields.Aborted(); }

  void AllowParts(size_t parts) noexcept final { _allowed = parts; }

 private:
  bool StepSplit() {
    if (_split_part != 0) {
      _split->ReleasePart(_split_part - 1);
    }
    if (_split_part == _split->PartCount()) {
      _writer.StartEndSplit();
      _written = std::exchange(_split, nullptr);
      return true;
    }
    if (_next_part == _allowed) {
      return false;
    }
    _writer.StartAppend(_split->Part(_split_part++));
    ++_next_part;
    return true;
  }

  CompoundFieldIterator<Postings> _fields;
  term_dict::FieldWriter _writer{/*compaction=*/true};
  TermOnlyIterator::ptr _slot_terms;
  TermPostings::ptr _slot;
  const MergedNormIdMap& _merged_norm_ids;
  std::span<const std::unique_ptr<SplitDict>> _splits;
  PostingsInputs& _postings;
  SplitDict* _split = nullptr;
  SplitDict* _written = nullptr;
  size_t _next_split = 0;
  size_t _split_part = 0;
  size_t _next_part = 0;
  size_t _allowed = 0;
  bool _ended = false;
  bool _done = false;
};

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

std::unique_ptr<PostingsItem> WritePostings(
  const FlushState& flush_state, const MergeDocMap& inputs,
  MergedDocOrder order, const IndexFieldOptions* field_options,
  const MergeProgress& progress, const MergedNormIdMap& merged_norm_ids,
  uint64_t keyed_dicts, std::span<const std::unique_ptr<SplitDict>> splits,
  PostingsInputs& postings) {
  return Resolve(order,
                 [&]<MergedDocOrder Order>() -> std::unique_ptr<PostingsItem> {
                   return std::make_unique<FieldsItem<MergedPostingsOf<Order>>>(
                     flush_state, inputs, field_options, progress,
                     merged_norm_ids, keyed_dicts, splits, postings);
                 });
}

}  // namespace irs
