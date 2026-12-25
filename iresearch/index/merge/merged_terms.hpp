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

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iresearch/common/sorting/loser_tree.hpp>
#include <limits>
#include <span>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/merge/term_split.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

inline bool IsIndexField(const IndexFieldOptions* field_options, field_id id) {
  return !field_options || field_options->GetFieldKind(id) == FieldKind::Index;
}

template<typename Postings>
class CompoundTermIterator : public TermOnlyIterator {
 public:
  CompoundTermIterator(const CompoundTermIterator&) = delete;
  CompoundTermIterator& operator=(const CompoundTermIterator&) = delete;

  explicit CompoundTermIterator(const MergeProgress& progress)
    : _postings{progress}, _progress{progress, kProgressStepTerms} {}

  bool Aborted() const {
    return !static_cast<bool>(_progress) || _postings.Aborted();
  }

  void Reset(const FieldMeta& meta) noexcept {
    _current_term = {};
    _meta = &meta;
    Release();
    _begin = {};
    _end = {};
    _min = {};
    _max = {};
    _shared = 0;
    _bounded = false;
    _ranged = false;
    _started = false;
  }

  void Release() noexcept {
    _postings.Clear();
    _term_iterator_mask.clear();
    _term_iterators.clear();
  }

  void Add(const TermReader& reader, const DocRemap& remap);

  void Range(bytes_view begin, bytes_view end) noexcept {
    _begin = begin;
    _end = end;
    _ranged = true;
  }

  Attribute* GetMutable(TypeInfo::type_id) noexcept final {
    SDB_ASSERT(false);
    return nullptr;
  }

  bool next() final;

  TermPostings& postings() final;

  SingleDoc single() const noexcept final { return _single; }

  bytes_view value() const noexcept final { return _current_term; }

 private:
  static constexpr size_t kProgressStepTerms = size_t{1} << 7;

  struct TermIteratorImpl {
    SeekTermIterator::ptr it;
    PostingsCursor::ptr postings;
    const DocRemap* remap;
    uint64_t left = 0;
  };

  static constexpr size_t kKeyBytes = sizeof(uint64_t) - 1;
  static constexpr uint64_t kSizeMask = 0xFF;
  static constexpr uint64_t kLonger = kKeyBytes + 1;
  static constexpr uint64_t kFinished = std::numeric_limits<uint64_t>::max();

  using Head = unsigned __int128;

  static constexpr Head MakeHead(uint64_t key, uint64_t input) noexcept {
    return Head{key} << 64 | input;
  }
  static constexpr uint64_t KeyOf(Head head) noexcept {
    return static_cast<uint64_t>(head >> 64);
  }
  static constexpr uint64_t InputOf(Head head) noexcept {
    return static_cast<uint64_t>(head);
  }

  struct HeadTraits {
    using Node = Head;

    static constexpr bool Keyed() noexcept { return false; }
    static constexpr Node None() noexcept {
      return MakeHead(kFinished, std::numeric_limits<uint64_t>::max());
    }
    static constexpr uint64_t Leaf(Node node) noexcept { return InputOf(node); }
  };

  uint64_t HeadKey(bytes_view term) const noexcept {
    return (HeadAt(term, _shared) & ~kSizeMask) |
           std::min<uint64_t>(term.size() - _shared, kLonger);
  }

  static bool KeyHoldsTerm(uint64_t key) noexcept {
    return (key & kSizeMask) != kLonger;
  }

  bool Before(Head l, Head r) const noexcept {
    if (KeyOf(l) == KeyOf(r) && !KeyHoldsTerm(KeyOf(l))) {
      const auto cmp = _heads[InputOf(l)].substr(_shared).compare(
        _heads[InputOf(r)].substr(_shared));
      if (cmp != 0) {
        return cmp < 0;
      }
    }
    return l < r;
  }

  bool HasCurrentTerm(Head head) const noexcept {
    return KeyOf(head) == KeyOf(_tree.winner) &&
           (KeyHoldsTerm(KeyOf(head)) ||
            _heads[InputOf(head)] == _current_term);
  }

  SingleDoc FindSingle() const;
  void ResetPostings();
  void Start();
  Head Advance(size_t input);
  Head Read(size_t input);

  bytes_view _current_term;
  SingleDoc _single;
  const FieldMeta* _meta{};
  std::vector<size_t> _term_iterator_mask;
  std::vector<TermIteratorImpl> _term_iterators;
  std::vector<bytes_view> _heads;
  duckdb::LoserTree<HeadTraits> _tree;
  bytes_view _begin;
  bytes_view _end;
  // The bounds of all inputs; every term begins with what the two share.
  bytes_view _min;
  bytes_view _max;
  size_t _shared = 0;
  bool _bounded = false;
  bool _ranged = false;
  bool _started = false;
  Postings _postings;
  ProgressTracker _progress;
};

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
  TermOnlyIterator& iterator() const final;
  uint64_t PrecomputedDocsCount() const noexcept final;
  size_t TermsMax() const noexcept final {
    return absl::c_accumulate(_field_iterator_mask, size_t{0},
                              [](size_t terms, const auto& input) {
                                return terms + input.reader->size();
                              });
  }

  bool Aborted() const {
    return !static_cast<bool>(_progress) || _term_itr.Aborted();
  }

  void SetProperties(FieldProperties props) noexcept { _props = props; }

  void ReleaseTerms() noexcept { _term_itr.Release(); }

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

}  // namespace irs
