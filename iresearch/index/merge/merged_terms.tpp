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

#include <utility>

#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/merge/merged_terms.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

template<typename Postings>
void CompoundTermIterator<Postings>::Add(const TermReader& reader,
                                         const DocRemap& remap) {
  auto it = reader.iterator();
  SDB_ASSERT(it);
  if (reader.size() != 0) {
    const auto min = reader.min();
    const auto max = reader.max();
    _min = _bounded ? std::min(_min, min) : min;
    _max = _bounded ? std::max(_max, max) : max;
    _bounded = true;
  }
  _term_iterators.push_back({
    .it = std::move(it),
    .postings = OpenPostings(reader, _meta->index_features),
    .remap = &remap,
    .left = reader.size(),
  });
}

template<typename Postings>
void CompoundTermIterator<Postings>::Start() {
  _started = true;
  _heads.resize(_term_iterators.size());
  _shared = CommonPrefixLength(_min, _max);
  _tree.Build(
    _term_iterators.size(),
    [&](size_t input) -> Head {
      if (_begin.empty()) {
        return Advance(input);
      }
      auto& entry = _term_iterators[input];
      if (entry.it->seek_ge(_begin) == SeekResult::End) {
        entry.left = 0;
        return MakeHead(kFinished, input);
      }
      return Read(input);
    },
    [&](Head l, Head r) { return Before(l, r); });
}

template<typename Postings>
CompoundTermIterator<Postings>::Head CompoundTermIterator<Postings>::Advance(
  size_t input) {
  auto& entry = _term_iterators[input];
  if (entry.left == 0) {
    return MakeHead(kFinished, input);
  }
  --entry.left;
  if (!entry.it->next()) {
    SDB_ENSURE(_ranged, "CompoundTermIterator: merge input ", input,
               " of field ", _meta->id, " ran out of terms");
    entry.left = 0;
    return MakeHead(kFinished, input);
  }
  return Read(input);
}

template<typename Postings>
CompoundTermIterator<Postings>::Head CompoundTermIterator<Postings>::Read(
  size_t input) {
  auto& entry = _term_iterators[input];
  const auto term = entry.it->value();
  if (!_end.empty() && term >= _end) {
    entry.left = 0;
    return MakeHead(kFinished, input);
  }
  _heads[input] = term;
  return MakeHead(HeadKey(term), input);
}

template<typename Postings>
SingleDoc CompoundTermIterator<Postings>::FindSingle() const {
  if (_term_iterator_mask.size() != 1 ||
      (_meta->index_features & (IndexFeatures::Pos | IndexFeatures::Vec)) !=
        IndexFeatures::None) {
    return {};
  }
  const auto& input = _term_iterators[_term_iterator_mask.front()];
  const auto& meta = input.it->cookie();
  if (meta.docs_count != 1) {
    return {};
  }
  const auto& remap = *input.remap;
  return {.doc = remap.id_map.empty() ? remap.base_id + meta.first
                                      : remap.Remap(meta.first),
          .freq = meta.freq};
}

template<typename Postings>
bool CompoundTermIterator<Postings>::next() {
  _progress();

  if (Aborted()) {
    Release();
    return false;
  }

  if (!_started) {
    Start();
  } else {
    for (const auto input : _term_iterator_mask) {
      SDB_ASSERT(InputOf(_tree.winner) == input);
      _tree.Replay(Advance(input),
                   [&](Head l, Head r) { return Before(l, r); });
    }
  }

  _term_iterator_mask.clear();
  _current_term = {};
  if (_term_iterators.empty() || KeyOf(_tree.winner) == kFinished) {
    Release();
    return false;
  }
  _current_term = _heads[InputOf(_tree.winner)];
  _tree.VisitTies(
    [&](Head head) { return HasCurrentTerm(head); },
    [&](Head head) { _term_iterator_mask.push_back(InputOf(head)); });
  _single = FindSingle();
  if (!doc_limits::eof(_single.doc)) {
    return true;
  }
  absl::c_sort(_term_iterator_mask);
  ResetPostings();
  return !_postings.Aborted();
}

template<typename Postings>
TermPostings& CompoundTermIterator<Postings>::postings() {
  if (!doc_limits::eof(_single.doc)) {
    _single = {};
    ResetPostings();
  }
  return _postings;
}

template<typename Postings>
void CompoundTermIterator<Postings>::ResetPostings() {
  _postings.Reset(_term_iterators, _term_iterator_mask, _meta->index_features);
}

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
uint64_t CompoundFieldIterator<Postings>::PrecomputedDocsCount()
  const noexcept {
  uint64_t docs = 0;
  for (const auto& segment : _field_iterator_mask) {
    const auto live =
      LiveDocsWith(*_field_iterators[segment.itr_id].reader, *segment.reader);
    if (!live) {
      return 0;
    }
    docs += *live;
  }
  return docs;
}

template<typename Postings>
TermOnlyIterator& CompoundFieldIterator<Postings>::iterator() const {
  _term_itr.Reset(Meta());
  for (const auto& segment : _field_iterator_mask) {
    _term_itr.Add(*segment.reader, *_field_iterators[segment.itr_id].remap);
  }
  return _term_itr;
}

}  // namespace irs
