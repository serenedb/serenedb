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

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/merge/merged_terms.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

template<typename Postings>
void CompoundTermIterator<Postings>::Add(const TermReader& reader,
                                         const DocRemap& remap) {
  auto it = reader.iterator();
  SDB_ASSERT(it);
  _term_iterators.emplace_back(std::move(it), &remap, nullptr, reader.size());
}

template<typename Postings>
void CompoundTermIterator<Postings>::Start() {
  _started = true;
  _heads.reserve(_term_iterators.size());
  for (size_t i = 0; i != _term_iterators.size(); ++i) {
    if (_begin.empty()) {
      Advance(i);
    } else if (_term_iterators[i].it->seek_ge(_begin) == SeekResult::End) {
      _term_iterators[i].left = 0;
    } else {
      Push(i);
    }
  }
}

template<typename Postings>
void CompoundTermIterator<Postings>::Advance(size_t input) {
  auto& entry = _term_iterators[input];
  if (entry.left == 0) {
    return;
  }
  --entry.left;
  if (!entry.it->next()) {
    SDB_ENSURE(_ranged, "CompoundTermIterator: merge input ", input,
               " of field ", _meta->id, " ran out of terms");
    entry.left = 0;
    return;
  }
  Push(input);
}

template<typename Postings>
void CompoundTermIterator<Postings>::Push(size_t input) {
  auto& entry = _term_iterators[input];
  const auto term = entry.it->value();
  if (!_end.empty() && term >= _end) {
    entry.left = 0;
    return;
  }
  _heads.push_back({term, input});
  absl::c_push_heap(_heads, Later);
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
      Advance(input);
    }
  }

  _term_iterator_mask.clear();
  _current_term = {};
  if (_heads.empty()) {
    Release();
    return false;
  }
  _current_term = _heads.front().term;
  do {
    absl::c_pop_heap(_heads, Later);
    SDB_ASSERT(_heads.back().term == _current_term);
    _term_iterator_mask.push_back(_heads.back().input);
    _heads.pop_back();
  } while (!_heads.empty() && _heads.front().term == _current_term);
  return true;
}

template<typename Postings>
TermPostings::ptr CompoundTermIterator<Postings>::postings(
  IndexFeatures /*features*/) const {
  _doc_itr.Reset(_term_iterators, _term_iterator_mask, _meta->index_features);
  return memory::to_managed<TermPostings>(_doc_itr);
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
TermOnlyIterator::ptr CompoundFieldIterator<Postings>::iterator() const {
  _term_itr.Reset(Meta());
  for (const auto& segment : _field_iterator_mask) {
    _term_itr.Add(*segment.reader, *_field_iterators[segment.itr_id].remap);
  }
  return memory::to_managed<TermOnlyIterator>(_term_itr);
}

}  // namespace irs
