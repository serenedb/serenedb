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

#include <utility>

#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/merge/merged_terms.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {

template<typename Postings>
void CompoundTermIterator<Postings>::Add(const TermReader& reader,
                                         const DocRemap& remap) {
  auto it = reader.iterator();
  SDB_ASSERT(it);
  _term_iterators.push_back({
    .it = std::move(it),
    .postings = OpenPostings(reader, _meta->index_features),
    .remap = &remap,
    .left = reader.size(),
  });
}

template<typename Postings>
std::optional<bytes_view> CompoundTermIterator<Postings>::First(size_t input) {
  if (_begin.empty()) {
    return Next(input);
  }
  auto& entry = _term_iterators[input];
  if (entry.it->seek_ge(_begin) == SeekResult::End) {
    entry.left = 0;
    return std::nullopt;
  }
  return Read(input);
}

template<typename Postings>
std::optional<bytes_view> CompoundTermIterator<Postings>::Next(size_t input) {
  auto& entry = _term_iterators[input];
  if (entry.left == 0) {
    return std::nullopt;
  }
  --entry.left;
  if (!entry.it->next()) {
    SDB_ENSURE(_ranged, "CompoundTermIterator: merge input ", input,
               " of field ", _meta->id, " ran out of terms");
    entry.left = 0;
    return std::nullopt;
  }
  return Read(input);
}

template<typename Postings>
std::optional<bytes_view> CompoundTermIterator<Postings>::Read(size_t input) {
  auto& entry = _term_iterators[input];
  const auto term = entry.it->value();
  if (!_end.empty() && term >= _end) {
    entry.left = 0;
    return std::nullopt;
  }
  return term;
}

template<typename Postings>
bool CompoundTermIterator<Postings>::next() {
  _progress();

  if (Aborted()) {
    Release();
    return false;
  }

  if (!std::exchange(_started, true)) {
    _merge.Start(_term_iterators.size(),
                 [&](size_t input) { return First(input); });
  } else {
    for (const auto input : _term_iterator_mask) {
      _merge.Advance(input, Next(input));
    }
  }

  _current_term = {};
  if (_merge.Done()) {
    Release();
    return false;
  }
  _current_term = _merge.Least();
  _merge.InputsOfLeast(_term_iterator_mask);
  _postings.Reset(_term_iterators, _term_iterator_mask, _meta->index_features);
  return !_postings.Aborted();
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
