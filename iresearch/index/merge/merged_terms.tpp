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
#include "iresearch/index/merge/term_keys.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {

template<typename Postings>
void CompoundTermIterator<Postings>::Add(const TermReader& reader,
                                         const DocRemap& remap) {
  auto it = reader.iterator();
  SDB_ASSERT(it);
  _term_iterators.emplace_back(std::move(it), &remap, nullptr, nullptr,
                               reader.size());
}

template<typename Postings>
void CompoundTermIterator<Postings>::AddInput(const TermReader& reader,
                                              const DocRemap& remap,
                                              const TermKeys& keys) {
  auto it = reader.iterator();
  SDB_ASSERT(it);
  _term_iterators.emplace_back(std::move(it), &remap, &keys);
}

template<typename Postings>
void CompoundTermIterator<Postings>::Start() {
  _started = true;
  _heads.reserve(_term_iterators.size());
  for (size_t i = 0; i != _term_iterators.size(); ++i) {
    if (_shared) {
      auto& input = _term_iterators[i];
      SDB_ASSERT(input.keys);
      const auto begin = _shared->PartitionBegin(_partition, i);
      input.left = _shared->PartitionBegin(_partition + 1, i) - begin;
      if (input.left != 0) {
        input.keys->SeekBefore(*input.it, begin);
      }
    }
    Advance(i);
  }
}

template<typename Postings>
void CompoundTermIterator<Postings>::Advance(size_t input) {
  auto& entry = _term_iterators[input];
  if (entry.left == 0) {
    return;
  }
  --entry.left;
  const bool next = entry.it->next();
  SDB_ENSURE(next, "CompoundTermIterator: merge input ", input, " of field ",
             _meta->id, " ran out of terms");
  _heads.push_back({entry.it->value(), input});
  absl::c_push_heap(_heads, Later);
}

template<typename Postings>
bool CompoundTermIterator<Postings>::next() {
  _progress();

  if (Aborted()) {
    _term_iterators.clear();
    _term_iterator_mask.clear();
    _heads.clear();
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

}  // namespace irs
