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

#include <memory>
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
  auto keys = duckdb::make_shared_ptr<TermKeys>(reader);
  AddInput(reader, remap, *keys);
  _keys.emplace_back(std::move(keys));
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
  if (_shared) {
    _merge_state = _shared->BeginMerge(_partition);
    return;
  }
  _merge = std::make_unique<duckdb::PresortedMerge>(std::move(_keys));
  _merge->Partition(1);
  _merge_state = _merge->BeginMerge(0);
}

template<typename Postings>
bool CompoundTermIterator<Postings>::Refill() {
  if (_merge_state->Done()) {
    return false;
  }
  _run = 0;
  if (!NextTermRuns(Source(), *_merge_state, _runs, _proceed, _meta->id)) {
    _failed = true;
    return false;
  }
  return !_runs.empty();
}

template<typename Postings>
size_t CompoundTermIterator<Postings>::NextEntry() {
  while (_run_left == 0) {
    if (_run + 1 < _runs.size()) {
      ++_run;
    } else if (!Refill()) {
      return kNoEntry;
    }
    const auto& run = _runs[_run];
    auto& input = _term_iterators[run.input];
    if (input.next != run.begin) {
      SDB_ASSERT(input.next == 0);
      input.keys->SeekBefore(*input.it, run.begin);
    }
    input.next = run.begin + run.count;
    _run_left = run.count;
  }
  --_run_left;
  return static_cast<size_t>(_runs[_run].input);
}

template<typename Postings>
bytes_view CompoundTermIterator<Postings>::Advance(size_t input) {
  auto& it = *_term_iterators[input].it;
  const bool next = it.next();
  SDB_ENSURE(next, "CompoundTermIterator: merge input ", input, " of field ",
             _meta->id, " ran out of terms");
  return it.value();
}

template<typename Postings>
void CompoundTermIterator<Postings>::Join(size_t input) {
  _term_iterators[input].group = _groups;
  _term_iterator_mask.emplace_back(input);
}

template<typename Postings>
bool CompoundTermIterator<Postings>::next() {
  _progress();

  if (Aborted()) {
    _term_iterators.clear();
    _term_iterator_mask.clear();
    return false;
  }

  if (!_merge_state) {
    Start();
  }

  _term_iterator_mask.clear();
  _current_term = {};
  ++_groups;

  auto head = std::exchange(_pending, kNoEntry);
  if (head == kNoEntry) {
    head = NextEntry();
    if (head == kNoEntry) {
      return false;
    }
  }
  _current_term = std::exchange(_pending_at_term, false)
                    ? _term_iterators[head].it->value()
                    : Advance(head);
  Join(head);

  for (auto entry = NextEntry(); entry != kNoEntry; entry = NextEntry()) {
    if (_term_iterators[entry].group == _groups) {
      _pending = entry;
      break;
    }
    const auto term = Advance(entry);
    if (term != _current_term) {
      SDB_ASSERT(term > _current_term);
      _pending = entry;
      _pending_at_term = true;
      break;
    }
    Join(entry);
  }

  return !Aborted();
}

template<typename Postings>
TermPostings::ptr CompoundTermIterator<Postings>::postings(
  IndexFeatures /*features*/) const {
  _doc_itr.Reset(_term_iterators, _term_iterator_mask, _meta->index_features);
  return memory::to_managed<TermPostings>(_doc_itr);
}

}  // namespace irs
