////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include <span>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/queries/term_state.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/default_init_allocator.hpp"

namespace irs {

struct TermReader;

class MultiTermState {
 public:
  struct Entry {
    PostingMeta cookie;
    score_t boost = kNoBoost;
    const byte_type* stats = nullptr;
  };

  void Prepare(const TermReader* reader) {
    SDB_ASSERT(reader);
    SDB_ASSERT(!_reader || _reader == reader);
    _reader = reader;
  }

  bool Empty() const noexcept { return _terms.empty(); }
  const auto* Reader() const noexcept { return _reader; }

  void MarkRangePostings() noexcept { _range_postings = true; }
  bool HasRangePostings() const noexcept { return _range_postings; }

  void Push(const PostingMeta& cookie, score_t boost,
            const byte_type* stats = nullptr) {
    _terms.emplace_back(cookie, boost, stats);
  }

  void Push(const PostingMeta& cookie, const PostingPositions& positions,
            score_t boost, const byte_type* stats = nullptr) {
    SDB_ASSERT(_positions.size() == _terms.size());
    Push(cookie, boost, stats);
    _positions.push_back(positions);
  }

  void Append(std::span<const MultiTermState> parts) {
    size_t terms = _terms.size();
    size_t positions = _positions.size();
    for (const auto& part : parts) {
      terms += part._terms.size();
      positions += part._positions.size();
    }
    _terms.reserve(terms);
    _positions.reserve(positions);
    for (const auto& part : parts) {
      _terms.insert(_terms.end(), part._terms.begin(), part._terms.end());
      _positions.insert(_positions.end(), part._positions.begin(),
                        part._positions.end());
    }
  }

  auto& Terms() noexcept { return _terms; }
  const auto& Terms() const noexcept { return _terms; }
  auto TermsSize() const { return _terms.size(); }

  template<typename Less>
  void Sort(Less&& less) {
    if (_positions.empty()) {
      absl::c_sort(_terms, less);
      return;
    }
    SDB_ASSERT(_positions.size() == _terms.size());
    ScratchVector<uint32_t> order(_terms.size());
    absl::c_iota(order, uint32_t{0});
    absl::c_sort(order, [&](uint32_t l, uint32_t r) {
      return less(_terms[l], _terms[r]);
    });
    for (uint32_t start = 0; start < order.size(); ++start) {
      const auto term = _terms[start];
      const auto positions = _positions[start];
      auto to = start;
      for (auto from = order[to]; from != start; from = order[to]) {
        _terms[to] = _terms[from];
        _positions[to] = _positions[from];
        order[to] = to;
        to = from;
      }
      _terms[to] = term;
      _positions[to] = positions;
      order[to] = to;
    }
  }

  const PostingPositions* PositionsAt(size_t i) const noexcept {
    return i < _positions.size() ? &_positions[i] : nullptr;
  }

 private:
  const TermReader* _reader = nullptr;

  std::vector<Entry> _terms;
  std::vector<PostingPositions> _positions;
  bool _range_postings = false;
};

}  // namespace irs
