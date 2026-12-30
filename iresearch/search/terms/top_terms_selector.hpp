////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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

#include <algorithm>
#include <deque>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"
#include "iresearch/utils/sort/top_k.hpp"

namespace irs {

template<typename T>
struct TopTerm {
  using key_type = T;

  template<typename U = key_type>
  TopTerm(const bytes_view& term, U&& key)
    : term(term.data(), term.size()), key(std::forward<U>(key)) {}

  template<typename SelectorState>
  void emplace(const SelectorState&) {}

  template<typename Visitor>
  void Visit(const Visitor&) const {}

  bstring term;
  key_type key;
};

template<typename T>
struct TopTermState : TopTerm<T> {
  struct SegmentState {
    SegmentState(const SegmentView& segment, const TermReader& field,
                 uint32_t docs_count) noexcept
      : segment(&segment), field(&field), docs_count(docs_count) {}

    const SegmentView* segment;
    const TermReader* field;
    size_t terms_count{1};
    uint32_t docs_count;
  };

  template<typename U = T>
  TopTermState(const bytes_view& term, U&& key)
    : TopTerm<T>(term, std::forward<U>(key)) {}

  template<typename SelectorState>
  void emplace(const SelectorState& state) {
    SDB_ASSERT(state.segment && state.terms && state.field);

    const auto* segment = state.segment;
    const auto& meta = state.terms->cookie();
    const auto docs_count = meta.docs_count;

    if (segments.empty() || segments.back().segment != segment) {
      segments.emplace_back(*segment, *state.field, docs_count);
    } else {
      auto& segment = segments.back();
      ++segment.terms_count;
      segment.docs_count += docs_count;
    }
    terms.emplace_back(meta);
  }

  template<typename Visitor>
  void Visit(const Visitor& visitor) {
    auto cookie = terms.begin();
    for (auto& segment : segments) {
      visitor(*segment.segment, *segment.field, segment.docs_count);
      for (size_t i = 0, size = segment.terms_count; i < size; ++i, ++cookie) {
        visitor(*cookie);
      }
    }
  }

  TrackedVector<SegmentState> segments;
  TrackedVector<PostingMeta> terms;
};

struct TermSelectorState {
  void Bind(const SegmentView* owner, const TermReader& term_reader,
            TermIterator& iterator) noexcept {
    segment = owner;
    field = &term_reader;
    terms = &iterator;
    if (auto* attr = irs::get<TermAttr>(iterator)) [[likely]] {
      term = &attr->value;
    } else {
      SDB_ASSERT(false);
      static constexpr bytes_view kNoTerm;
      term = &kNoTerm;
    }
  }

  const SegmentView* segment{};
  const TermReader* field{};
  TermIterator* terms{};
  const bytes_view* term{};
};

template<typename State>
class TopTermsSelector : private util::Noncopyable {
 public:
  using state_type = State;
  static_assert(std::is_nothrow_move_assignable_v<state_type>);
  using key_type = typename state_type::key_type;

  explicit TopTermsSelector(size_t size) : _best{std::max(size_t{1}, size)} {}

  void Prepare(const SegmentView& segment, const TermReader& field,
               TermIterator& terms) noexcept {
    _state.Bind(&segment, field, terms);
  }

  void Prepare(const TermReader& field, TermIterator& terms) noexcept {
    _state.Bind(nullptr, field, terms);
  }

  bool Visit(const key_type& key) {
    const bytes_view term = *_state.term;
    if (!_best.Admits({key, term})) {
      return true;
    }
    state_type state{term, key};
    state.emplace(_state);
    const size_t slot = _best.Full() ? _best.Worst().slot : _states.size();
    if (slot == _states.size()) {
      _states.push_back(std::move(state));
    } else {
      _states[slot] = std::move(state);
    }
    _best.Take({_states[slot].key, _states[slot].term, slot});
    return true;
  }

  template<typename Visitor>
  void Visit(const Visitor& visitor) noexcept {
    for (auto& entry : _states) {
      visitor(entry);
    }
  }

 private:
  struct Candidate {
    key_type key;
    bytes_view term;
    size_t slot = 0;
  };

  struct BetterCandidate {
    bool operator()(const Candidate& lhs, const Candidate& rhs) const noexcept {
      return rhs.key < lhs.key || (!(lhs.key < rhs.key) && lhs.term < rhs.term);
    }
  };

  TermSelectorState _state;
  ordering::TopValues<Candidate, BetterCandidate> _best;
  std::deque<state_type, TrackedAllocator<state_type>> _states;
};

template<typename State>
class TiedTermsSelector : private util::Noncopyable {
 public:
  using state_type = State;
  using key_type = typename state_type::key_type;

  explicit TiedTermsSelector(size_t size)
    : _size{std::max(size_t{1}, size)}, _keys{_size}, _compact_at{2 * _size} {}

  void Prepare(const SegmentView& segment, const TermReader& field,
               TermIterator& terms) noexcept {
    _state.Bind(&segment, field, terms);
  }

  void Prepare(const TermReader& field, TermIterator& terms) noexcept {
    _state.Bind(nullptr, field, terms);
  }

  bool Visit(const key_type& key) {
    if (_keys.Full() && key < _keys.Worst()) {
      return true;
    }
    _keys.Push(key);
    state_type state{*_state.term, key};
    state.emplace(_state);
    _states.push_back(std::move(state));
    if (_states.size() == _compact_at) {
      Compact();
    }
    return true;
  }

  template<typename Visitor>
  void Visit(const Visitor& visitor) {
    Compact();
    for (auto& entry : _states) {
      visitor(entry);
    }
  }

 private:
  void Compact() {
    if (_keys.Full()) {
      const auto bound = _keys.Worst();
      std::erase_if(_states,
                    [&](const state_type& state) { return state.key < bound; });
    }
    _compact_at = std::max(2 * _states.size(), 2 * _size);
  }

  TermSelectorState _state;
  size_t _size;
  ordering::TopValues<key_type> _keys;
  TrackedVector<state_type> _states;
  size_t _compact_at;
};

}  // namespace irs
