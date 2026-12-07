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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <span>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/top_k_heap.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/noncopyable.hpp"

namespace irs {

template<typename T>
struct TopTerm {
  using key_type = T;

  void Assign(ArenaAllocator& arena, bytes_view value,
              const key_type& value_key) {
    if (value.size() > capacity) {
      capacity = static_cast<uint32_t>(
        std::max(value.size(), 2 * static_cast<size_t>(capacity)));
      buffer = arena.Allocate<byte_type>(capacity);
    }
    if (!value.empty()) {
      std::memcpy(buffer, value.data(), value.size());
    }
    term = {buffer, value.size()};
    key = value_key;
  }

  template<typename SelectorState>
  void emplace(const SelectorState&) {}

  template<typename Visitor>
  void Visit(const Visitor&) const {}

  bytes_view term;
  key_type key{};
  byte_type* buffer = nullptr;
  uint32_t capacity = 0;
};

template<typename T>
struct TopTermComparer {
  bool operator()(const TopTerm<T>& lhs, const TopTerm<T>& rhs) const noexcept {
    return operator()(lhs, rhs.key, rhs.term);
  }

  bool operator()(const TopTerm<T>& lhs, const T& rhs_key,
                  const bytes_view& rhs_term) const noexcept {
    return lhs.key < rhs_key || (!(rhs_key < lhs.key) && lhs.term > rhs_term);
  }
};

template<typename T>
struct TopTermState : TopTerm<T> {
  template<typename SelectorState>
  void emplace(const SelectorState& state) {
    SDB_ASSERT(state.segment && state.terms && state.field);
    segment = state.segment;
    field = state.field;
    meta = state.terms->cookie();
  }

  template<typename Visitor>
  void Visit(const Visitor& visitor) {
    visitor(*segment, *field, meta.docs_count);
    visitor(meta);
  }

  const SegmentView* segment = nullptr;
  const TermReader* field = nullptr;
  PostingMeta meta;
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

template<typename State,
         typename Comparer = TopTermComparer<typename State::key_type>>
class TopTermsSelector : private util::Noncopyable {
 public:
  using state_type = State;
  using key_type = typename state_type::key_type;
  using comparer_type = Comparer;

  TopTermsSelector(size_t size, ArenaAllocator& arena,
                   const Comparer& comp = {})
    : _comparer{comp},
      _arena{&arena},
      _heap{std::max(size_t{1}, size), arena, comp} {}

  void Prepare(const SegmentView& segment, const TermReader& field,
               TermIterator& terms) noexcept {
    _state.Bind(&segment, field, terms);
  }

  void Prepare(const TermReader& field, TermIterator& terms) noexcept {
    _state.Bind(nullptr, field, terms);
  }

  bool Visit(const key_type& key) {
    const auto term = *_state.term;

    if (_heap.Full() && !_comparer(_heap.Min(), key, term)) {
      return true;
    }

    auto& state = _heap.Slot();
    state.Assign(*_arena, term, key);
    state.emplace(_state);
    _heap.Push();
    return true;
  }

  template<typename Visitor>
  void Visit(const Visitor& visitor) {
    for (auto& entry : _heap.Finalize()) {
      visitor(entry);
    }
  }

 private:
  [[no_unique_address]] comparer_type _comparer;
  TermSelectorState _state;
  ArenaAllocator* _arena;
  TopKHeap<state_type, comparer_type> _heap;
};

template<typename State>
class TiedTermsSelector : private util::Noncopyable {
 public:
  using state_type = State;
  using key_type = typename state_type::key_type;

  TiedTermsSelector(size_t size, ArenaAllocator& arena)
    : _arena{&arena},
      _keys{arena.Allocate<key_type>(std::max(size_t{1}, size)),
            std::max(size_t{1}, size)},
      _compact_at{2 * _keys.size()} {}

  void Prepare(const SegmentView& segment, const TermReader& field,
               TermIterator& terms) noexcept {
    _state.Bind(&segment, field, terms);
  }

  void Prepare(const TermReader& field, TermIterator& terms) noexcept {
    _state.Bind(nullptr, field, terms);
  }

  bool Visit(const key_type& key) {
    if (_tracked != _keys.size()) {
      _keys[_tracked++] = key;
      auto tracked = _keys.first(_tracked);
      absl::c_push_heap(tracked, std::greater<>{});
    } else if (key < _keys.front()) {
      return true;
    } else if (_keys.front() < key) {
      absl::c_pop_heap(_keys, std::greater<>{});
      _keys.back() = key;
      absl::c_push_heap(_keys, std::greater<>{});
    }
    auto& state = Slot();
    state.Assign(*_arena, *_state.term, key);
    state.emplace(_state);
    if (++_size == _compact_at) {
      Compact();
    }
    return true;
  }

  template<typename Visitor>
  void Visit(const Visitor& visitor) {
    Compact();
    for (auto& entry : _states.first(_size)) {
      visitor(entry);
    }
  }

 private:
  state_type& Slot() {
    if (_size == _states.size()) {
      Grow();
    }
    return _states[_size];
  }

  void Grow() {
    const auto capacity = std::max(2 * _states.size(), 2 * _keys.size());
    auto* data = static_cast<state_type*>(
      _arena->Reallocate(_states.data(), _states.size_bytes(),
                         capacity * sizeof(state_type), alignof(state_type)));
    std::ranges::uninitialized_value_construct(
      std::span{data + _states.size(), capacity - _states.size()});
    _states = {data, capacity};
  }

  void Compact() {
    if (_tracked == _keys.size()) {
      const auto bound = _keys.front();
      size_t kept = 0;
      for (size_t i = 0; i != _size; ++i) {
        if (!(_states[i].key < bound)) {
          std::swap(_states[kept++], _states[i]);
        }
      }
      _size = kept;
    }
    _compact_at = std::max(2 * _size, 2 * _keys.size());
  }

  TermSelectorState _state;
  ArenaAllocator* _arena;
  std::span<key_type> _keys;
  std::span<state_type> _states;
  size_t _tracked = 0;
  size_t _size = 0;
  size_t _compact_at;
};

}  // namespace irs
