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

#include <algorithm>
#include <memory>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/search/detail/search_range.hpp"
#include "iresearch/search/detail/term_predicate.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

struct TermBoost : Attribute {
  static constexpr std::string_view type_name() noexcept {
    return "term_boost";
  }

  score_t value{kNoBoost};
};

class WrappedTermIterator : public TermIterator {
 public:
  bytes_view value() const noexcept final { return _impl->value(); }
  const PostingMeta& cookie() const final { return _impl->cookie(); }
  TermPostings& postings(IndexFeatures features) final {
    return _impl->postings(features);
  }
  Attribute* GetMutable(TypeInfo::type_id id) noexcept override {
    return _impl->GetMutable(id);
  }
  SeekTermIterator& GetImpl() noexcept { return *_impl; }

 protected:
  explicit WrappedTermIterator(SeekTermIterator::ptr impl) noexcept
    : _impl{std::move(impl)} {
    SDB_ASSERT(_impl);
  }

  SeekTermIterator::ptr _impl;
};

template<typename Derived>
class SeekFirstTermIterator : public WrappedTermIterator {
 protected:
  using WrappedTermIterator::WrappedTermIterator;

  bool Step() {
    if (_started) {
      return _impl->next();
    }
    _started = true;
    return static_cast<Derived&>(*this).Start();
  }

 private:
  bool _started = false;
};

inline void AssignAfterKey(auto& out, bytes_view key) {
  out.reserve(key.size() + 1);
  out.assign(key);
  out.push_back(0);
}

inline TrackedBstring AfterKey(bytes_view key, TrackedAllocator<> alloc) {
  TrackedBstring after{TrackedAllocator<byte_type>{alloc}};
  AssignAfterKey(after, key);
  return after;
}

inline void AssignUpperBoundOf(auto& out, bytes_view prefix) {
  out.assign(prefix);
  while (!out.empty()) {
    if (out.back() != 0xFF) {
      ++out.back();
      return;
    }
    out.pop_back();
  }
}

inline TrackedBstring UpperBoundOf(bytes_view prefix,
                                   TrackedAllocator<> alloc) {
  TrackedBstring upper{TrackedAllocator<byte_type>{alloc}};
  AssignUpperBoundOf(upper, prefix);
  return upper;
}

inline TrackedBstring RangeLower(bytes_view min, BoundType type,
                                 TrackedAllocator<> alloc) {
  const TrackedAllocator<byte_type> bytes{alloc};
  switch (type) {
    case BoundType::Unbounded:
      return TrackedBstring{bytes};
    case BoundType::Inclusive:
      return TrackedBstring{min, bytes};
    case BoundType::Exclusive:
      return AfterKey(min, alloc);
  }
  return TrackedBstring{bytes};
}

inline TrackedBstring RangeUpper(bytes_view max, BoundType type,
                                 TrackedAllocator<> alloc) {
  const TrackedAllocator<byte_type> bytes{alloc};
  switch (type) {
    case BoundType::Unbounded:
      return TrackedBstring{bytes};
    case BoundType::Inclusive:
      return AfterKey(max, alloc);
    case BoundType::Exclusive:
      return TrackedBstring{max, bytes};
  }
  return TrackedBstring{bytes};
}

class BoundedTermIterator : public SeekTermIterator {
 public:
  BoundedTermIterator(ArenaAllocator& arena, SeekTermIterator::ptr impl,
                      bytes_view lower = {}, bytes_view upper = {},
                      const TermPredicate* predicate = nullptr)
    : _impl{std::move(impl)},
      _predicate{predicate},
      _lower{ArenaString(arena, lower)},
      _upper{ArenaString(arena, upper)} {
    SDB_ASSERT(_impl);
  }

  SeekTermIterator& GetImpl() noexcept { return *_impl; }

  bytes_view value() const noexcept final { return _value; }

  Attribute* GetMutable(TypeInfo::type_id id) noexcept final {
    return _impl->GetMutable(id);
  }

  const PostingMeta& cookie() const final { return _impl->cookie(); }

  TermPostings& postings(IndexFeatures features) final {
    return _impl->postings(features);
  }

  bool next() final {
    if (_done) {
      return false;
    }
    if (_started) {
      if (!_impl->next()) {
        return Stop();
      }
    } else {
      _started = true;
      if (_lower.GetSize() == 0
            ? !_impl->next()
            : SeekResult::End == _impl->seek_ge(_lower.AsBytesView())) {
        return Stop();
      }
    }
    return Scan();
  }

  SeekResult seek_ge(bytes_view target) final {
    if (_done) {
      return SeekResult::End;
    }
    _started = true;
    const bytes_view from = std::max(target, _lower.AsBytesView());
    if (SeekResult::End == _impl->seek_ge(from)) {
      Stop();
      return SeekResult::End;
    }
    if (!Scan()) {
      return SeekResult::End;
    }
    return _value == target ? SeekResult::Found : SeekResult::NotFound;
  }

  bool seek(bytes_view target) final {
    return SeekResult::Found == seek_ge(target);
  }

 private:
  bool Scan() {
    for (;;) {
      const auto key = _impl->value();
      if (_upper.GetSize() != 0 && key >= _upper.AsBytesView()) {
        return Stop();
      }
      if (_predicate == nullptr || _predicate->Accepts(key)) {
        _value = key;
        return true;
      }
      if (!_impl->next()) {
        return Stop();
      }
    }
  }

  bool Stop() {
    _done = true;
    _value = {};
    return false;
  }

  SeekTermIterator::ptr _impl;
  const TermPredicate* _predicate;
  duckdb::string_t _lower;
  duckdb::string_t _upper;
  bytes_view _value;
  bool _started{false};
  bool _done{false};
};

class ByTermIterator : public TermIterator {
 public:
  ByTermIterator(ArenaAllocator& arena, const TermReader& reader,
                 bytes_view term)
    : _arena{&arena},
      _reader{&reader},
      _meta{reader.Lookup(term, arena.Account())} {
    _term.value = term;
  }

  bytes_view value() const noexcept final { return _term.value; }

  Attribute* GetMutable(TypeInfo::type_id id) noexcept final {
    return id == irs::Type<TermAttr>::id() ? &_term : nullptr;
  }

  const PostingMeta& cookie() const final { return _meta; }

  TermPostings& postings(IndexFeatures features) final {
    if (_meta.docs_count == 0) {
      return TermPostings::empty();
    }
    if (!_it) {
      _it = _reader->iterator(*_arena);
    }
    if (!_it->seek(_term.value)) {
      return TermPostings::empty();
    }
    return _it->postings(features);
  }

  bool next() final { return std::exchange(_found, false); }

 private:
  ArenaAllocator* _arena;
  const TermReader* _reader;
  SeekTermIterator::ptr _it = nullptr;
  const PostingMeta _meta;
  TermAttr _term;
  bool _found{_meta.docs_count != 0};
};

struct PlainTerms {
  static bytes_view Term(const bstring& term) noexcept { return term; }
  static score_t Boost(const bstring&) noexcept { return kNoBoost; }
};

template<typename Cursor, typename Access = PlainTerms>
class SeekTermsIterator : public WrappedTermIterator {
 public:
  SeekTermsIterator(ArenaAllocator& arena, const TermReader& reader,
                    Cursor begin, Cursor end)
    : WrappedTermIterator{reader.iterator(arena)}, _cursor{begin}, _end{end} {}

  score_t Boost() const noexcept { return _boost; }

  bool next() final {
    for (; _cursor != _end; ++_cursor) {
      if (_impl->seek(Access::Term(*_cursor))) {
        _boost = Access::Boost(*_cursor);
        ++_cursor;
        return true;
      }
    }
    return false;
  }

 private:
  Cursor _cursor;
  Cursor _end;
  score_t _boost = kNoBoost;
};

class FilteredTermIterator : public TermIterator {
 public:
  FilteredTermIterator(TermIterator::ptr inner,
                       TermPredicate::ptr&& predicate) noexcept
    : _inner{std::move(inner)}, _predicate{std::move(predicate)} {
    SDB_ASSERT(_inner);
    SDB_ASSERT(_predicate);
  }

  bool next() final {
    while (_inner->next()) {
      if (_predicate->Accepts(_inner->value())) {
        return true;
      }
    }
    return false;
  }
  bytes_view value() const noexcept final { return _inner->value(); }
  const PostingMeta& cookie() const final { return _inner->cookie(); }
  TermPostings& postings(IndexFeatures features) final {
    return _inner->postings(features);
  }
  Attribute* GetMutable(TypeInfo::type_id id) noexcept final {
    return _inner->GetMutable(id);
  }

 private:
  TermIterator::ptr _inner;
  TermPredicate::ptr _predicate;
};

}  // namespace irs
