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

#include "iresearch/search/detail/term_acceptor.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/lazy.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/regexp_acceptor.hpp"

namespace irs {
namespace {

class LiteralSetIterator : public SeekTermIterator {
 public:
  LiteralSetIterator(SeekTermIterator::ptr impl,
                     std::shared_ptr<const RegexpAcceptor> acceptor) noexcept
    : _impl{std::move(impl)},
      _acceptor{std::move(acceptor)},
      _literals{_acceptor->Literals()} {
    SDB_ASSERT(_impl);
  }

  bytes_view value() const noexcept final { return _impl->value(); }

  Attribute* GetMutable(TypeInfo::type_id id) noexcept final {
    return _impl->GetMutable(id);
  }

  const PostingMeta& cookie() const final { return _impl->cookie(); }

  TermPostings& postings(IndexFeatures features) final {
    return _impl->postings(features);
  }

  bool next() final {
    while (_next != _literals.size()) {
      if (_impl->seek(_literals[_next++].AsBytesView())) {
        return true;
      }
    }
    return false;
  }

  SeekResult seek_ge(bytes_view target) final {
    _next = static_cast<size_t>(
      absl::c_lower_bound(_literals, target,
                          [](const duckdb::string_t& literal, bytes_view key) {
                            return literal.AsBytesView() < key;
                          }) -
      _literals.begin());
    if (!next()) {
      return SeekResult::End;
    }
    return value() == target ? SeekResult::Found : SeekResult::NotFound;
  }

  bool seek(bytes_view target) final {
    return SeekResult::Found == seek_ge(target);
  }

 private:
  SeekTermIterator::ptr _impl;
  std::shared_ptr<const RegexpAcceptor> _acceptor;
  std::span<const duckdb::string_t> _literals;
  size_t _next{0};
};

class LiteralSetSource final : public TermAcceptorSource {
 public:
  explicit LiteralSetSource(std::shared_ptr<const RegexpAcceptor> acceptor)
    : _acceptor{std::move(acceptor)} {}

  bool ok() const noexcept final { return true; }

  SeekTermIterator::ptr Iterator(const TermReader& reader,
                                 ArenaAllocator& arena) const final {
    if (_acceptor->Literals().empty()) {
      return SeekTermIterator::empty(arena);
    }
    return MakeArenaUnique<LiteralSetIterator>(arena, reader.iterator(arena),
                                               _acceptor);
  }

  TermPredicate::ptr Predicate(TrackedAllocator<> alloc) const final {
    return MakeTermPredicate(alloc, [acceptor = _acceptor](bytes_view term) {
      const auto literals = acceptor->Literals();
      const auto it = absl::c_lower_bound(
        literals, term, [](const duckdb::string_t& literal, bytes_view key) {
          return literal.AsBytesView() < key;
        });
      return it != literals.end() && it->AsBytesView() == term;
    });
  }

 private:
  std::shared_ptr<const RegexpAcceptor> _acceptor;
};

class PatternSource final : public TermAcceptorSource {
 public:
  explicit PatternSource(std::shared_ptr<const RegexpAcceptor> acceptor)
    : _acceptor{std::move(acceptor)} {}

  bool ok() const noexcept final { return _acceptor->ok(); }

  SeekTermIterator::ptr Iterator(const TermReader& reader,
                                 ArenaAllocator& arena) const final {
    if (!_acceptor->ok()) {
      return SeekTermIterator::empty(arena);
    }
    return reader.iterator(*_acceptor, arena);
  }

  TermPredicate::ptr Predicate(TrackedAllocator<> alloc) const final {
    return MakeTermPredicate(alloc, [acceptor = _acceptor](bytes_view term) {
      return acceptor->Matches(term);
    });
  }

  std::shared_ptr<const RegexpAcceptor> Automaton() const final {
    return _acceptor->ok() ? _acceptor : nullptr;
  }

 private:
  std::shared_ptr<const RegexpAcceptor> _acceptor;
};

template<typename A>
class WalkSource final : public TermAcceptorSource {
 public:
  explicit WalkSource(std::shared_ptr<const A> acceptor) noexcept
    : _acceptor{std::move(acceptor)} {}

  bool ok() const noexcept final { return true; }

  SeekTermIterator::ptr Iterator(const TermReader& reader,
                                 ArenaAllocator& arena) const final {
    return reader.iterator(*_acceptor, arena);
  }

  TermPredicate::ptr Predicate(TrackedAllocator<> alloc) const final {
    return MakeTermPredicate(alloc, [acceptor = _acceptor](bytes_view term) {
      return acceptor->Matches(term);
    });
  }

 private:
  std::shared_ptr<const A> _acceptor;
};

template<bool kStartsWith>
class FuzzySource final : public TermAcceptorSource {
  using Acceptor = std::conditional_t<kStartsWith, LevenshteinPrefixAcceptor,
                                      LevenshteinAcceptor>;

 public:
  FuzzySource(TrackedAllocator<> alloc,
              std::shared_ptr<const LevenshteinAcceptor> fuzzy)
    : _alloc{alloc}, _acceptor{Wrap(std::move(fuzzy), alloc)} {}

  bool ok() const noexcept final { return true; }

  SeekTermIterator::ptr Iterator(const TermReader& reader,
                                 ArenaAllocator& arena) const final {
    const auto& dfa =
      _dfa.Get([this]() -> TrackedUniquePtr<const FuzzyConjunction> {
        if (!_acceptor->LowerBound().empty()) {
          return nullptr;
        }
        return _acceptor->Visit([&]<typename A>(const A& typed)
                                  -> TrackedUniquePtr<const FuzzyConjunction> {
          return FuzzyConjunctionOf<A>::Make(
            _alloc, std::shared_ptr<const A>{_acceptor, &typed});
        });
      });
    if (dfa) {
      return reader.iterator(*dfa, arena);
    }
    return reader.iterator(*_acceptor, arena);
  }

  TermPredicate::ptr Predicate(TrackedAllocator<> alloc) const final {
    return _acceptor->Visit([&]<typename A>(const A& typed) {
      return MakeTermPredicate(
        alloc, [acceptor = std::shared_ptr<const A>{_acceptor, &typed}](
                 bytes_view term) { return acceptor->Matches(term); });
    });
  }

 private:
  static std::shared_ptr<const Acceptor> Wrap(
    std::shared_ptr<const LevenshteinAcceptor> fuzzy,
    [[maybe_unused]] TrackedAllocator<> alloc) {
    if constexpr (kStartsWith) {
      return MakeLevenshteinPrefixAcceptor(std::move(fuzzy), alloc);
    } else {
      return fuzzy;
    }
  }

  TrackedAllocator<> _alloc;
  std::shared_ptr<const Acceptor> _acceptor;
  Lazy<TrackedUniquePtr<const FuzzyConjunction>> _dfa;
};

class BothPredicate final : public TermPredicate {
 public:
  BothPredicate(TermPredicate::ptr&& lhs, TermPredicate::ptr&& rhs) noexcept
    : _lhs{std::move(lhs)}, _rhs{std::move(rhs)} {}

  bool Accepts(bytes_view term) const final {
    return _lhs->Accepts(term) && _rhs->Accepts(term);
  }

 private:
  TermPredicate::ptr _lhs;
  TermPredicate::ptr _rhs;
};

struct Residual {
  Filter::ptr filter;
  TermPredicate::ptr predicate;
};

std::shared_ptr<const Residual> MakeResidual(Filter::ptr&& filter) {
  if (!filter) {
    return nullptr;
  }
  auto predicate = filter->CompileTermPredicate();
  SDB_ASSERT(predicate);
  const auto alloc = filter->get_allocator();
  return MakeTrackedShared<const Residual>(alloc, std::move(filter),
                                           std::move(predicate));
}

class ConjunctionSource final : public TermAcceptorSource {
 public:
  ConjunctionSource(TermAcceptorSource::ptr&& driver, TermBounds&& bounds,
                    Filter::ptr&& residual)
    : _driver{std::move(driver)},
      _bounds{std::move(bounds)},
      _residual{MakeResidual(std::move(residual))} {}

  bool ok() const noexcept final { return true; }

  SeekTermIterator::ptr Iterator(const TermReader& reader,
                                 ArenaAllocator& arena) const final {
    auto it = _driver ? _driver->Iterator(reader, arena)
                      : reader.IteratorUntil(_bounds.upper, arena);
    if (!_residual && _bounds.lower.empty() && _bounds.upper.empty()) {
      return it;
    }
    return MakeArenaUnique<BoundedTermIterator>(
      arena, arena, std::move(it), _bounds.lower, _bounds.upper,
      _residual ? _residual->predicate.get() : nullptr);
  }

  TermPredicate::ptr Predicate(TrackedAllocator<> alloc) const final {
    if (!_residual) {
      return _driver->Predicate(alloc);
    }
    auto checked =
      MakeTermPredicate(alloc, [residual = _residual](bytes_view term) {
        return residual->predicate->Accepts(term);
      });
    if (!_driver) {
      return checked;
    }
    return MakeTrackedUnique<BothPredicate>(alloc, _driver->Predicate(alloc),
                                            std::move(checked));
  }

 private:
  TermAcceptorSource::ptr _driver;
  TermBounds _bounds;
  std::shared_ptr<const Residual> _residual;
};

}  // namespace

TermAcceptorSource::ptr MakePatternSource(bytes_view pattern, PatternKind kind,
                                          TrackedAllocator<> alloc) {
  SDB_ASSERT(kind != PatternKind::Fused);
  auto acceptor = PatternCache::Instance().Get(pattern, kind, alloc);
  if (const auto error = acceptor->Error(); !error.empty()) {
    if (kind == PatternKind::Wildcard || kind == PatternKind::WildcardBytes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("pattern is too complex"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_REGULAR_EXPRESSION),
                    ERR_MSG("invalid regular expression: ", error));
  }
  if (acceptor->Finite()) {
    return MakeTrackedShared<const LiteralSetSource>(alloc,
                                                     std::move(acceptor));
  }
  return MakeTrackedShared<const PatternSource>(alloc, std::move(acceptor));
}

TermAcceptorSource::ptr MakeFuzzySource(
  std::shared_ptr<const LevenshteinAcceptor> fuzzy, bool starts_with,
  TrackedAllocator<> alloc) {
  return Resolve(starts_with, [&]<bool kStartsWith> -> TermAcceptorSource::ptr {
    return MakeTrackedShared<const FuzzySource<kStartsWith>>(alloc, alloc,
                                                             std::move(fuzzy));
  });
}

TermAcceptorSource::ptr MakeJointSource(
  std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
  std::shared_ptr<const LevenshteinAcceptor> fuzzy, TrackedAllocator<> alloc) {
  if (!fuzzy) {
    SDB_ASSERT(patterns.size() > 1);
    return MakeTrackedShared<const WalkSource<RegexpConjunction>>(
      alloc,
      MakeTrackedShared<const RegexpConjunction>(alloc, alloc, patterns));
  }
  return fuzzy->Visit([&]<typename A>(
                        const A& typed) -> TermAcceptorSource::ptr {
    std::shared_ptr<const A> acceptor{fuzzy, &typed};
    if (patterns.empty()) {
      return MakeTrackedShared<const WalkSource<A>>(alloc, std::move(acceptor));
    }
    return MakeTrackedShared<const WalkSource<FuzzyConjunction>>(
      alloc, MakeTrackedShared<const FuzzyConjunctionOf<A>>(
               alloc, alloc, patterns, std::move(acceptor)));
  });
}

TermAcceptorSource::ptr MakeConjunctionSource(TermAcceptorSource::ptr driver,
                                              TermBounds bounds,
                                              Filter::ptr residual,
                                              TrackedAllocator<> alloc) {
  SDB_ASSERT(driver || residual);
  return MakeTrackedShared<const ConjunctionSource>(
    alloc, std::move(driver), std::move(bounds), std::move(residual));
}

}  // namespace irs
