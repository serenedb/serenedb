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

#include <algorithm>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/detail/term_iterator.hpp"
#include "iresearch/utils/acceptor_bounds.hpp"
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
  LiteralSetIterator(SeekTermIterator::ptr&& impl,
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
  PostingPositions positions() const final { return _impl->positions(); }

  bool next() final {
    while (_next != _literals.size()) {
      if (_impl->seek(_literals[_next++])) {
        return true;
      }
    }
    return false;
  }

  SeekResult seek_ge(bytes_view target) final {
    _next = static_cast<size_t>(
      std::lower_bound(_literals.begin(), _literals.end(), target,
                       [](const bstring& literal, bytes_view key) {
                         return bytes_view{literal} < key;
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
  std::span<const bstring> _literals;
  size_t _next{0};
};

class LiteralSetSource final : public TermAcceptorSource {
 public:
  explicit LiteralSetSource(std::shared_ptr<const RegexpAcceptor> acceptor)
    : _acceptor{std::move(acceptor)} {}

  bool ok() const noexcept final { return true; }

  SeekTermIterator::ptr Iterator(const TermReader& reader) const final {
    if (_acceptor->Literals().empty()) {
      return SeekTermIterator::empty();
    }
    return std::make_unique<LiteralSetIterator>(reader.iterator(), _acceptor);
  }

  TermPredicate::ptr Predicate() const final {
    return MakeTermPredicate([acceptor = _acceptor](bytes_view term) {
      const auto literals = acceptor->Literals();
      return std::binary_search(literals.begin(), literals.end(), term,
                                [](const auto& lhs, const auto& rhs) {
                                  return bytes_view{lhs} < bytes_view{rhs};
                                });
    });
  }

  uint64_t TermsToRead(const TermReader&) const final {
    return _acceptor->Literals().size();
  }

  void AccountTerms(const TermReader& reader, TermBudget& budget) const final {
    const auto literals = static_cast<double>(_acceptor->Literals().size());
    budget.Spend(reader, literals, literals);
  }

 private:
  std::shared_ptr<const RegexpAcceptor> _acceptor;
};

constexpr uint64_t kNearTerms = 64;

template<typename A>
uint64_t WalkedTerms(const A& acceptor, const TermReader& reader) {
  const auto bounded =
    reader.CountTerms(acceptor.LowerBound(), UpperBound(acceptor));
  if constexpr (std::is_same_v<A, RegexpAcceptor> ||
                std::is_same_v<A, RegexpConjunction>) {
    return bounded;
  } else {
    return std::min(kNearTerms, bounded);
  }
}

class PatternSource final : public TermAcceptorSource {
 public:
  explicit PatternSource(std::shared_ptr<const RegexpAcceptor> acceptor)
    : _acceptor{std::move(acceptor)} {}

  bool ok() const noexcept final { return _acceptor->ok(); }

  SeekTermIterator::ptr Iterator(const TermReader& reader) const final {
    if (!_acceptor->ok()) {
      return SeekTermIterator::empty();
    }
    return reader.iterator(*_acceptor);
  }

  TermPredicate::ptr Predicate() const final {
    return MakeTermPredicate([acceptor = _acceptor](bytes_view term) {
      return acceptor->Matches(term);
    });
  }

  uint64_t TermsToRead(const TermReader& reader) const final {
    return _acceptor->ok() ? WalkedTerms(*_acceptor, reader) : 0;
  }

  void AccountTerms(const TermReader& reader, TermBudget& budget) const final {
    if (_acceptor->ok()) {
      budget.Read(reader, _acceptor->LowerBound(), UpperBound(*_acceptor),
                  Predicate().get());
    }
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

  SeekTermIterator::ptr Iterator(const TermReader& reader) const final {
    return reader.iterator(*_acceptor);
  }

  TermPredicate::ptr Predicate() const final {
    return MakeTermPredicate([acceptor = _acceptor](bytes_view term) {
      return acceptor->Matches(term);
    });
  }

  uint64_t TermsToRead(const TermReader& reader) const final {
    return WalkedTerms(*_acceptor, reader);
  }

 private:
  std::shared_ptr<const A> _acceptor;
};

template<bool kStartsWith>
class FuzzySource final : public TermAcceptorSource {
  using Acceptor = std::conditional_t<kStartsWith, LevenshteinPrefixAcceptor,
                                      LevenshteinAcceptor>;

 public:
  explicit FuzzySource(std::shared_ptr<const LevenshteinAcceptor> fuzzy)
    : _acceptor{Wrap(std::move(fuzzy))} {}

  bool ok() const noexcept final { return true; }

  SeekTermIterator::ptr Iterator(const TermReader& reader) const final {
    const auto& dfa =
      _dfa.Get([this]() -> std::unique_ptr<const FuzzyConjunction> {
        if (!_acceptor->LowerBound().empty()) {
          return nullptr;
        }
        return _acceptor->Visit([&]<typename A>(const A& typed)
                                  -> std::unique_ptr<const FuzzyConjunction> {
          return FuzzyConjunctionOf<A>::Make(
            std::shared_ptr<const A>{_acceptor, &typed});
        });
      });
    if (dfa) {
      return reader.iterator(*dfa);
    }
    return reader.iterator(*_acceptor);
  }

  TermPredicate::ptr Predicate() const final {
    return _acceptor->Visit([&]<typename A>(const A& typed) {
      return MakeTermPredicate(
        [acceptor = std::shared_ptr<const A>{_acceptor, &typed}](
          bytes_view term) { return acceptor->Matches(term); });
    });
  }

  uint64_t TermsToRead(const TermReader& reader) const final {
    return _acceptor->Visit(
      [&](const auto& typed) { return WalkedTerms(typed, reader); });
  }

 private:
  static std::shared_ptr<const Acceptor> Wrap(
    std::shared_ptr<const LevenshteinAcceptor> fuzzy) {
    if constexpr (kStartsWith) {
      return MakeLevenshteinPrefixAcceptor(std::move(fuzzy));
    } else {
      return fuzzy;
    }
  }

  std::shared_ptr<const Acceptor> _acceptor;
  Lazy<std::unique_ptr<const FuzzyConjunction>> _dfa;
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
  return std::make_shared<const Residual>(std::move(filter),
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

  SeekTermIterator::ptr Iterator(const TermReader& reader) const final {
    auto it =
      _driver ? _driver->Iterator(reader) : reader.IteratorUntil(_bounds.upper);
    if (!_residual && _bounds.lower.empty() && _bounds.upper.empty()) {
      return it;
    }
    return std::make_unique<BoundedTermIterator>(
      std::move(it), _bounds.lower, _bounds.upper,
      _residual ? _residual->predicate.get() : nullptr);
  }

  TermPredicate::ptr Predicate() const final {
    if (!_residual) {
      return _driver->Predicate();
    }
    auto checked = MakeTermPredicate([residual = _residual](bytes_view term) {
      return residual->predicate->Accepts(term);
    });
    if (!_driver) {
      return checked;
    }
    return std::make_unique<BothPredicate>(_driver->Predicate(),
                                           std::move(checked));
  }

  uint64_t TermsToRead(const TermReader& reader) const final {
    const auto bounded = reader.CountTerms(_bounds.lower, _bounds.upper);
    return _driver ? std::min(bounded, _driver->TermsToRead(reader)) : bounded;
  }

 private:
  TermAcceptorSource::ptr _driver;
  TermBounds _bounds;
  std::shared_ptr<const Residual> _residual;
};

}  // namespace

TermAcceptorSource::ptr MakePatternSource(bytes_view pattern,
                                          PatternKind kind) {
  SDB_ASSERT(kind != PatternKind::Fused);
  auto acceptor = PatternCache::Instance().Get(pattern, kind);
  if (const auto error = acceptor->Error(); !error.empty()) {
    if (kind == PatternKind::Wildcard || kind == PatternKind::WildcardBytes) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("pattern is too complex"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_REGULAR_EXPRESSION),
                    ERR_MSG("invalid regular expression: ", error));
  }
  if (acceptor->Finite()) {
    return std::make_shared<const LiteralSetSource>(std::move(acceptor));
  }
  return std::make_shared<const PatternSource>(std::move(acceptor));
}

TermAcceptorSource::ptr MakeFuzzySource(
  std::shared_ptr<const LevenshteinAcceptor> fuzzy, bool starts_with) {
  return Resolve(starts_with, [&]<bool kStartsWith> -> TermAcceptorSource::ptr {
    return std::make_shared<const FuzzySource<kStartsWith>>(std::move(fuzzy));
  });
}

TermAcceptorSource::ptr MakeJointSource(
  std::span<const std::shared_ptr<const RegexpAcceptor>> patterns,
  std::shared_ptr<const LevenshteinAcceptor> fuzzy) {
  if (!fuzzy) {
    SDB_ASSERT(patterns.size() > 1);
    return std::make_shared<const WalkSource<RegexpConjunction>>(
      std::make_shared<const RegexpConjunction>(patterns));
  }
  return fuzzy->Visit(
    [&]<typename A>(const A& typed) -> TermAcceptorSource::ptr {
      std::shared_ptr<const A> acceptor{fuzzy, &typed};
      if (patterns.empty()) {
        return std::make_shared<const WalkSource<A>>(std::move(acceptor));
      }
      return std::make_shared<const WalkSource<FuzzyConjunction>>(
        std::make_shared<const FuzzyConjunctionOf<A>>(patterns,
                                                      std::move(acceptor)));
    });
}

TermAcceptorSource::ptr MakeConjunctionSource(TermAcceptorSource::ptr driver,
                                              TermBounds bounds,
                                              Filter::ptr residual) {
  SDB_ASSERT(driver || residual);
  return std::make_shared<const ConjunctionSource>(
    std::move(driver), std::move(bounds), std::move(residual));
}

}  // namespace irs
