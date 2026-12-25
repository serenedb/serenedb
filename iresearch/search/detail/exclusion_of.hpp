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

#include <cmath>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/boolean_groups.hpp"
#include "iresearch/search/detail/collect.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/detail/with_mask.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/leaves.hpp"
#include "iresearch/search/fill/set_leaves.hpp"
#include "iresearch/search/probe/boolean_window.hpp"
#include "iresearch/search/probe/leaves.hpp"

template<typename Term>
bool ExcludeTerms(std::span<const Term> terms,
                  std::span<const QueryBuilder::ptr> filters,
                  const TermReader* field,
                  const duckdb::InputFile*& doc) noexcept {
  if (!filters.empty() || terms.empty()) {
    return false;
  }
  doc = DocOf(FieldOf(terms.front(), field));
  return true;
}
namespace irs::detail {
enum class ExcludeForm {
  Probes,
  Window,
  Bitset,
};

template<typename Term>
class ExcludeCosts {
 public:
  double Best() const noexcept { return std::min({_probes, _window, _bitset}); }

  double Sparse(double sparse_lead) const noexcept {
    return Best() + sparse_lead * _candidates;
  }


  ExcludeForm Probed() const noexcept {
    return Form(_probed_window, _bitset, _probed_probes);
  }

  ExcludeForm Windowed() const noexcept {
    return Form(_filled, _bitset_lead, _probes + ProbedLead());
  }

  bool TakesWindowLead(bool window_drains, double sparse_lead,
                       bool window_refills,
                       uint64_t candidates) const noexcept {
    return WindowLead(static_cast<double>(candidates), window_drains,
                      window_refills) < Sparse(sparse_lead);
  }

 private:
  struct Reach {
  struct Totals {
  void AddMask(const Reach& reach, const ClauseCost& clause,

  double ProbedLead() const noexcept { return _candidates * kProbedLeadCost; }

  double _candidates = 0;
  double _words = 0;
  double _windows = 0;
  double _probes = 0;
  double _probed_probes = 0;
  double _lazy = 0;
  double _filled = 0;
  double _window = 0;
  double _probed_window = 0;
  double _bitset = 0;
  double _bitset_lead = 0;
};

  std::vector<probe::Erased> probes;
  std::vector<FillNode::ptr> fills;
  if (!CollectFills(metas, filters, field, segment, fills)) {
    return {};
    }
  return make(
    std::forward_as_tuple(fills.size(), [&](fill::Erased& leaf, size_t i) {
      leaf = fill::Erased{std::move(fills[i])};
    }));
}


inline constexpr auto kNoMaskFold = [](BitsetStorage&) noexcept {};

template<typename Result, typename Input, bool kConcrete, typename P = NoPins,
         typename Term, typename Fold, typename Make>
Result BuildRestExcludes(ExcludeUse use, std::span<const Term> metas,
                         std::span<const QueryBuilder::ptr> filters,
                         std::span<const QueryBuilder::ptr> costed,
                         const TermReader* field, const SegmentView& segment,
                         uint64_t candidates, uint64_t span, Fold&& fold,
                                  Make&& make) {
  SDB_ASSERT(!metas.empty() || !filters.empty());
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  const auto* const doc = SegmentDoc(segment);
  const ExcludeCosts<Term> costs{metas, costed,     candidates,
                                 span,  docs_count, use};
  switch (costs.Probed()) {
    case ExcludeForm::Probes:
      return BuildExcludeProbes<Result, Input, kConcrete, P>(
        metas, filters, field, segment, candidates, make);
    case ExcludeForm::Bitset:
      return BuildExcludeBitset<Result, P>(
        metas, filters, field, segment, doc, [&](auto&& set) -> Result {
          fold(set);
          return make.template operator()<probe::BitsetDocs>(
            std::forward_as_tuple(std::forward<decltype(set)>(set)));
  });
    case ExcludeForm::Window:
      break;
  }
  using Window = probe::BooleanWindow<OrGroup<fill::SetLeaves<fill::Erased>>>;
  return BuildExcludeFills<Result>(
    metas, filters, field, segment, [&](auto&& leaves) -> Result {
      return make.template operator()<Window>(std::forward_as_tuple(
        std::piecewise_construct, std::forward<decltype(leaves)>(leaves)));
    });
}

template<typename Result, typename Folded, typename P, typename Term,
         typename Build, typename Make>
Result PeelMask(std::span<const Term> metas,
                std::span<const QueryBuilder::ptr> filters,
                const SegmentView& segment, Build&& build, Make&& make) {
  SDB_ASSERT(!metas.empty() || !filters.empty());
  const auto split = SplitMask(filters);
  return ResolveMask<P, Result>(
    split.masked, segment,
    [&] { return build.template operator()<true>(filters, kNoMaskFold, make); },
    [&]<DocsMaskType Mask>(Mask docs_mask) -> Result {
      if (metas.empty() && split.rest.empty()) {
        return make.template operator()<Mask>(
          std::forward_as_tuple(std::move(docs_mask)));
      }
      return build.template operator()<false>(
        split.rest,
        [&](BitsetStorage& set) noexcept {
          docs_mask.FillOr(doc_limits::kMin, set.End(), set.Words());
        },
        [&]<typename Rest>(auto&& rest) -> Result {
          if constexpr (std::is_same_v<Rest, Folded>) {
            return make.template operator()<Rest>(
              std::forward<decltype(rest)>(rest));
          } else {
            return make.template operator()<WithMask<Mask, Rest>>(
              std::forward_as_tuple(std::piecewise_construct,
                                    std::move(docs_mask),
                                    std::forward<decltype(rest)>(rest)));
          }
        });
    });
}

template<typename Result, typename Input, typename P = NoPins, typename Term,
         typename Make>
Result BuildExcludesOf(ExcludeUse use, std::span<const Term> metas,
                       std::span<const QueryBuilder::ptr> filters,
                       const TermReader* field, const SegmentView& segment,
                       uint64_t candidates, uint64_t span, Make&& make) {
  return PeelMask<Result, probe::BitsetDocs, P>(
    metas, filters, segment,
    [&]<bool kConcrete>(std::span<const QueryBuilder::ptr> rest, auto&& fold,
                        auto&& wrap) -> Result {
      return BuildRestExcludes<Result, Input, kConcrete, P>(
        use, metas, rest, filters, field, segment, candidates, span, fold,
        wrap);
    },
    make);
}

template<typename Result, typename Input, typename P = NoPins, typename Term,
         typename Make>
Result BuildExcludeSideOf(std::span<const Term> metas,
                          std::span<const QueryBuilder::ptr> filters,
                          const TermReader* field, const SegmentView& segment,
                          uint64_t candidates, uint64_t span, Make&& make) {
  return BuildExcludesOf<Result, Input, P, Term>(
    ExcludeUse::PerDoc, metas, filters, field, segment, candidates, span,
    std::forward<Make>(make));
}

template<typename Result, typename Input, typename P = NoPins, typename Term,
         typename Make>
Result BuildExcludeSideOf(std::span<const Term> metas,
                          std::span<const QueryBuilder::ptr> filters,
                          const TermReader* field, const SegmentView& segment,
                          uint64_t candidates, Make&& make) {
  return BuildExcludeSideOf<Result, Input, P, Term>(
    metas, filters, field, segment, candidates, candidates,
    std::forward<Make>(make));
}

template<typename Result, typename P = NoPins, typename Term, typename Make>
Result BuildExcludeSide(std::span<const Term> terms,
                        std::span<const QueryBuilder::ptr> filters,
                        const TermReader* field, const SegmentView& segment,
                        uint64_t candidates, uint64_t span, Make&& make) {
  return BuildExcludesOf<Result, void, P, Term>(
    ExcludeUse::PerDoc, terms, filters, field, segment, candidates, span,
    std::forward<Make>(make));
}

template<typename Result, typename P = NoPins, typename Term, typename Make>
Result BuildExcludeSide(std::span<const Term> terms,
                        std::span<const QueryBuilder::ptr> filters,
                        const TermReader* field, const SegmentView& segment,
                        uint64_t candidates, Make&& make) {
  return BuildExcludeSide<Result, P, Term>(terms, filters, field, segment,
                                           candidates, candidates,
                                           std::forward<Make>(make));
}

template<typename Result, typename Input, typename P = NoPins, typename Term,
         typename Make>
Result BuildBlockExcludesOf(std::span<const Term> metas,
                            std::span<const QueryBuilder::ptr> filters,
                            const TermReader* field, const SegmentView& segment,
                            uint64_t candidates, uint64_t lead, Make&& make) {
  return BuildExcludesOf<Result, Input, P, Term>(
    ExcludeUse::PerBlock, metas, filters, field, segment, candidates, lead,
    std::forward<Make>(make));
}

template<typename Result, typename P = NoPins, typename Term, typename Make>
Result BuildBlockExcludes(std::span<const Term> terms,
                          std::span<const QueryBuilder::ptr> filters,
                          const TermReader* field, const SegmentView& segment,
                          uint64_t candidates, uint64_t lead, Make&& make) {
  return BuildExcludesOf<Result, void, P, Term>(
    ExcludeUse::PerBlock, terms, filters, field, segment, candidates, lead,
    std::forward<Make>(make));
}

template<typename Result, typename P = NoPins, typename Term, typename Make>
Result BuildExcludeBitset(std::span<const Term> metas,
                          std::span<const QueryBuilder::ptr> filters,
                          const TermReader* field, const SegmentView& segment,
                          const duckdb::InputFile* doc, Make&& make) {
  BitsetBuckets buckets;
  auto& clause = buckets.must.emplace_back();
  clause.reserve(metas.size());
  for (size_t i = 0; i != metas.size(); ++i) {
    clause.emplace_back(ClauseOf(metas[i], field));
  }
  for (const auto& child : filters) {
    SDB_ASSERT(child);
    auto node = child->PlanFill({}, ScoreMergeType::Noop);
    if (!node) {
      return {};
    }
    buckets.fills.emplace_back(std::move(node));
  }
  if (clause.empty()) {
    buckets.must.clear();
  }
  return make(
    BuildBitset<P>(buckets, doc, static_cast<doc_id_t>(segment.Docs())));
}

template<typename Result, bool kConcrete, typename P = NoPins, typename Term,
         typename Fold, typename Make>
Result BuildRestWindowExcludes(std::span<const Term> metas,
                               std::span<const QueryBuilder::ptr> filters,
                               std::span<const QueryBuilder::ptr> costed,
                               const TermReader* field,
                               const SegmentView& segment, uint64_t candidates,
                               Fold&& fold, Make&& make) {
  SDB_ASSERT(!metas.empty() || !filters.empty());
  const auto docs_count = static_cast<doc_id_t>(segment.Docs());
  const auto* const doc = SegmentDoc(segment);
  const ExcludeCosts<Term> costs{metas,      costed,     candidates,
                                 candidates, docs_count, ExcludeUse::PerDoc};
  const auto probed = [&]<typename Probe>(auto&& probe) -> Result {
    return make.template operator()<fill::ProbedAndNot<Probe>>(
      std::forward_as_tuple(std::piecewise_construct,
                            std::forward<decltype(probe)>(probe)));
  };
  switch (costs.Windowed()) {
    case ExcludeForm::Probes:
      return BuildExcludeProbes<Result, void, kConcrete, P>(
        metas, filters, field, segment, candidates, probed);
    case ExcludeForm::Bitset:
      return BuildExcludeBitset<Result, P>(
        metas, filters, field, segment, doc, [&](auto&& set) -> Result {
          fold(set);
          return probed.template operator()<probe::BitsetDocs>(
            std::forward_as_tuple(std::forward<decltype(set)>(set)));
        });
    case ExcludeForm::Window:
      break;
  }
  using Excludes = fill::FilledAndNot<fill::SetLeaves<fill::Erased>>;
  return BuildExcludeFills<Result>(
    metas, filters, field, segment, [&](auto&& leaves) -> Result {
      return make.template operator()<Excludes>(std::forward_as_tuple(
        std::piecewise_construct, std::forward<decltype(leaves)>(leaves)));
    });
}

template<typename Result, typename P = NoPins, typename Term, typename Make>
Result BuildWindowExcludes(std::span<const Term> metas,
                           std::span<const QueryBuilder::ptr> filters,
                           const TermReader* field, const SegmentView& segment,
                           uint64_t candidates, Make&& make) {
  return PeelMask<Result, fill::ProbedAndNot<probe::BitsetDocs>, P>(
    metas, filters, segment,
    [&]<bool kConcrete>(std::span<const QueryBuilder::ptr> rest, auto&& fold,
                        auto&& wrap) -> Result {
      return BuildRestWindowExcludes<Result, kConcrete, P>(
        metas, rest, filters, field, segment, candidates, fold, wrap);
    },
    make);
}
template<typename Result, typename Input, bool kConcrete = true,
         typename P = NoPins, typename Term, typename Make>
Result BuildExcludeProbes(std::span<const Term> metas,
                          std::span<const QueryBuilder::ptr> filters,
                          const TermReader* field, const SegmentView& segment,
                          uint64_t candidates, Make&& make) {
  if constexpr (kConcrete) {
    const duckdb::InputFile* doc = nullptr;
    if (ExcludeTerms(metas, filters, field, doc)) {
      const auto concrete = [&]<typename In> -> Result {
        using Probe = PostingProbe<In>;
        if (metas.size() == 1) {
          const auto& own = FieldOf(metas.front(), field);
          return make.template operator()<Probe>(std::forward_as_tuple(
            CookieOf(metas.front()), DocOf(own), LayoutOf(own), BoundsOf(own)));
        }
        return make.template operator()<probe::OrLeaves<Probe>>(
          std::forward_as_tuple(metas.size(), [&](Probe& probe, size_t i) {
            const auto& own = FieldOf(metas[i], field);
            probe.Prepare(CookieOf(metas[i]), DocOf(own), LayoutOf(own),
                          BoundsOf(own));
          }));
      };
      if constexpr (std::is_void_v<Input>) {
        return Resolve<P>(doc, concrete);
      } else {
        return concrete.template operator()<Input>();
    }
  }
  }

  probes.reserve(metas.size() + filters.size());
  const auto ask = [&](const PostingClause& posting,
                       const QueryBuilder* child) noexcept {
    auto node = ProbeOf(posting, child, segment, candidates);
    if (!node) {
      return false;
    }
    probes.emplace_back(std::move(node));
    return true;
  };
  if (!VisitOrderedOf(
        metas, filters, false, 0, std::numeric_limits<size_t>::max(),
        [&](const Term& term) { return ask(ClauseOf(term, field), nullptr); },
        [&](const QueryBuilder& child) {
          return ask(PostingClause{TermState{nullptr, PostingMeta{}}}, &child);
        })) {
    return {};
  }
  if (probes.size() == 1) {
    return make.template operator()<probe::Erased>(
      std::forward_as_tuple(std::move(probes.front())));
  }
  using Exclude = probe::OrLeaves<probe::Erased>;
  return make.template operator()<Exclude>(std::forward_as_tuple(
    probes.size(),
    [&](probe::Erased& leaf, size_t i) { leaf = std::move(probes[i]); }));
}

template<typename Result, typename Term, typename Make>
Result BuildExcludeFills(std::span<const Term> metas,
                         std::span<const QueryBuilder::ptr> filters,
                         const TermReader* field, const SegmentView& segment,
                         Make&& make) {


}  // namespace irs::detail
