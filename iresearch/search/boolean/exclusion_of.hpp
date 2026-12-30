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

#include <cstdint>
#include <optional>
#include <span>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/bitset/of.hpp"
#include "iresearch/search/bitset/with_mask.hpp"
#include "iresearch/search/boolean/groups.hpp"
#include "iresearch/search/fill/impl.hpp"
#include "iresearch/search/fill/leaves.hpp"
#include "iresearch/search/fill/set_leaves.hpp"
#include "iresearch/search/leaf/posting_probe.hpp"
#include "iresearch/search/plan/plan.hpp"
#include "iresearch/search/plan/resolve.hpp"
#include "iresearch/search/probe/bitset_docs.hpp"
#include "iresearch/search/probe/boolean_window.hpp"
#include "iresearch/search/probe/impl.hpp"
#include "iresearch/search/probe/leaves.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::fill {

extern template SetLeaves<Erased>::SetLeaves(size_t, TakeNodes&&);

}  // namespace irs::fill
namespace irs::detail {

enum class ExcludeForm : uint8_t {
  Probes,
  Window,
  Bitset,
};

class ExcludeCosts {
 public:
  ExcludeCosts(std::span<const PostingClause> terms,
               std::span<const QueryBuilder::ptr> filters,
               RowEstimate candidates, uint64_t span, doc_id_t docs_count,
               ExcludeUse use);

  double Best() const noexcept;

  double Sparse(double sparse_lead) const noexcept {
    return Best() + sparse_lead * _candidates;
  }

  double WindowLead(double lead_docs, bool drains, bool refills) const noexcept;

  ExcludeForm Probed() const noexcept {
    if (_shared) {
      return ExcludeForm::Bitset;
    }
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
  struct Reach;
  struct Totals;

  static ExcludeForm Form(double window, double bitset, double probes) noexcept;

  void Add(const Reach& reach, const ClauseCost& clause,
           Totals& totals) noexcept;
  void AddMask(const Reach& reach, const ClauseCost& clause,
               Totals& totals) noexcept;
  void Finish(const Reach& reach, const Totals& totals) noexcept;
  void FinishBitset(const Reach& reach, const Totals& totals,
                    double share) noexcept;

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
  bool _shared = false;
};

enum class ExcludeKind : uint8_t {
  Plain,
  Masked,
  Folded,
};

using ExcludeKindAxis = EnumAxis<ExcludeKind>;

template<typename P>
inline constexpr bool kMayExcludeNothing =
  !P::template kHas<ExcludeKindAxis> ||
  P::template Pinned<ExcludeKindAxis>(ExcludeKind::Plain);

struct Exclusion {
  bool HasClauses() const noexcept {
    return !terms.empty() || !probes.empty() || !fills.empty();
  }

  bool Empty() const noexcept {
    return kind == ExcludeKind::Plain && !HasClauses();
  }

  ExcludeKind kind = ExcludeKind::Plain;
  std::span<const PostingClause> terms;
  std::vector<probe::Erased> probes;
  std::vector<FillNode::ptr> fills;
  FoldPtr set;
};

bool CollectFills(std::span<const PostingClause> terms,
                  std::span<const QueryBuilder::ptr> filters,
                  const SegmentView& segment,
                  std::vector<FillNode::ptr>& nodes);

std::optional<Exclusion> PlanExclusion(
  ExcludeUse use, std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment,
  RowEstimate candidates, uint64_t span);

std::optional<Exclusion> PlanWindowExclusion(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment,
  RowEstimate candidates);

std::optional<Exclusion> PlanMaskLedExclusion(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment,
  RowEstimate candidates);

template<typename Make>
decltype(auto) ResolveExcludeKind(ExcludeKind kind, const SegmentView& segment,
                                  Make&& make) {
  return Resolve<ExcludeKindAxis>(kind, [&]<ExcludeKind K> -> decltype(auto) {
    using Kind = Pins<Pin<ExcludeKindAxis, K>>;
    if constexpr (K == ExcludeKind::Masked) {
      return ResolvePinsFrom<Kind, DocsMaskAxis>(
        std::forward_as_tuple(DocsMaskOf{segment.Deleted()}), make);
    } else {
      return make.template operator()<Kind>();
    }
  });
}

template<typename Make>
decltype(auto) ResolveExcludePins(ExcludeKind kind, const SegmentView& segment,
                                  Make&& make) {
  return ResolveExcludeKind(kind, segment, [&]<typename P> -> decltype(auto) {
    return ResolvePinsFrom<P, InputAxis>(
      std::forward_as_tuple(SegmentDoc(segment)), make);
  });
}

template<typename Result, typename P, bool kTyped, typename Make>
Result BuildExcludeProbes(Exclusion& exclusion, Make&& make) {
  if constexpr (kTyped) {
    if (const auto terms = exclusion.terms; !terms.empty()) {
      const auto* const doc = DocOf(*terms.front().state.reader);
      return Resolve<P>(doc, [&]<typename Input> -> Result {
        using Probe = PostingProbe<Input>;
        if (terms.size() == 1) {
          const auto& own = *terms.front().state.reader;
          return make.template operator()<Probe>(
            std::forward_as_tuple(terms.front().state.cookie, DocOf(own),
                                  LayoutOf(own), BoundsOf(own)));
        }
        return make.template operator()<probe::OrLeaves<Probe>>(
          std::forward_as_tuple(terms.size(), [&](Probe& probe, size_t i) {
            const auto& own = *terms[i].state.reader;
            probe.Prepare(terms[i].state.cookie, DocOf(own), LayoutOf(own),
                          BoundsOf(own));
          }));
      });
    }
  }
  auto& probes = exclusion.probes;
  if (probes.size() == 1) {
    return make.template operator()<probe::Erased>(
      std::forward_as_tuple(std::move(probes.front())));
  }
  return make.template operator()<probe::OrLeaves<probe::Erased>>(
    std::forward_as_tuple(probes.size(), probe::TakeLeaves{probes}));
}

template<typename Result, typename P, typename Make, typename Folded,
         typename Rest>
Result BuildExclusionOf(Exclusion& exclusion, const SegmentView& segment,
                        Make&& make, Folded&& folded, Rest&& rest) {
  return Resolve<ExcludeKindAxis, P>(
    exclusion.kind, [&]<ExcludeKind K> -> Result {
      if constexpr (K == ExcludeKind::Folded) {
        return folded(make, std::forward_as_tuple(std::move(exclusion.set)));
      } else if constexpr (K == ExcludeKind::Plain) {
        return rest.template operator()<true>(make);
      } else {
        return ResolveDocsMask<P>(
          segment, [&]<DocsMaskType Mask>(Mask mask) -> Result {
            if (!exclusion.HasClauses()) {
              return make.template operator()<Mask>(
                std::forward_as_tuple(std::move(mask)));
            }
            return rest.template operator()<false>([&]<typename Other>(
                                                     auto&& args) -> Result {
              return make.template operator()<WithMask<Mask, Other>>(
                std::forward_as_tuple(std::piecewise_construct, std::move(mask),
                                      std::forward<decltype(args)>(args)));
            });
          });
      }
    });
}

using ExcludeWindow =
  probe::BooleanWindow<OrGroup<fill::SetLeaves<fill::Erased>>>;

extern template class BooleanWindowBase<ExcludeWindow, utils::Empty, false,
                                        false>;

template<typename Result, typename P, bool kTyped, typename Make>
Result BuildExcludeRest(Exclusion& exclusion, Make&& make) {
  if (auto& fills = exclusion.fills; !fills.empty()) {
    return make.template operator()<ExcludeWindow>(std::forward_as_tuple(
      std::piecewise_construct,
      std::forward_as_tuple(fills.size(), fill::TakeNodes{fills})));
  }
  return BuildExcludeProbes<Result, P, kTyped>(exclusion, make);
}

template<typename Result, typename P = NoPins, typename Make>
Result BuildExclusion(Exclusion& exclusion, const SegmentView& segment,
                      Make&& make) {
  return BuildExclusionOf<Result, P>(
    exclusion, segment, make,
    [](auto& build, auto&& set) -> Result {
      return build.template operator()<probe::BitsetDocs>(
        std::forward<decltype(set)>(set));
    },
    [&]<bool kTyped>(auto&& build) -> Result {
      return BuildExcludeRest<Result, P, kTyped>(exclusion, build);
    });
}

template<typename Result, typename P = NoPins, typename Make>
Result BuildAnyExclusion(Exclusion& exclusion, const SegmentView& segment,
                         Make&& make) {
  if constexpr (kMayExcludeNothing<P>) {
    if (exclusion.Empty()) {
      return make.template operator()<utils::Empty>(std::forward_as_tuple());
    }
  }
  return BuildExclusion<Result, P>(exclusion, segment, make);
}

template<typename Result, typename P = NoPins, typename Make>
Result BuildWindowExclusion(Exclusion& exclusion, const SegmentView& segment,
                            Make&& make) {
  const auto probed = [](auto& build) {
    return [&]<typename Probe>(auto&& args) -> Result {
      return build.template operator()<fill::ProbedAndNot<Probe>>(
        std::forward_as_tuple(std::piecewise_construct,
                              std::forward<decltype(args)>(args)));
    };
  };
  return BuildExclusionOf<Result, P>(
    exclusion, segment, make,
    [&](auto& build, auto&& set) -> Result {
      return probed(build).template operator()<probe::BitsetDocs>(
        std::forward<decltype(set)>(set));
    },
    [&]<bool kTyped>(auto&& build) -> Result {
      if (auto& fills = exclusion.fills; !fills.empty()) {
        using Excludes = fill::FilledAndNot<fill::SetLeaves<fill::Erased>>;
        return build.template operator()<Excludes>(std::forward_as_tuple(
          std::piecewise_construct,
          std::forward_as_tuple(fills.size(), fill::TakeNodes{fills})));
      }
      return BuildExcludeProbes<Result, P, kTyped>(exclusion, probed(build));
    });
}

}  // namespace irs::detail
