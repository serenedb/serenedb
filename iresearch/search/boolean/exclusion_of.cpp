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

#include "iresearch/search/boolean/exclusion_of.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

#include "iresearch/search/bitset/build.hpp"
#include "iresearch/search/plan/collect.hpp"

namespace irs::detail {
namespace {

enum class MaskRole : uint8_t {
  Absent,
  Excludes,
  Leads,
};

bool TakeProbes(std::span<const PostingClause> terms,
                std::span<const QueryBuilder::ptr> filters,
                const SegmentView& segment, uint64_t candidates,
                std::vector<probe::Erased>& probes) {
  probes.reserve(terms.size() + filters.size());
  const auto take = [&](ProbeNode::ptr node) {
    if (!node) {
      return false;
    }
    probes.emplace_back(std::move(node));
    return true;
  };
  const bool taken = VisitOrderedOf(
    terms, filters, false, 0, std::numeric_limits<size_t>::max(),
    [&](const PostingClause& term) {
      return take(ProbeOf(term, nullptr, segment, candidates));
    },
    [&](const QueryBuilder& child) {
      return take(ProbeOf(PostingClause{TermState{nullptr, PostingMeta{}}},
                          &child, segment, candidates));
    });
  if (probes.size() > probe::kFewLeaves) {
    using Any = probe::OrLeaves<probe::Erased, 0, false, true>;
    auto any = std::make_unique<probe::Impl<Any>>(probes.size(),
                                                  probe::TakeLeaves{probes});
    probes.clear();
    probes.emplace_back(std::move(any));
  }
  return taken;
}

FoldPtr FoldExcludes(std::span<const PostingClause> terms,
                     std::span<const QueryBuilder::ptr> filters,
                     const SegmentView& segment, bool masked) {
  const FoldKey key{
    .terms = terms.data(),
    .filters = filters.data(),
    .term_count = terms.size(),
    .filter_count = filters.size(),
    .masked = masked,
  };
  return MakeFold(key, [&](bool shared) -> FoldPtr {
    std::vector<FillNode::ptr> fills;
    if (!CollectFills({}, filters, segment, fills)) {
      return {};
    }
    auto set = TermsBitset(terms, nullptr, SegmentDoc(segment),
                           static_cast<doc_id_t>(segment.Docs()));
    for (const auto& node : fills) {
      ReadFill(*node, set.End(), set.Words());
    }
    set.Trim();
    if (masked) {
      ResolveDocsMask(segment, [&]<DocsMaskType Mask>(Mask mask) {
        mask.FillOr(doc_limits::kMin, set.End(), set.Words());
      });
    }
    return BitsetStorage::Share(std::move(set), shared);
  });
}

std::optional<Exclusion> PlanForm(ExcludeForm form,
                                  std::span<const PostingClause> terms,
                                  std::span<const QueryBuilder::ptr> filters,
                                  const SegmentView& segment,
                                  RowEstimate candidates, MaskRole role) {
  Exclusion out;
  if (role == MaskRole::Excludes) {
    out.kind = ExcludeKind::Masked;
  }
  switch (form) {
    case ExcludeForm::Probes:
      if (role == MaskRole::Absent && filters.empty()) {
        out.terms = terms;
      } else if (!TakeProbes(terms, filters, segment, candidates.kept,
                             out.probes)) {
        return std::nullopt;
      }
      return out;
    case ExcludeForm::Bitset:
      out.set =
        FoldExcludes(terms, filters, segment, role == MaskRole::Excludes);
      if (!out.set) {
        return std::nullopt;
      }
      out.kind = ExcludeKind::Folded;
      return out;
    case ExcludeForm::Window:
      break;
  }
  if (!CollectFills(terms, filters, segment, out.fills)) {
    return std::nullopt;
  }
  return out;
}

template<typename Form>
std::optional<Exclusion> PlanBy(std::span<const PostingClause> terms,
                                std::span<const QueryBuilder::ptr> filters,
                                const SegmentView& segment,
                                RowEstimate candidates, Form&& form) {
  const auto split = SplitMask(filters);
  if (terms.empty() && split.rest.empty()) {
    Exclusion out;
    if (split.masked) {
      out.kind = ExcludeKind::Masked;
    }
    return out;
  }
  return PlanForm(form(), terms, split.rest, segment, candidates,
                  split.masked ? MaskRole::Excludes : MaskRole::Absent);
}

}  // namespace

struct ExcludeCosts::Reach {
  Reach(double candidates, double windows, uint64_t span, doc_id_t docs_count,
        ExcludeUse use, double sparse_docs) noexcept
    : c{candidates},
      s{static_cast<double>(std::max<uint64_t>(span, 1))},
      n{static_cast<double>(std::max<doc_id_t>(docs_count, 1))},
      blocks{c / kCostBlock},
      per_doc{use == ExcludeUse::PerDoc},
      sparse{sparse_docs} {
    touched = per_doc
                ? windows * (1.0 - std::exp(-c / windows))
                : std::min(windows,
                           blocks * (1.0 + kCostBlock * n / s /
                                             static_cast<double>(kWindowDocs)));
    const double lead_blocks = std::max(1.0, s / kCostBlock);
    batches = per_doc ? c : lead_blocks * (1.0 - std::exp(-c / lead_blocks));
    probed =
      per_doc ? c : batches + std::max(c - batches, 0.0) * Dirty(sparse_docs);
    spread = windows * (1.0 - std::exp(-c / windows));
  }

  double Dirty(double docs) const noexcept {
    return 1.0 - std::exp(-kCostBlock * docs / s);
  }

  double TermCost(double d, double share,
                  const ClauseCost& clause) const noexcept {
    const double leaf = static_cast<double>(doc_limits::kBlockSize);
    const double advances =
      probed > 0 ? probed * (1.0 - std::exp(-d / probed)) : 0.0;
    return probed * kLeafProbeCost +
           advances * static_cast<double>(kProbeSteps) +
           std::min(advances, std::max(1.0, d / leaf)) * kLeafDocsReadCost +
           clause.matches * share * clause.hit;
  }

  double c;
  double s;
  double n;
  double blocks;
  bool per_doc;
  double sparse;
  double touched = 0;
  double batches = 0;
  double probed = 0;
  double spread = 0;
};

struct ExcludeCosts::Totals {
  double probed_lazy = 0;
  double eager = 0;
  double hits = 0;
  double exact = 0;
};

ExcludeCosts::ExcludeCosts(std::span<const PostingClause> terms,
                           std::span<const QueryBuilder::ptr> filters,
                           RowEstimate candidates, uint64_t span,
                           doc_id_t docs_count, ExcludeUse use)
  : _candidates{static_cast<double>(candidates.most)},
    _words{static_cast<double>(SegmentWords(docs_count))},
    _windows{static_cast<double>(SegmentWindows(docs_count))} {
  double sparse = static_cast<double>(SumDocs(terms));
  for (const auto& child : filters) {
    SDB_ASSERT(child);
    sparse += ChildClauseCost(*child, docs_count).sparse;
  }
  const Reach reach{_candidates, _windows, span, docs_count, use, sparse};
  Totals totals;
  for (const auto& term : terms) {
    Add(reach, TermClauseCost(CookieOf(term).docs_count, docs_count), totals);
  }
  for (const auto& child : filters) {
    Add(reach, ChildClauseCost(*child, docs_count), totals);
  }
  Finish(reach, totals);
  const auto share = FoldShare(docs_count);
  if (FoldReachesSegment(docs_count)) {
    FinishBitset(reach, totals, share);
    return;
  }
  if (share > 0) {
    FinishBitset(reach, totals, share / kFoldExcludeMargin);
    _shared = _bitset < std::min(_probes, _window) &&
              SharedFoldIsFaster(terms, share, docs_count) &&
              FoldProbeIsFaster(terms, static_cast<double>(candidates.kept),
                                share, docs_count, kFoldMargin);
  }
  if (!_shared) {
    _bitset = std::max(_window, _probed_window);
    _bitset_lead = _filled;
  }
}

double ExcludeCosts::Best() const noexcept {
  return std::min({_probes, _window, _bitset});
}

double ExcludeCosts::WindowLead(double lead_docs, bool drains,
                                bool refills) const noexcept {
  const double fill =
    std::min(kWindowLeadFillCost * lead_docs, kDenseBuildWordCost * _words);
  const double per_window = refills ? kWindowLeadCost : kWindowChildLeadCost;
  const double drain = drains ? DocsEmitCost(lead_docs, _words) : 0.0;
  return fill + _windows * per_window + drain +
         std::min({_probes + ProbedLead(), _filled, _bitset_lead});
}

ExcludeForm ExcludeCosts::Form(double window, double bitset,
                               double probes) noexcept {
  if (probes <= std::min(window, bitset)) {
    return ExcludeForm::Probes;
  }
  if (bitset < window) {
    return ExcludeForm::Bitset;
  }
  return ExcludeForm::Window;
}

void ExcludeCosts::Add(const Reach& reach, const ClauseCost& clause,
                       Totals& totals) noexcept {
  if (clause.mask) {
    AddMask(reach, clause, totals);
    return;
  }
  const double c = reach.c;
  const auto d = static_cast<double>(clause.docs);
  const auto leaves = static_cast<double>(clause.leaves);
  const double reached = d * std::min(1.0, c / reach.s);
  const double steps = std::min(reached, c);
  const double r = c > 0 ? reached / c : 0.0;
  const double step = kStepBaseCost + kStepJumpCost * std::max(0.0, 1.0 - r);
  const double share = std::min(1.0, c / reach.n);
  const double block_probe =
    clause.block_probe +
    (clause.exact ? kBlockSeekCost * std::min(1.0, 4.0 * d / reach.s) : 0.0);
  double probes = reach.per_doc
                    ? c * clause.probe
                    : reach.blocks * block_probe +
                        c * reach.Dirty(clause.sparse) * clause.probe;
  probes += steps * step +
            kDecodeCost * std::min(reached, c * kCostBlock * leaves) +
            clause.matches * share * clause.hit;
  _probes += probes;
  const double refill =
    reach.touched * (clause.exact    ? kWindowRefillCost * leaves
                     : clause.nested ? kWindowNestedRefillCost
                                     : kWindowChildRefillCost +
                                         kWindowChildSeekCost *
                                           (1.0 - reach.touched / _windows));
  const double lazy = refill + clause.lazy_fill * (reach.touched / _windows);
  _lazy += lazy;
  if (clause.exact && clause.leaves == 1) {
    _probed_probes += reach.TermCost(d, share, clause);
    totals.probed_lazy += reach.spread * kWindowRefillCost +
                          clause.lazy_fill * (reach.spread / _windows);
  } else {
    _probed_probes += probes;
    totals.probed_lazy += lazy;
  }
  _filled += (clause.exact ? kFilledCost * d : clause.fill) + refill;
  totals.eager += clause.exact ? clause.fill
                  : clause.nested
                    ? clause.fill + _windows * kEagerNestedWindowCost
                    : clause.fill + _windows * kEagerChildWindowCost;
  totals.hits += d * share;
  totals.exact += clause.exact ? 1.0 : 0.0;
}

void ExcludeCosts::AddMask(const Reach& reach, const ClauseCost& clause,
                           Totals& totals) noexcept {
  const double probes =
    reach.per_doc ? reach.c * clause.probe
                  : reach.blocks * clause.block_probe +
                      reach.c * reach.Dirty(clause.sparse) * clause.probe;
  const double refill = reach.touched * kMaskWindowCost;
  const double lazy = refill + clause.lazy_fill * (reach.touched / _windows);
  _probes += probes;
  _probed_probes += probes;
  _lazy += lazy;
  totals.probed_lazy += lazy;
  _filled += clause.fill + refill;
  totals.eager += clause.fill;
}

void ExcludeCosts::Finish(const Reach& reach, const Totals& totals) noexcept {
  const double c = reach.c;
  if (totals.exact > 1.0) {
    _probes += (reach.per_doc ? c : c * reach.Dirty(reach.sparse)) *
               kLeafProbeCost * totals.exact;
  }
  const double tests =
    reach.per_doc ? c * kWindowTestCost
                  : reach.blocks * kWindowBlockCost +
                      c * reach.Dirty(reach.sparse) * kWindowDirtyTestCost;
  _window = _lazy + tests;
  _probed_window = totals.probed_lazy + tests;
}

void ExcludeCosts::FinishBitset(const Reach& reach, const Totals& totals,
                                double share) noexcept {
  const double c = reach.c;
  const double built = (_words * kBitClearCost + totals.eager) / share;
  _bitset = built + (reach.per_doc ? c * kBitTestCost + totals.hits * kHitCost
                                   : reach.batches * kBitsetBatchCost +
                                       c * kBitsetCandidateCost);
  _bitset_lead = built + c * kBitsetProbeCost;
}

bool CollectFills(std::span<const PostingClause> terms,
                  std::span<const QueryBuilder::ptr> filters,
                  const SegmentView& segment,
                  std::vector<FillNode::ptr>& nodes) {
  nodes.reserve(terms.size() + filters.size());
  const auto take = [&](FillNode::ptr node) {
    if (!node) {
      return false;
    }
    nodes.emplace_back(std::move(node));
    return true;
  };
  return VisitOrderedOf(
    terms, filters, false, 0, std::numeric_limits<size_t>::max(),
    [&](const PostingClause& term) {
      return take(FillOf(term, nullptr, segment));
    },
    [&](const QueryBuilder& child) {
      return take(FillOf(PostingClause{TermState{nullptr, PostingMeta{}}},
                         &child, segment));
    });
}

std::optional<Exclusion> PlanExclusion(
  ExcludeUse use, std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment,
  RowEstimate candidates, uint64_t span) {
  return PlanBy(terms, filters, segment, candidates, [&] {
    return ExcludeCosts{
      terms, filters, candidates, span, static_cast<doc_id_t>(segment.Docs()),
      use}
      .Probed();
  });
}

std::optional<Exclusion> PlanWindowExclusion(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment,
  RowEstimate candidates) {
  return PlanBy(terms, filters, segment, candidates, [&] {
    return ExcludeCosts{terms,
                        filters,
                        candidates,
                        candidates.most,
                        static_cast<doc_id_t>(segment.Docs()),
                        ExcludeUse::PerDoc}
      .Windowed();
  });
}

std::optional<Exclusion> PlanMaskLedExclusion(
  std::span<const PostingClause> terms,
  std::span<const QueryBuilder::ptr> filters, const SegmentView& segment,
  RowEstimate candidates) {
  const auto split = SplitMask(filters);
  SDB_ASSERT(split.masked);
  SDB_ASSERT(!terms.empty() || !split.rest.empty());
  const ExcludeCosts costs{terms,
                           filters,
                           candidates,
                           candidates.most,
                           static_cast<doc_id_t>(segment.Docs()),
                           ExcludeUse::PerDoc};
  return PlanForm(costs.Probed(), terms, split.rest, segment, candidates,
                  MaskRole::Leads);
}

}  // namespace irs::detail
