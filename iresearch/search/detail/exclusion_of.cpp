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
    probed = per_doc ? c
                     : batches + std::max(c - batches, 0.0) *
                                   Dirty(*this, sparse_docs);
    spread = windows * (1.0 - std::exp(-c / windows));
  }

  double c;
  double s;
  double n;

  static double Dirty(const Reach& reach, double docs) noexcept {
    return 1.0 - std::exp(-kCostBlock * docs / reach.s);
  }

  static double ProbedTermCost(const Reach& reach, double d, double share,
                               const ClauseCost& clause) noexcept {
    const double leaf = static_cast<double>(doc_limits::kBlockSize);
    const double probed = reach.probed;
    const double advances =
      probed > 0 ? probed * (1.0 - std::exp(-d / probed)) : 0.0;
    return probed * kLeafProbeCost +
           advances * static_cast<double>(kProbeSteps) +
           std::min(advances, std::max(1.0, d / leaf)) * kLeafDocsReadCost +
           clause.matches * share * clause.hit;
  }

  double blocks;
  bool per_doc;
  double sparse;
  double touched = 0;
  double batches = 0;
  double probed = 0;
  double spread = 0;
};
  double probed_lazy = 0;
  double eager = 0;
  double hits = 0;
  double exact = 0;
};
ExcludeCosts(std::span<const Term> terms,
                           std::span<const QueryBuilder::ptr> filters,
                           uint64_t candidates, uint64_t span,
                           doc_id_t docs_count, ExcludeUse use) noexcept
  : _candidates{static_cast<double>(candidates)},
    _words{static_cast<double>(SegmentWords(docs_count))},
    _windows{static_cast<double>(SegmentWindows(docs_count))} {
  double sparse = static_cast<double>(SumDocs(terms));
  for (const auto& child : filters) {
    SDB_ASSERT(child);
    sparse += ChildClauseCost(*child, docs_count).sparse;
  }
  const Reach reach{_candidates, _windows, span, docs_count, use, sparse};
  Totals totals;
  for (size_t i = 0; i != terms.size(); ++i) {
    Add(reach, TermClauseCost(CookieOf(terms[i]).docs_count, docs_count),
        totals);
  }
  for (const auto& child : filters) {
    Add(reach, ChildClauseCost(*child, docs_count), totals);
  }
  Finish(reach, totals);
  if (FoldReachesSegment(docs_count)) {
    FinishBitset(reach, totals);
  } else {
    _bitset = std::max(_window, _probed_window);
    _bitset_lead = _filled;
  }
}

              double WindowLead(double lead_docs, bool drains,
                                bool refills) const noexcept {
  const double fill =
    std::min(kWindowLeadFillCost * lead_docs, kDenseBuildWordCost * _words);
  const double per_window = refills ? kWindowLeadCost : kWindowChildLeadCost;
  const double drain = drains ? DocsEmitCost(lead_docs, _words) : 0.0;
  return fill + _windows * per_window + drain + WindowedCost();
}

ExcludeForm Form(double window, double bitset, double probes) const noexcept {
  if (probes <= std::min(window, bitset)) {
    return ExcludeForm::Probes;
  }
  if (bitset < window) {
    return ExcludeForm::Bitset;
  }
  return ExcludeForm::Window;
}

void Add(const Reach& reach, const ClauseCost& clause, Totals& totals) {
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
                        c * Dirty(reach, clause.sparse) * clause.probe;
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
    _probed_probes += ProbedTermCost(reach, d, share, clause);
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

                           Totals& totals) noexcept {
  const double probes =
    reach.per_doc ? reach.c * clause.probe
                  : reach.blocks * clause.block_probe +
                      reach.c * Dirty(reach, clause.sparse) * clause.probe;
  const double refill = reach.touched * kMaskWindowCost;
  const double lazy = refill + clause.lazy_fill * (reach.touched / _windows);
  _probes += probes;
  _probed_probes += probes;
  _lazy += lazy;
  totals.probed_lazy += lazy;
  _filled += clause.fill + refill;
  totals.eager += clause.fill;
}

void Finish(const Reach& reach, const Totals& totals) noexcept {
  const double c = reach.c;
  if (totals.exact > 1.0) {
    _probes += (reach.per_doc ? c : c * Dirty(reach, reach.sparse)) *
               kLeafProbeCost * totals.exact;
  }
  const double tests =
    reach.per_doc ? c * kWindowTestCost
                  : reach.blocks * kWindowBlockCost +
                      c * Dirty(reach, reach.sparse) * kWindowDirtyTestCost;
  _window = _lazy + tests;
  _probed_window = totals.probed_lazy + tests;
}

void FinishBitset(const Reach& reach, const Totals& totals) noexcept {
  const double c = reach.c;
  const double built = _words * kBitClearCost + totals.eager;
  _bitset = built + (reach.per_doc ? c * kBitTestCost + totals.hits * kHitCost
                                   : reach.batches * kBitsetBatchCost +
                                       c * kBitsetCandidateCost);
  _bitset_lead = built + c * kBitsetProbeCost;
}

template<typename Term>
bool CollectFills(std::span<const Term> terms,

double WindowedCost() const noexcept {
  return std::min({_probes + ProbedLead(), _filled, _bitset_lead});
}
                  std::span<const QueryBuilder::ptr> filters,
                  const TermReader* field, const SegmentView& segment,
                  std::vector<FillNode::ptr>& nodes) {
  irs::containers::ReserveMore(nodes, terms.size() + filters.size());
  const auto take = [&](FillNode::ptr node) {
    if (!node) {
      return false;
    }
    nodes.emplace_back(std::move(node));
    return true;
  };
  return VisitOrderedOf(
    terms, filters, false, 0, std::numeric_limits<size_t>::max(),
    [&](const Term& term) {
      return take(FillOf(ClauseOf(term, field), nullptr, segment));
    },
    [&](const QueryBuilder& child) {
      return take(child.PlanFill({}, ScoreMergeType::Noop));
    });
}

