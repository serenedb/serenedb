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

#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/conjunction_leaves.hpp"
#include "iresearch/search/detail/phrase_matcher.hpp"
#include "iresearch/search/detail/phrase_variadic_pos.hpp"
#include "iresearch/search/detail/posting_leaf.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::detail {

struct PhraseTerms {
  struct Repeat {
    uint32_t slot;
    uint32_t first;
    uint32_t rank;
  };

  PhraseTerms(std::span<const PostingMeta> metas,
              std::span<const PostingPositions> positions,
              std::span<const TermInterval> intervals)
    : metas{metas}, positions{positions} {
    SDB_ASSERT(metas.size() == positions.size());
    const auto same = [&](uint32_t lhs, uint32_t rhs) {
      return metas[lhs] == metas[rhs] && positions[lhs] == positions[rhs];
    };
    const auto first_of = [&](uint32_t slot) {
      uint32_t first = 0;
      while (!same(first, slot)) {
        ++first;
      }
      return first;
    };
    uint32_t repeated = 0;
    for (uint32_t slot = 1; slot != metas.size(); ++slot) {
      repeated += static_cast<uint32_t>(first_of(slot) != slot);
    }
    if (repeated == 0) {
      return;
    }
    const bool distinct = absl::c_none_of(
      intervals.subspan(1),
      [](const TermInterval& interval) { return interval.offs_min == 0; });
    leaves = containers::Fixed<uint32_t>{metas.size() - repeated};
    repeats = containers::Fixed<Repeat>{repeated};
    auto* leaf = leaves.begin();
    auto* repeat = repeats.begin();
    for (uint32_t slot = 0; slot != metas.size(); ++slot) {
      const auto first = first_of(slot);
      if (first == slot) {
        *leaf++ = slot;
        continue;
      }
      uint32_t rank = 0;
      if (distinct) {
        for (auto j = first + 1; j <= slot; ++j) {
          rank += static_cast<uint32_t>(same(j, slot));
        }
      }
      *repeat++ = {slot, first, rank};
    }
  }

  size_t LeafCount() const noexcept {
    return repeats.empty() ? metas.size() : leaves.size();
  }

  uint32_t Leaf(size_t i) const noexcept {
    return repeats.empty() ? static_cast<uint32_t>(i) : leaves[i];
  }

  std::span<const PostingMeta> metas;
  std::span<const PostingPositions> positions;
  containers::Fixed<uint32_t> leaves;
  containers::Fixed<Repeat> repeats;
};

template<typename Matcher, typename Leaf, size_t N = 0, typename Slot = Leaf>
class PhraseSlots {
  static constexpr bool kVariadic = !std::is_same_v<Slot, Leaf>;
  static constexpr bool kRepeats = !kVariadic && N == 0;

 public:
  template<typename... Args>
  PhraseSlots(const PhraseTerms& terms, std::span<const TermInterval> intervals,
              const duckdb::InputFile* doc_in, IndexFeatures layout,
              const duckdb::InputFile& pos_in, const duckdb::InputFile* pay_in,
              Args&&... args)
    : _matcher{terms.metas.size(), std::forward<Args>(args)...},
      _repeats{terms.repeats.size()},
      _leaves{terms.LeafCount(), [&](size_t i) { return terms.Leaf(i); },
              [&](uint32_t j) { return terms.metas[j].docs_count; },
              [&](uint32_t j) {
                return std::forward_as_tuple(terms.metas[j], terms.positions[j],
                                             doc_in, layout, pos_in, pay_in);
              },
              [&](uint32_t j, Leaf& leaf) {
                _matcher.Position(j) = {&leaf.Positions(), intervals[j]};
                if constexpr (kRepeats) {
                  for (size_t i = 0; i != terms.repeats.size(); ++i) {
                    const auto [slot, first, rank] = terms.repeats[i];
                    if (first != j) {
                      continue;
                    }
                    auto& repeat = _repeats[i];
                    leaf.PreparePositions(repeat.pos, terms.metas[slot],
                                          terms.positions[slot], pos_in,
                                          pay_in);
                    repeat.lead = &leaf.Positions();
                    repeat.rank = rank;
                    _matcher.Position(slot) = {&repeat.pos, intervals[slot]};
                  }
                }
              }} {
    static_assert(!kVariadic);
    SDB_ASSERT(terms.metas.size() == intervals.size());
    SDB_ASSERT(terms.metas.size() > 1);
    SDB_ASSERT(kRepeats || terms.repeats.empty());
    _matcher.Finish();
  }

  template<typename... Args>
  PhraseSlots(std::span<const PostingMeta> metas,
              std::span<const PostingPositions> positions,
              std::span<const uint32_t> offsets,
              std::span<const score_t> boosts,
              std::span<const TermInterval> intervals,
              const duckdb::InputFile* doc_in, IndexFeatures layout,
              const duckdb::InputFile& pos_in, const duckdb::InputFile* pay_in,
              Args&&... args)
    : _terms{metas.size(), std::piecewise_construct,
             [&](size_t i) {
               return std::forward_as_tuple(metas[i], positions[i], doc_in,
                                            layout, pos_in, pay_in);
             }},
      _matcher{intervals.size(), std::forward<Args>(args)...},
      _leaves{intervals.size(),
              [&](uint32_t j) {
                uint64_t estimate = 0;
                for (auto i = offsets[j]; i != offsets[j + 1]; ++i) {
                  estimate += metas[i].docs_count;
                }
                return estimate;
              },
              [&](uint32_t j) {
                const auto offset = offsets[j];
                return std::tuple<Leaf*, uint32_t, const score_t*>{
                  _terms.data() + offset, offsets[j + 1] - offset,
                  boosts.empty() ? nullptr : boosts.data() + offset};
              },
              [&](uint32_t j, Slot& slot) {
                _matcher.Position(j) = {&slot.Positions(), intervals[j]};
              }} {
    static_assert(kVariadic);
    SDB_ASSERT(offsets.size() == intervals.size() + 1);
    SDB_ASSERT(offsets.back() == metas.size());
    SDB_ASSERT(boosts.empty() == !Slot::Position::kHasBoost);
    SDB_ASSERT(boosts.empty() || boosts.size() == metas.size());
    SDB_ASSERT(intervals.size() > 1 || metas.size() > 1);
    _matcher.Finish();
    for (auto& slot : _leaves) {
      if (auto* leaf = slot.Single()) {
        _bound = leaf;
        break;
      }
    }
  }

  PhraseSlots(PhraseSlots&&) = delete;
  PhraseSlots& operator=(PhraseSlots&&) = delete;

  doc_id_t Seek(doc_id_t from) { return _leaves.Seek(from); }

  doc_id_t Next(doc_id_t) { return _leaves.Next(); }

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    return _leaves.Probe(target);
  }

  bool HintSpans(std::span<const DocSpan> spans) {
    static_assert(kBounds);
    const auto* const bound = BoundLeaf();
    bool hinted = false;
    for (auto& slot : _leaves) {
      for (auto& leaf : LeavesOf(slot)) {
        const bool hints = leaf.HintSpans(spans);
        hinted = hinted || (&leaf == bound && hints);
      }
    }
    return hinted;
  }

  bool Match(doc_id_t) { return Collect() && _matcher.Match(); }

  static constexpr bool kHasFreqBound =
    requires(Matcher& m) { m.DocFreqBound(); };

  uint32_t FreqBound()
    requires(kHasFreqBound)
  {
    return Collect() ? _matcher.DocFreqBound() : 0;
  }

  void Gate() {
    const auto lead = EstimateOf(LeavesOf(_leaves.Lead()));
    for (size_t i = 1; i != _leaves.Size(); ++i) {
      auto& slot = _leaves.begin()[i];
      const auto leaves = LeavesOf(slot);
      double reads = 0;
      double locate = 0;
      for (const auto& leaf : leaves) {
        reads += LeadLeafReads(lead, leaf.Estimate());
        locate += LeadLocateCost(lead, leaf.Estimate());
      }
      if (locate + reads * kLeafReadCost <= kBoundCheckCost) {
        continue;
      }
      auto& gate = _gates[i];
      gate.locate = locate;
      if (leaves.size() == 1) {
        gate.share = 1.0 / reads;
        gate.read = kLeafReadCost;
      } else {
        gate.read = reads * kLeafReadCost;
      }
      _gating = true;
    }
  }

  bool Gating() const noexcept { return _gating; }

  template<typename Admit>
  doc_id_t Next(doc_id_t, doc_id_t end, Admit&& admit)
    requires(kHasFreqBound)
  {
    struct Consult {
      IRS_FORCE_INLINE bool Admits(doc_id_t candidate, size_t cold) {
        auto& gate = slots._gates[cold];
        if (!gate.Armed() || gate.Skips()) {
          return true;
        }
        auto* slot = slots._leaves.begin();
        const auto* const stop = slot + cold;
        auto freq = DocFreqOf(*slot);
        while (++slot != stop) {
          freq = std::min(freq, DocFreqOf(*slot));
        }
        const bool admitted =
          admit(candidate, slots._matcher.FreqBoundOf(freq));
        gate.Checked(admitted);
        return admitted;
      }

      IRS_FORCE_INLINE void Probed(size_t cold, bool matched) noexcept {
        slots._gates[cold].Probed(matched);
      }

      PhraseSlots& slots;
      Admit& admit;
    } consult{*this, admit};
    return _leaves.Next(end, consult);
  }

  bool MatchOrdered(doc_id_t)
    requires(kHasFreqBound)
  {
    return _matcher.template Match<true>();
  }

  uint32_t FreqBoundOf(uint32_t freq) const noexcept
    requires(kHasFreqBound)
  {
    return _matcher.FreqBoundOf(freq);
  }

  Leaf* BoundLeaf() noexcept {
    if constexpr (kVariadic) {
      return _bound;
    } else {
      return &_leaves.Lead();
    }
  }

  uint32_t Freq() const noexcept { return _matcher.GetFreq(); }

  static constexpr bool kOffsets = Leaf::kOffsets;
  static_assert(kOffsets == Matcher::kOffsets);
  static constexpr bool kBounds = Leaf::kBounds;

  std::pair<uint32_t, uint32_t> Offsets() const noexcept
    requires(kOffsets)
  {
    return _matcher.Offsets();
  }

  bool NextAlignment()
    requires(kOffsets)
  {
    return _matcher.NextAlignment();
  }

  score_t Scale() const noexcept
    requires(Matcher::kHasScale)
  {
    return _matcher.GetScale();
  }

 private:
  using Leaves = ConjunctionLeaves<Slot, N>;

  static constexpr uint32_t kGateWindow = 64;
  static constexpr uint32_t kGateSkip = 2 * kGateWindow;
  static constexpr uint32_t kGateBackoff = 6;

  struct SlotGate {
    bool Armed() const noexcept { return locate != 0; }

    bool Skips() noexcept {
      if (skip == 0) {
        return false;
      }
      --skip;
      return true;
    }

    void Probed(bool matched) noexcept {
      ++probes;
      matches += static_cast<uint32_t>(matched);
    }

    IRS_FORCE_INLINE void Checked(bool admitted) noexcept {
      admits += static_cast<uint32_t>(admitted);
      if (++checks == kGateWindow) [[unlikely]] {
        Decide();
      }
    }

    IRS_NO_INLINE void Decide() noexcept {
      const auto pass = static_cast<double>(admits) / checks;
      const auto match = (matches + 1.0) / (probes + 2.0);
      if (BoundCheckSaving(share, read, locate, pass, match) > 0) {
        backoff /= 2;
      } else {
        skip = kGateSkip << backoff;
        backoff = std::min(backoff + 1, kGateBackoff);
      }
      checks = 0;
      admits = 0;
    }

    double share = 0;
    double read = 0;
    double locate = 0;
    uint32_t checks = 0;
    uint32_t admits = 0;
    uint32_t probes = 0;
    uint32_t matches = 0;
    uint32_t skip = 0;
    uint32_t backoff = 0;
  };

  static std::span<Leaf> LeavesOf(Slot& slot) noexcept {
    if constexpr (kVariadic) {
      return slot.Leaves();
    } else {
      return {&slot, 1};
    }
  }

  static uint64_t EstimateOf(std::span<Leaf> leaves) {
    uint64_t docs = 0;
    for (const auto& leaf : leaves) {
      docs += leaf.Estimate();
    }
    return docs;
  }

  static uint32_t DocFreqOf(Slot& slot) {
    if constexpr (kVariadic) {
      slot.OnMatch();
    }
    return slot.Positions().DocFreq();
  }

  bool Collect() {
    if constexpr (kVariadic) {
      for (auto& slot : _leaves) {
        slot.OnMatch();
      }
    } else {
      if constexpr (kRepeats) {
        if (!_repeats.empty()) {
          return FollowRepeats();
        }
      }
    }
    return true;
  }

  IRS_NO_INLINE bool FollowRepeats() noexcept {
    bool enough = true;
    for (auto& repeat : _repeats) {
      repeat.pos.Follow(*repeat.lead);
      enough &= repeat.lead->DocFreq() > repeat.rank;
    }
    return enough;
  }

  struct Repeat {
    typename Leaf::Position pos;
    const typename Leaf::Position* lead = nullptr;
    uint32_t rank = 0;
  };

  [[no_unique_address]] utils::Need<kVariadic, containers::Fixed<Leaf>> _terms;
  Matcher _matcher;
  [[no_unique_address]] utils::Need<kRepeats, containers::Fixed<Repeat>>
    _repeats;
  Leaves _leaves;
  [[no_unique_address]] utils::Need<kVariadic, Leaf*> _bound{};
  containers::Fixed<SlotGate, N> _gates{_leaves.Size()};
  bool _gating = false;
};

}  // namespace irs::detail
