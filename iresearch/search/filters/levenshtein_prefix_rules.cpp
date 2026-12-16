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

#include "iresearch/search/filters/levenshtein_prefix_rules.hpp"

#include <array>
#include <cstddef>
#include <string_view>
#include <utf8proc_wrapper.hpp>
#include <vector>

#include "iresearch/search/filters/boolean_filter.hpp"
#include "iresearch/search/filters/common.hpp"
#include "iresearch/search/filters/filter_optimizer.hpp"
#include "iresearch/search/filters/levenshtein_filter.hpp"
#include "iresearch/search/filters/prefix_filter.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs::optimizer {
namespace {

struct LevenshteinPrefixFusionRule {
  static constexpr std::string_view kName = "levenshtein_prefix_fusion";
  static constexpr std::array kTargets{Type<BooleanFilter>::id()};
  static constexpr bool kEnable = true;

  static bool Apply(Filter::ptr& slot, const OptimizeContext& ctx);
};

bool SplitsCharacter(const ByEditDistanceOptions& opts, bytes_view target,
                     size_t cut) noexcept {
  return !opts.bytes && cut < target.size() &&
         duckdb::Utf8Proc::IsContinuation(target[cut]);
}

struct PrefixEntry {
  const Filter* node;
  field_id field;
  bytes_view term;
  const Scorer* scorer;
  score_t boost;
};

bool LevenshteinPrefixFusionRule::Apply(Filter::ptr& slot,
                                        const OptimizeContext& ctx) {
  auto& node = irs::utils::downCast<BooleanFilter>(*slot);
  const bool scores = !ScoreIsIgnored(node, ctx);
  auto& children = node.Bucket(Occur::Must).filters;

  TrackedVector<PrefixEntry> prefixes{
    TrackedAllocator<PrefixEntry>{node.get_allocator()}};
  for (size_t i = 0; i < children.size(); ++i) {
    if (children[i]->type() == Type<ByPrefix>::id()) {
      auto& prefix = irs::utils::downCast<ByPrefix>(*children[i]);
      if (ctx.HasAnalyzer(prefix.field_id())) {
        continue;
      }
      prefixes.emplace_back(children[i].get(), prefix.field_id(),
                            prefix.options().term, children[i]->GetScorer(),
                            prefix.GetBoost());
    }
  }
  if (prefixes.empty()) {
    return false;
  }

  bool changed = false;
  containers::TrackedFlatHashSet<const Filter*> remove_prefixes{
    TrackedAllocator<const Filter*>{node.get_allocator()}};
  for (auto& child : children) {
    if (child->type() != Type<ByEditDistance>::id()) {
      continue;
    }
    auto& filter = irs::utils::downCast<ByEditDistance>(*child);
    if (ctx.HasAnalyzer(filter.field_id())) {
      continue;
    }
    auto& opts = *filter.mutable_options();

    auto target = opts.prefix;
    target += opts.term;

    const PrefixEntry* best = nullptr;
    for (const auto& entry : prefixes) {
      if (entry.field != filter.field_id() ||
          (scores && entry.scorer != child->GetScorer()) ||
          !bytes_view{target}.starts_with(entry.term) ||
          (entry.term.size() > opts.prefix.size() &&
           SplitsCharacter(opts, target, entry.term.size()))) {
        continue;
      }
      changed = true;
      if (remove_prefixes.insert(entry.node).second && scores) {
        child->SetBoost(
          MergedBoost(node.MergeType(), child->GetBoost(), entry.boost));
      }
      if (entry.term.size() <= opts.prefix.size()) {
        continue;
      }
      if (best == nullptr || entry.term.size() > best->term.size()) {
        best = &entry;
      }
    }
    if (best == nullptr) {
      continue;
    }

    opts.prefix.assign(target, 0, best->term.size());
    opts.term.assign(target, best->term.size());
  }
  auto it = std::remove_if(
    children.begin(), children.end(),
    [&](const auto& child) { return remove_prefixes.erase(child.get()) == 1; });
  children.erase(it, children.end());

  return changed;
}

}  // namespace

void InitLevenshteinPrefixFusion() {
  RegisterRule<LevenshteinPrefixFusionRule>();
}

}  // namespace irs::optimizer
