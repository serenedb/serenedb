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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/formats/posting/doc_input.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/detail/bitset_build.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/query_profile.hpp>
#include <iresearch/search/queries/boolean_query.hpp>
#include <iresearch/search/queries/docs_mask_query.hpp>
#include <iresearch/search/queries/posting_heads.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <span>
#include <vector>

#include "connector/scan/scan_plan.h"
#include "connector/scan/scan_state.h"

namespace sdb::connector {
namespace {

irs::field_id ColumnOfField(const ScanBindData& bind,
                            irs::field_id field) noexcept {
  if (!irs::field_limits::valid(field)) {
    return irs::field_limits::invalid();
  }
  if (bind.relation.IsSearchTable()) {
    for (const auto& key : bind.relation.ScannedIndex().constraint_keys) {
      if (key.field == field && catalog::IsSingleColumnKey(key)) {
        return key.columns.front();
      }
    }
  }
  const auto& config = *bind.relation.inverted_config;
  const auto lookup = config.LookupField(field);
  const auto key_field = lookup.entry ? lookup.entry_field_id : field;
  if (const auto* key = config.FindKey(key_field)) {
    return key->column_id;
  }
  return field;
}

bool CollectColumns(const irs::Filter& filter, const ScanBindData& bind,
                    std::vector<irs::field_id>& out) {
  if (filter.type() == irs::Type<irs::BooleanFilter>::id()) {
    const auto& node = irs::utils::downCast<irs::BooleanFilter>(filter);
    bool exact = true;
    for (const auto occur : irs::kAllOccur) {
      for (const auto& term : node.Terms(occur)) {
        if (const auto col = ColumnOfField(bind, term.field);
            irs::field_limits::valid(col)) {
          out.push_back(col);
        } else {
          exact = false;
        }
      }
      for (const auto& child : node.Filters(occur)) {
        exact &= CollectColumns(*child, bind, out);
      }
    }
    return exact;
  }
  if (const auto col = ColumnOfField(bind, filter.FieldId());
      irs::field_limits::valid(col)) {
    out.push_back(col);
    return true;
  }
  return false;
}

uint64_t AllDualsMask(size_t count) noexcept {
  SDB_ASSERT(count <= ColumnCheckPlan::kMaxDuals);
  return count == 0 ? 0 : ~uint64_t{0} >> (ColumnCheckPlan::kMaxDuals - count);
}

struct PreparedTerm {
  const irs::TermReader* reader = nullptr;
  irs::PostingMeta meta{};
  irs::score_t boost = irs::kNoBoost;
  uint8_t comp = ColumnCheckPlan::kKeep;
};

bool PrepareTerms(std::span<const irs::TermClause> terms,
                  std::span<const uint8_t> comps,
                  const irs::SegmentView& segment, irs::score_t boost,
                  bool required, std::vector<PreparedTerm>& out) {
  out.reserve(terms.size());
  size_t pos = 0;
  while (pos != terms.size()) {
    size_t end = pos + 1;
    while (end != terms.size() && terms[end].field == terms[pos].field &&
           terms[end].dict == terms[pos].dict) {
      ++end;
    }
    const auto run = terms.subspan(pos, end - pos);
    const auto* reader = segment.Field(run.front().field, run.front().dict);
    if (!reader) {
      if (required) {
        return false;
      }
      pos = end;
      continue;
    }
    irs::FileRanges docs;
    size_t found = 0;
    reader->LookupBatch(
      run.size(), [&](size_t i) -> irs::bytes_view { return run[i].term; },
      [&](size_t i, const irs::PostingMeta& meta) {
        if (meta.docs_count == 0) {
          return;
        }
        ++found;
        if (const auto extent = irs::DocExtent(meta); extent != 0) {
          docs.push_back({.offset = meta.doc_start, .size = extent});
        }
        out.push_back({.reader = reader,
                       .meta = meta,
                       .boost = required ? boost * run[i].boost : irs::kNoBoost,
                       .comp = comps[pos + i]});
      });
    if (required && found != run.size()) {
      return false;
    }
    if (const auto* doc = reader->Handles().doc; doc && run.size() > 1) {
      doc->Hint(docs);
    }
    pos = end;
  }
  return true;
}

double IndexClauseCost(double candidates, uint64_t leaves, uint64_t postings,
                       irs::doc_id_t docs, bool split) noexcept {
  constexpr double kLeafOpen = 3.0;
  constexpr double kScatter = 0.25;
  constexpr double kBitTest = 0.5;
  const auto l = static_cast<double>(leaves);
  const auto words = irs::detail::SegmentWords(docs);
  const auto windows = static_cast<double>(irs::detail::SegmentWindows(docs));
  const auto read = irs::detail::DensePosting(postings / leaves, docs)
                      ? static_cast<double>(leaves * words)
                      : static_cast<double>(postings);
  double best = l * kLeafOpen + candidates * l;
  if (leaves > 1) {
    const double touched = windows * (1.0 - std::exp(-candidates / windows));
    const double window = l * kLeafOpen + touched * (0.25 * l + 4.0) +
                          read * (touched / windows) * kScatter +
                          candidates * kBitTest;
    best = std::min(best, window);
  }
  if (!split) {
    const double fold = l * kLeafOpen + static_cast<double>(words) * kScatter +
                        read * kScatter + candidates * kBitTest;
    best = std::min(best, fold);
  }
  return best;
}

double ColumnCheckCost(double candidates, double selectivity,
                       bool has_deferred) noexcept {
  constexpr double kColumnCheck = 4.0;
  const double factor = has_deferred ? std::max(0.0, 1.0 - selectivity) : 1.0;
  return candidates * kColumnCheck * factor;
}

irs::QueryBuilder::ptr PrepareWithColumnChecks(const irs::BooleanFilter& root,
                                               const ColumnCheckPlan& plan,
                                               const irs::SegmentView& segment,
                                               const irs::PrepareContext& ctx,
                                               bool split,
                                               uint64_t& checked_duals) {
  checked_duals = 0;
  const auto docs = static_cast<irs::doc_id_t>(segment.Docs());
  if (docs == 0) {
    return irs::QueryBuilder::Empty();
  }
  const auto composite_boost = ctx.boost * root.GetBoost();
  auto child_ctx = ctx;
  child_ctx.boost = composite_boost;

  std::vector<PreparedTerm> must_terms;
  if (!PrepareTerms(root.Terms(irs::Occur::Must), plan.must_terms, segment,
                    composite_boost, true, must_terms)) {
    return irs::QueryBuilder::Empty();
  }

  const auto must_filters = root.Filters(irs::Occur::Must);
  std::vector<irs::QueryBuilder::ptr> must_queries;
  must_queries.reserve(must_filters.size());
  for (const auto& filter : must_filters) {
    auto query = irs::PrepareFilter(*filter, segment, child_ctx);
    if (irs::QueryBuilder::IsEmpty(*query)) {
      return irs::QueryBuilder::Empty();
    }
    must_queries.push_back(std::move(query));
  }

  std::vector<PreparedTerm> must_not_terms;
  PrepareTerms(root.Terms(irs::Occur::MustNot), plan.must_not_terms, segment,
               irs::kNoBoost, false, must_not_terms);
  for (const auto& term : must_not_terms) {
    if (term.meta.docs_count >= docs) {
      return irs::QueryBuilder::Empty();
    }
  }

  const auto must_not_filters = root.Filters(irs::Occur::MustNot);
  std::vector<irs::QueryBuilder::ptr> must_not_queries(must_not_filters.size());
  for (size_t i = 0; i != must_not_filters.size(); ++i) {
    auto query = irs::PrepareFilter(*must_not_filters[i], segment, child_ctx);
    if (query->Kind() == irs::QueryKind::All) {
      return irs::QueryBuilder::Empty();
    }
    if (!irs::QueryBuilder::IsEmpty(*query)) {
      must_not_queries[i] = std::move(query);
    }
  }

  struct CompStats {
    uint64_t leaves = 0;
    uint64_t postings = 0;
    double must_est = 0;
    double excluded_est = 0;
  };
  const auto all = static_cast<double>(docs);
  std::array<CompStats, ColumnCheckPlan::kMaxDuals> stats;
  const auto num_comps = plan.components.size();
  for (size_t c = 0; c != num_comps; ++c) {
    stats[c].must_est = all;
  }

  struct MustUnit {
    double estimate = 0;
    uint8_t comp = ColumnCheckPlan::kKeep;
  };
  std::vector<MustUnit> must_units;
  must_units.reserve(must_terms.size() + must_queries.size());

  const auto add_comp = [&](uint8_t comp, uint64_t leaves, uint64_t postings,
                            double est, bool must) {
    auto& s = stats[comp];
    s.leaves += leaves;
    s.postings += postings;
    if (must) {
      s.must_est = std::min(s.must_est, est);
    } else {
      s.excluded_est += est;
    }
  };
  for (const auto& term : must_terms) {
    const auto est = static_cast<double>(term.meta.docs_count);
    if (term.comp == ColumnCheckPlan::kKeep) {
      must_units.push_back({.estimate = est, .comp = ColumnCheckPlan::kKeep});
    } else {
      add_comp(term.comp, 1, term.meta.docs_count, est, true);
    }
  }
  for (size_t i = 0; i != must_queries.size(); ++i) {
    const auto& query = *must_queries[i];
    if (query.Kind() == irs::QueryKind::All) {
      continue;
    }
    const auto est = static_cast<double>(query.EstimateMatches());
    const auto comp = plan.must_filters[i];
    if (comp == ColumnCheckPlan::kKeep) {
      must_units.push_back({.estimate = est, .comp = ColumnCheckPlan::kKeep});
    } else {
      add_comp(comp, std::max<uint64_t>(query.Leaves(), 1), query.Postings(),
               est, true);
    }
  }
  for (const auto& term : must_not_terms) {
    if (term.comp != ColumnCheckPlan::kKeep) {
      add_comp(term.comp, 1, term.meta.docs_count,
               static_cast<double>(term.meta.docs_count), false);
    }
  }
  for (size_t i = 0; i != must_not_queries.size(); ++i) {
    if (must_not_queries[i] &&
        plan.must_not_filters[i] != ColumnCheckPlan::kKeep) {
      const auto& query = *must_not_queries[i];
      add_comp(plan.must_not_filters[i], std::max<uint64_t>(query.Leaves(), 1),
               query.Postings(), static_cast<double>(query.EstimateMatches()),
               false);
    }
  }

  for (size_t c = 0; c != num_comps; ++c) {
    if (plan.components[c].checkable && plan.components[c].has_must) {
      const double est =
        std::min(stats[c].must_est, std::max(0.0, all - stats[c].excluded_est));
      must_units.push_back({.estimate = est, .comp = static_cast<uint8_t>(c)});
    }
  }

  absl::c_sort(must_units, [](const MustUnit& l, const MustUnit& r) {
    return l.estimate < r.estimate;
  });

  uint64_t checked_comps = 0;
  double candidates = all;
  const auto check_comp = [&](uint8_t c, double selectivity) {
    const auto& comp = plan.components[c];
    const auto& s = stats[c];
    if (s.leaves <= 1 && !comp.has_deferred) {
      return false;
    }
    const auto leaves = std::max<uint64_t>(s.leaves, 1);
    if (ColumnCheckCost(candidates, selectivity, comp.has_deferred) <
        IndexClauseCost(candidates, leaves, s.postings, docs, split)) {
      irs::SetBit(checked_comps, c);
      return true;
    }
    return false;
  };
  for (size_t i = 0; i != must_units.size(); ++i) {
    const auto& unit = must_units[i];
    if (i != 0 && unit.comp != ColumnCheckPlan::kKeep &&
        check_comp(unit.comp, unit.estimate / all)) {
      continue;
    }
    candidates *= unit.estimate / all;
  }
  for (size_t c = 0; c != num_comps; ++c) {
    if (plan.components[c].checkable && !plan.components[c].has_must) {
      check_comp(static_cast<uint8_t>(c),
                 std::max(0.0, 1.0 - stats[c].excluded_est / all));
    }
  }

  irs::ForEachSetBit(checked_comps, [&](uint32_t c) {
    checked_duals |= plan.components[c].dual_mask;
  });

  const auto kept = [&](uint8_t comp) noexcept {
    return comp == ColumnCheckPlan::kKeep ||
           !irs::CheckBit(checked_comps, comp);
  };

  irs::BooleanBuilder out{segment,         ctx.memory,       0,
                          composite_boost, root.MergeType(), nullptr,
                          ctx.needs_terms};
  for (const auto& term : must_terms) {
    if (kept(term.comp)) {
      out.AddTerm(term.reader, term.meta, term.boost, irs::Occur::Must, {});
    }
  }
  for (size_t i = 0; i != must_queries.size(); ++i) {
    if (kept(plan.must_filters[i])) {
      out.Add(std::move(must_queries[i]), irs::Occur::Must);
    }
  }
  for (const auto& term : must_not_terms) {
    if (kept(term.comp)) {
      out.AddTerm(term.reader, term.meta, irs::kNoBoost, irs::Occur::MustNot,
                  {});
    }
  }
  for (size_t i = 0; i != must_not_queries.size(); ++i) {
    if (must_not_queries[i] && kept(plan.must_not_filters[i])) {
      out.Add(std::move(must_not_queries[i]), irs::Occur::MustNot);
    }
  }
  return out.Finish();
}

}  // namespace

void InitColumnChecks(ScanGlobalState& g) {
  const auto& bind = g.Bind();
  if (g.vector_scorer || g.dual_filters.empty() ||
      g.dual_filters.size() > ColumnCheckPlan::kMaxDuals ||
      !bind.ReadsRowsOnlySegments() || bind.score.text || bind.score.order ||
      bind.ts_dict.Active() || bind.offsets.Active() || !g.filter ||
      g.filter->type() != irs::Type<irs::BooleanFilter>::id()) {
    return;
  }
  const auto& root = irs::utils::downCast<irs::BooleanFilter>(*g.filter);
  if (root.MinShouldMatch() != 0 || root.Size(irs::Occur::Should) != 0) {
    return;
  }
  const auto must_terms = root.Terms(irs::Occur::Must);
  const auto must_filters = root.Filters(irs::Occur::Must);
  const auto must_not_terms = root.Terms(irs::Occur::MustNot);
  const auto must_not_filters = root.Filters(irs::Occur::MustNot);
  if (must_filters.empty() && must_not_filters.empty()) {
    return;
  }

  irs::containers::FlatHashMap<irs::field_id, uint32_t> col_idx;
  std::vector<uint32_t> parent;
  const auto find_root = [&](this auto& self, uint32_t x) -> uint32_t {
    return parent[x] == x ? x : parent[x] = self(parent[x]);
  };
  const auto unite = [&](uint32_t a, uint32_t b) {
    a = find_root(a);
    b = find_root(b);
    if (a != b) {
      parent[b] = a;
    }
  };
  const auto add_col = [&](irs::field_id col) {
    const auto [it, added] =
      col_idx.try_emplace(col, static_cast<uint32_t>(parent.size()));
    if (added) {
      parent.push_back(it->second);
    }
    return it->second;
  };

  for (const auto& dual : g.dual_filters) {
    const std::span<const irs::field_id> cols =
      dual.row_fields.empty() ? std::span{&dual.field, 1}
                              : std::span<const irs::field_id>{dual.row_fields};
    if (cols.empty() || !irs::field_limits::valid(cols.front())) {
      return;
    }
    const auto base = add_col(cols.front());
    for (size_t i = 1; i != cols.size(); ++i) {
      if (!irs::field_limits::valid(cols[i])) {
        return;
      }
      unite(base, add_col(cols[i]));
    }
  }

  std::vector<bool> banned(parent.size(), false);
  std::vector<irs::field_id> scratch;
  const auto ban_cols = [&](std::span<const irs::field_id> cols) {
    for (const auto col : cols) {
      if (const auto it = col_idx.find(col); it != col_idx.end()) {
        banned[it->second] = true;
      }
    }
  };
  if (const auto index_only = g.ClaimedIndexOnly()) {
    CollectColumns(*index_only, bind, scratch);
    ban_cols(scratch);
  }

  const auto link_filter = [&](const irs::Filter& filter) {
    scratch.clear();
    const bool ok = CollectColumns(filter, bind, scratch);
    const bool all_dual =
      ok && !scratch.empty() && absl::c_all_of(scratch, [&](irs::field_id c) {
        return col_idx.contains(c);
      });
    if (all_dual) {
      const auto base = col_idx.at(scratch.front());
      for (size_t i = 1; i != scratch.size(); ++i) {
        unite(base, col_idx.at(scratch[i]));
      }
    } else {
      ban_cols(scratch);
    }
  };
  for (const auto& filter : must_filters) {
    link_filter(*filter);
  }
  for (const auto& filter : must_not_filters) {
    link_filter(*filter);
  }

  std::vector<uint8_t> root_to_comp(parent.size(), ColumnCheckPlan::kKeep);
  uint8_t num_comps = 0;
  for (uint32_t i = 0; i != parent.size(); ++i) {
    const auto r = find_root(i);
    if (root_to_comp[r] == ColumnCheckPlan::kKeep) {
      if (num_comps == ColumnCheckPlan::kMaxDuals) {
        return;
      }
      root_to_comp[r] = num_comps++;
    }
  }

  std::vector<bool> comp_banned(num_comps, false);
  for (uint32_t i = 0; i != parent.size(); ++i) {
    if (banned[i]) {
      comp_banned[root_to_comp[find_root(i)]] = true;
    }
  }

  const auto comp_of = [&](irs::field_id col) -> uint8_t {
    const auto it = col_idx.find(col);
    if (it == col_idx.end()) {
      return ColumnCheckPlan::kKeep;
    }
    const auto c = root_to_comp[find_root(it->second)];
    return comp_banned[c] ? ColumnCheckPlan::kKeep : c;
  };

  ColumnCheckPlan plan;
  plan.components.resize(num_comps);
  for (size_t i = 0; i != g.dual_filters.size(); ++i) {
    const auto col = g.dual_filters[i].row_fields.empty()
                       ? g.dual_filters[i].field
                       : g.dual_filters[i].row_fields.front();
    const auto c = root_to_comp[find_root(col_idx.at(col))];
    irs::SetBit(plan.components[c].dual_mask, i);
  }

  std::vector<bool> comp_has_filter(num_comps, false);
  const auto filter_comp = [&](const irs::Filter& filter) -> uint8_t {
    scratch.clear();
    if (!CollectColumns(filter, bind, scratch) || scratch.empty()) {
      return ColumnCheckPlan::kKeep;
    }
    const auto c = comp_of(scratch.front());
    if (c == ColumnCheckPlan::kKeep ||
        !absl::c_all_of(scratch,
                        [&](irs::field_id col) { return comp_of(col) == c; })) {
      return ColumnCheckPlan::kKeep;
    }
    return c;
  };

  plan.must_terms.assign(must_terms.size(), ColumnCheckPlan::kKeep);
  for (size_t i = 0; i != must_terms.size(); ++i) {
    const auto c = comp_of(ColumnOfField(bind, must_terms[i].field));
    plan.must_terms[i] = c;
    if (c != ColumnCheckPlan::kKeep) {
      plan.components[c].has_must = true;
    }
  }
  plan.must_filters.assign(must_filters.size(), ColumnCheckPlan::kKeep);
  for (size_t i = 0; i != must_filters.size(); ++i) {
    const auto c = filter_comp(*must_filters[i]);
    plan.must_filters[i] = c;
    if (c != ColumnCheckPlan::kKeep) {
      plan.components[c].has_must = true;
      comp_has_filter[c] = true;
    }
  }
  plan.must_not_terms.assign(must_not_terms.size(), ColumnCheckPlan::kKeep);
  for (size_t i = 0; i != must_not_terms.size(); ++i) {
    plan.must_not_terms[i] =
      comp_of(ColumnOfField(bind, must_not_terms[i].field));
  }
  plan.must_not_filters.assign(must_not_filters.size(), ColumnCheckPlan::kKeep);
  for (size_t i = 0; i != must_not_filters.size(); ++i) {
    const auto c = filter_comp(*must_not_filters[i]);
    plan.must_not_filters[i] = c;
    if (c != ColumnCheckPlan::kKeep) {
      comp_has_filter[c] = true;
    }
  }

  size_t checkable_must = 0;
  size_t checkable_must_not = 0;
  for (size_t c = 0; c != num_comps; ++c) {
    auto& comp = plan.components[c];
    comp.checkable =
      !comp_banned[c] && comp_has_filter[c] && comp.dual_mask != 0;
    if (comp.checkable) {
      ++(comp.has_must ? checkable_must : checkable_must_not);
    }
  }
  if (checkable_must + checkable_must_not == 0) {
    return;
  }

  const auto keep_uncheckable = [&](std::vector<uint8_t>& ids) {
    for (auto& id : ids) {
      if (id != ColumnCheckPlan::kKeep && !plan.components[id].checkable) {
        id = ColumnCheckPlan::kKeep;
      }
    }
  };
  keep_uncheckable(plan.must_terms);
  keep_uncheckable(plan.must_filters);
  keep_uncheckable(plan.must_not_terms);
  keep_uncheckable(plan.must_not_filters);

  size_t must_units = checkable_must;
  for (const auto id : plan.must_terms) {
    must_units += id == ColumnCheckPlan::kKeep;
  }
  for (const auto id : plan.must_filters) {
    must_units += id == ColumnCheckPlan::kKeep;
  }
  if (must_units == 0 || (must_units == 1 && checkable_must_not == 0)) {
    return;
  }

  for (size_t i = 0; i != g.col_filters.size(); ++i) {
    if (!g.col_filters[i].row_gather) {
      continue;
    }
    const auto c = comp_of(ColumnOfField(bind, g.col_filters[i].field));
    if (c != ColumnCheckPlan::kKeep && plan.components[c].checkable) {
      plan.components[c].has_deferred = true;
      plan.deferred.push_back({.dual_mask = plan.components[c].dual_mask,
                               .col_filter = static_cast<uint32_t>(i)});
    }
  }

  g.column_checks = std::move(plan);
}

const irs::QueryBuilder& EnsureSegmentQuery(ScanGlobalState& g,
                                            ScanLocalState* l,
                                            uint32_t seg_idx) {
  g.segments[seg_idx].prepare.Call([&] {
    irs::PrepareCollector* collector = nullptr;
    if (g.collector) {
      SDB_ASSERT(l);
      if (l->thread_slot == std::numeric_limits<uint32_t>::max()) {
        l->thread_slot = g.thread_slots.fetch_add(1, std::memory_order_relaxed);
        SDB_ASSERT(l->thread_slot < g.collect_threads);
      }
      collector = g.collector->Get();
    }
    const auto& segment = g.reader[seg_idx];
    const auto parallel = irs::On(*g.client_context);
    const irs::PrepareContext ctx{
      .collector = collector,
      .thread = collector ? l->thread_slot : 0,
      .needs_terms = g.needs_terms,
      .profile = g.profile ? &g.profile->Query() : nullptr,
      .parallel = parallel};
    const auto index_only = g.ClaimedIndexOnly();
    const bool uses_column_forms = UsesColumnForms(g, segment);
    if (!uses_column_forms && g.column_checks.Active()) {
      const auto& root = irs::utils::downCast<irs::BooleanFilter>(*g.filter);
      const auto prepare = [&] {
        return PrepareWithColumnChecks(root, g.column_checks, segment, ctx,
                                       g.segments[seg_idx].split,
                                       g.segments[seg_idx].checked_duals);
      };
      auto query = ctx.profile ? ctx.profile->Record(root, prepare) : prepare();
      g.queries[seg_idx] = irs::WithDocsMask(std::move(query), segment, ctx);
      if (g.profile) {
        g.profile->AddCheckedDuals(g.segments[seg_idx].checked_duals);
      }
    } else {
      const auto& filter = !uses_column_forms ? *g.filter
                           : index_only       ? *index_only
                                              : MatchAllFilter();
      g.queries[seg_idx] = !g.vector_scorer
                             ? irs::PrepareMasked(filter, segment, ctx)
                             : irs::PrepareFilter(*g.filter, segment, ctx);
      if (g.profile && uses_column_forms && g.column_checks.Active()) {
        g.profile->AddCheckedDuals(AllDualsMask(g.dual_filters.size()));
      }
    }
    if (g.head_prefetch_min != 0) {
      irs::PrefetchPostingHeads(*g.queries[seg_idx], g.head_prefetch_min);
    }
  });
  return *g.queries[seg_idx];
}

bool RunPrepareStage(duckdb::TableFunctionInput& input, ScanGlobalState& g,
                     ScanLocalState& l) {
  if (!g.stats_stage) {
    return true;
  }
  if (!g.stats_barrier.Released()) {
    absl::Cleanup abandon = [&g] { g.stats_barrier.Abandon(); };
    for (;;) {
      const auto seg = g.prepare_next.fetch_add(1, std::memory_order_relaxed);
      if (seg >= g.total_segments) {
        break;
      }
      EnsureSegmentQuery(g, &l, seg);
      SDB_IF_FAILURE("scan_prepare_fails_last_segment") {
        if (seg + 1 == g.total_segments) {
          THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
        }
      }
      if (g.stats_barrier.Arrive()) {
        if (g.collector) {
          const auto start = g.profile ? duckdb::TimePoint::Now() : 0;
          g.collector->Finish();
          if (g.profile) {
            g.profile->AddStats(ElapsedTicks(start));
          }
          if (g.ScanExplain()) {
            g.filter->ExplainStats(g.collector->Get(), g.explain_stats);
          }
        }
        g.stats_barrier.Release(input);
      }
    }
    std::move(abandon).Cancel();
    if (g.stats_barrier.Park(input)) {
      return false;
    }
    g.stats_barrier.Wait();
  }
  return !g.stats_barrier.Failed();
}

}  // namespace sdb::connector
