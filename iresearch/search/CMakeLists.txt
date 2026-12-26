target_sources(
    iresearch
    PRIVATE
        count/make.cpp
        count/make_boolean.cpp
        count/make_boolean_negation.cpp
        count/make_constant.cpp
        count/make_disjoint.cpp
        count/make_subtract_conjunction.cpp
        count/make_subtract_disjunction.cpp
        count/make_term_counts.cpp
        detail/bitset_build.cpp
        detail/bitset_of.cpp
        detail/boolean_bitset.cpp
        detail/clause_rank.cpp
        detail/collectors.cpp
        detail/compiled_phrase.cpp
        detail/exclusion_of.cpp
        detail/pattern_cache.cpp
        detail/row_values.cpp
        detail/term_acceptor.cpp
        detail/term_budget.cpp
        detail/token_phrase.cpp
        docs/make.cpp
        docs/make_all.cpp
        docs/make_posting.cpp
        explain/describe.cpp
        explain/factors.cpp
        explain/names.cpp
        fill/make_all_docs.cpp
        fill/make_all_scored.cpp
        fill/make_posting.cpp
        fill/make_root.cpp
        filters/all_filter.cpp
        filters/automaton_filter.cpp
        filters/boolean_filter.cpp
        filters/boolean_rules.cpp
        filters/candidates_filter.cpp
        filters/deferral.cpp
        filters/filter.cpp
        filters/filter_optimizer.cpp
        filters/granular_range_filter.cpp
        filters/levenshtein_filter.cpp
        filters/levenshtein_prefix_rules.cpp
        filters/lowering_rules.cpp
        filters/ngram_similarity_filter.cpp
        filters/phrase_filter.cpp
        filters/prefix_filter.cpp
        filters/query_profile.cpp
        filters/range_filter.cpp
        filters/range_rules.cpp
        filters/regexp_filter.cpp
        filters/resolve_field.cpp
        filters/term_filter.cpp
        filters/wildcard_filter.cpp
        filters/wildcard_ngram_filter.cpp
        hits/make.cpp
        hits/make_all.cpp
        hits/make_boosted_posting.cpp
        hits/make_posting.cpp
        lead/make_all_docs.cpp
        lead/make_all_scored.cpp
        lead/make_posting.cpp
        probe/make_all_docs.cpp
        probe/make_all_scored.cpp
        probe/make_posting.cpp
        queries/boolean_query.cpp
        queries/docs_mask_query.cpp
        queries/multiterm_query.cpp
        queries/posting_heads.cpp
        queries/term_query.cpp
        scorers/bm25.cpp
        scorers/constant_score.cpp
        scorers/make_conjunction.cpp
        scorers/make_probe.cpp
        scorers/make_window.cpp
        scorers/root_window.cpp
        scorers/score_function.cpp
        top/make.cpp
        top/make_all.cpp
        top/make_posting.cpp
        top/make_pruned.cpp
        top/make_pruned_boolean.cpp
        top/make_pruned_posting.cpp
        top/make_pruned_req_opt.cpp
        top/make_token_phrase.cpp
        top/pruned_union.cpp
)

sdb_instantiation_axis(
    IRS_PLANS
    "count FAMILY=count::Family CTX=count::Context INCLUDE=iresearch/search/count/family.hpp"
    "docs FAMILY=docs::Family CTX=docs::Context INCLUDE=iresearch/search/docs/family.hpp"
    "fill_docs FAMILY=fill::Family CTX=utils::Empty INCLUDE=iresearch/search/fill/family.hpp"
    "fill_scored FAMILY=fill::Family CTX=fill::Family::ScoredContext INCLUDE=iresearch/search/fill/family.hpp"
    "hits FAMILY=hits::Family CTX=hits::Context INCLUDE=iresearch/search/hits/family.hpp"
    "lead_docs FAMILY=lead::Family CTX=utils::Empty INCLUDE=iresearch/search/lead/family.hpp"
    "lead_scored FAMILY=lead::Family CTX=ScoredCtx INCLUDE=iresearch/search/lead/family.hpp"
    "probe_docs FAMILY=probe::Family CTX=probe::Family::DocsContext INCLUDE=iresearch/search/probe/family.hpp PLANNER=iresearch/search/probe/boolean_planner.hpp"
    "probe_scored FAMILY=probe::Family CTX=probe::Family::ScoredContext INCLUDE=iresearch/search/probe/family.hpp PLANNER=iresearch/search/probe/boolean_planner.hpp"
    "top FAMILY=top::Family CTX=top::Context INCLUDE=iresearch/search/top/family.hpp"
)
set(irs_makers
    "count FAMILY=count::Family MAKER=DocsMaker INCLUDE=iresearch/search/count/family.hpp"
    "docs FAMILY=docs::Family MAKER=DocsMaker INCLUDE=iresearch/search/docs/family.hpp"
    "fill_docs FAMILY=fill::Family MAKER=DocsMaker INCLUDE=iresearch/search/fill/family.hpp"
    "fill_constant FAMILY=fill::Family MAKER=ConstantMaker INCLUDE=iresearch/search/fill/family.hpp"
    "fill_scored FAMILY=fill::Family MAKER=ScoredMaker INCLUDE=iresearch/search/fill/family.hpp"
    "hits_constant FAMILY=hits::Family MAKER=ConstantMaker INCLUDE=iresearch/search/hits/family.hpp"
    "hits_scored FAMILY=hits::Family MAKER=ScoredMaker INCLUDE=iresearch/search/hits/family.hpp"
    "lead_docs FAMILY=lead::Family MAKER=DocsMaker INCLUDE=iresearch/search/lead/family.hpp"
    "lead_constant FAMILY=lead::Family MAKER=ConstantMaker INCLUDE=iresearch/search/lead/family.hpp"
    "lead_scored FAMILY=lead::Family MAKER=ScoredMaker INCLUDE=iresearch/search/lead/family.hpp"
    "probe_docs FAMILY=probe::Family MAKER=DocsMaker INCLUDE=iresearch/search/probe/family.hpp"
    "probe_constant FAMILY=probe::Family MAKER=ConstantMaker INCLUDE=iresearch/search/probe/family.hpp"
    "probe_scored FAMILY=probe::Family MAKER=ScoredMaker INCLUDE=iresearch/search/probe/family.hpp"
    "top_constant FAMILY=top::Family MAKER=ConstantMaker INCLUDE=iresearch/search/top/family.hpp"
    "top_scored FAMILY=top::Family MAKER=ScoredMaker INCLUDE=iresearch/search/top/family.hpp"
)
sdb_instantiation_axis(IRS_MAKERS ${irs_makers})
sdb_instantiation_axis(
    IRS_PHRASE_MAKERS
    ${irs_makers}
    "top_pruned FAMILY=top::Family MAKER=PrunedMaker INCLUDE=iresearch/search/top/make_phrase_pruned.hpp"
)
set(irs_exclude_slices
    "plain PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Plain>"
    "bitsets PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Masked>,irs::Pin<irs::DocsMaskAxis,irs::MaskKind::Bitsets>"
    "arrays PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Masked>,irs::Pin<irs::DocsMaskAxis,irs::MaskKind::Arrays>"
    "runs PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Masked>,irs::Pin<irs::DocsMaskAxis,irs::MaskKind::Runs>"
    "mixed PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Masked>,irs::Pin<irs::DocsMaskAxis,irs::MaskKind::Mixed>"
    "bitset PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Masked>,irs::Pin<irs::DocsMaskAxis,irs::MaskKind::Bitset>"
    "array PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Masked>,irs::Pin<irs::DocsMaskAxis,irs::MaskKind::Array>"
    "run PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Masked>,irs::Pin<irs::DocsMaskAxis,irs::MaskKind::Run>"
)
set(irs_folded_slice
    "folded PIN=irs::Pin<irs::detail::ExcludeKindAxis,irs::detail::ExcludeKind::Folded>"
)
sdb_instantiation_axis(IRS_EXCLUDE_SLICES ${irs_exclude_slices})
sdb_instantiation_axis(IRS_FOLDED_SLICE ${irs_folded_slice})
sdb_instantiation_axis(
    IRS_ALL_EXCLUDE_SLICES
    ${irs_exclude_slices}
    ${irs_folded_slice}
)
sdb_instantiation_axis(
    IRS_INPUTS
    "mapped PIN=irs::Pin<irs::InputAxis,irs::InputKey::Mapped>"
    "stream PIN=irs::Pin<irs::InputAxis,irs::InputKey::Stream>"
)
set(irs_slice "irs::Pins<@EXCLUDE.PIN@,@INPUT.PIN@>")
set(irs_input_slice "irs::Pins<@INPUT.PIN@>")
sdb_instantiation_axis(
    IRS_SCORING
    "docs SCORING=detail::NoScoring"
    "scored SCORING=detail::TermScoring"
)
sdb_instantiation_axis(
    IRS_PHRASES
    "fixed QUERY=FixedPhraseQuery"
    "variadic QUERY=VariadicPhraseQuery"
)
sdb_instantiation_axis(
    IRS_PHRASE_MATCHES
    "plain MATCH=Plain"
    "intervals MATCH=Intervals"
    "slop MATCH=Slop"
    "open_gap MATCH=OpenGap"
)
sdb_instantiation_axis(IRS_NGRAM_MATCHES "all MATCH=All" "threshold MATCH=Threshold")
sdb_instantiation_axis(
    IRS_QUERY_BUILDERS
    "all TYPE=AllQuery MAKE=iresearch/search/detail/all_of.hpp"
    "approx TYPE=ApproxQuery MAKE=iresearch/search/detail/approx_of.hpp"
    "boolean TYPE=BooleanQuery MAKE=iresearch/search/detail/make_query.hpp HEADER=iresearch/search/queries/boolean_query.hpp"
    "ngram_similarity TYPE=NGramSimilarityQuery MAKE=iresearch/search/detail/ngram_of.hpp"
    "phrase TYPE=FixedPhraseQuery,PhraseQuery MAKE=iresearch/search/detail/phrase_of.hpp"
    "phrase_variadic TYPE=VariadicPhraseQuery,PhraseQuery MAKE=iresearch/search/detail/phrase_of.hpp"
    "term TYPE=TermQuery MAKE=iresearch/search/detail/make_term.hpp HEADER=iresearch/search/queries/term_query.hpp"
    "token_phrase TYPE=TokenPhraseQuery MAKE=iresearch/search/detail/token_phrase_of.hpp"
)

sdb_instantiation_axis(
    IRS_MASK_KINDS
    "bitsets KIND=irs::MaskKind::Bitsets"
    "arrays KIND=irs::MaskKind::Arrays"
    "runs KIND=irs::MaskKind::Runs"
    "mixed KIND=irs::MaskKind::Mixed"
    "bitset KIND=irs::MaskKind::Bitset"
    "array KIND=irs::MaskKind::Array"
    "run KIND=irs::MaskKind::Run"
)
sdb_instantiation_axis(
    IRS_MERGES
    "sum MERGE=irs::ScoreMergeType::Sum"
    "max MERGE=irs::ScoreMergeType::Max"
)
sdb_instantiation_axis(
    IRS_READERS
    "mapped READER=duckdb::MemoryReader"
    "stream READER=duckdb::InputFileReader"
)

sdb_instantiate(
    iresearch
    DIR search/leaves
    PREFIX docs_masks
    NAMESPACE irs
    INCLUDE iresearch/index/docs_mask/docs_mask.hpp
    CALL
        "template class DocsMaskBase<DocsMask<@KIND.KIND@>>;
template class docs_mask::Chunked<DocsMask<@KIND.KIND@>, @KIND.KIND@>;
template class DocsMask<@KIND.KIND@>;"
    EXPAND KIND=IRS_MASK_KINDS
)
sdb_instantiate(
    iresearch
    DIR search/leaves
    PREFIX postings
    NAMESPACE irs
    INCLUDE
        iresearch/formats/posting/block_index.hpp
        iresearch/search/detail/posting_count.hpp
        iresearch/search/detail/posting_fill.hpp
        iresearch/search/detail/posting_pos.hpp
        iresearch/search/detail/posting_probe.hpp
        iresearch/search/detail/posting_window_scored.hpp
        iresearch/search/fill/leaves.hpp
        iresearch/search/lead/posting_docs.hpp
        iresearch/search/lead/posting_scored.hpp
        iresearch/search/probe/posting_scored.hpp
    CALL
        "template void BlockCursor<@INPUT.READER@>::Load(const @INPUT.READER@&);
template void detail::PostingLeaf<@INPUT.READER@, detail::kPosShape>::ReadLeafDelta(doc_id_t);
template void detail::PostingLeaf<@INPUT.READER@, detail::kCursorShape>::ReadLeafDelta(doc_id_t);
template bool detail::PostingLeaf<@INPUT.READER@, detail::kCursorShape>::ReadToDelta(doc_id_t);
template void detail::PostingLeaf<@INPUT.READER@, detail::kCursorScoredShape>::ReadLeafDelta(doc_id_t);
template bool detail::PostingLeaf<@INPUT.READER@, detail::kCursorScoredShape>::ReadToDelta(doc_id_t);
template class detail::PostingCount<@INPUT.READER@>;
template class detail::PostingFill<@INPUT.READER@>;
template class fill::AndLeaves<detail::PostingFill<@INPUT.READER@>>;
template class detail::PostingLead<@INPUT.READER@>;
template class detail::PostingLeadScored<@INPUT.READER@>;
template class detail::PostingPos<@INPUT.READER@, false>;
template class detail::PostingPos<@INPUT.READER@, true>;
template class detail::PostingProbe<@INPUT.READER@>;
template class detail::PostingProbeScored<@INPUT.READER@>;"
    EXPAND INPUT=IRS_READERS
)
sdb_instantiate(
    iresearch
    DIR search/leaves
    PREFIX merges
    NAMESPACE irs
    INCLUDE
        iresearch/search/detail/posting_fill.hpp
        iresearch/search/detail/posting_window_scored.hpp
    CALL
        "template doc_id_t detail::PostingFill<@INPUT.READER@>::FillMerge<@MERGE.MERGE@>(doc_id_t, doc_id_t, uint64_t* IRS_RESTRICT, score_t* IRS_RESTRICT, score_t);
template class detail::PostingWindowScored<@INPUT.READER@, @MERGE.MERGE@, false>;
template class detail::PostingWindowScored<@INPUT.READER@, @MERGE.MERGE@, true>;"
    EXPAND INPUT=IRS_READERS MERGE=IRS_MERGES
)
sdb_instantiate(
    iresearch
    DIR search/leaves
    PREFIX pruned
    NAMESPACE irs
    INCLUDE
        iresearch/search/top/disjunction_leaves.hpp
        iresearch/search/top/posting_pruned_clause.hpp
        iresearch/search/top/posting_pruned_disj.hpp
        iresearch/search/top/posting_pruned_lead.hpp
    CALL
        "template void detail::PostingLeaf<@INPUT.READER@, top::kPrunedShape>::ReadLeafDelta(doc_id_t);
template class top::PrunedLeafBase<@INPUT.READER@, false>;
template class top::PrunedProbeBase<@INPUT.READER@>;
template class top::PostingPrunedClause<@INPUT.READER@>;
template class top::PostingPrunedDisj<@INPUT.READER@>;
template class top::PostingPrunedLead<@INPUT.READER@>;
template class top::DisjunctionLead<@INPUT.READER@>;"
    EXPAND INPUT=IRS_READERS
)
sdb_instantiate(
    iresearch
    DIR search/leaves
    PREFIX exclude_window
    NAMESPACE irs
    INCLUDE iresearch/search/detail/exclusion_of.hpp
    CALL
        "template class detail::BooleanWindowBase<detail::ExcludeWindow, utils::Empty, false, false>;
template fill::SetLeaves<fill::Erased>::SetLeaves(size_t, fill::TakeNodes&&);"
)
sdb_instantiate(
    iresearch
    DIR search/leaves
    PREFIX admit
    NAMESPACE irs::top
    INCLUDE iresearch/search/top/admit.hpp
    CALL "template class Admit<irs::detail::TableFilter*>;"
)

sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX boolean
    NAMESPACE irs::detail
    INCLUDE
        iresearch/search/detail/boolean_planner.hpp
        @PLAN.INCLUDE@
        @PLAN.PLANNER@
    CALL "template struct BooleanMaker<@PLAN.FAMILY@, @PLAN.CTX@>;"
    EXPAND PLAN=IRS_PLANS
)
set(irs_required_call
    "template struct RequiredMaker<@PLAN.FAMILY@, @PLAN.CTX@, ${irs_input_slice}>;"
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX required
    NAMESPACE irs::detail::builder
    INCLUDE iresearch/search/detail/boolean_required.hpp @PLAN.INCLUDE@
    CALL "${irs_required_call}"
    AXES PLAN=IRS_PLANS INPUT=IRS_INPUTS
    SKIP count docs fill_docs lead_docs probe_docs probe_scored
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX required
    NAMESPACE irs::detail::builder
    INCLUDE iresearch/search/detail/boolean_required.hpp @PLAN.INCLUDE@
    CALL "${irs_required_call}"
    AXES PLAN=IRS_PLANS
    EXPAND INPUT=IRS_INPUTS
    SKIP fill_scored hits lead_scored top probe_docs probe_scored
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX exclusion
    NAMESPACE irs::detail::builder
    INCLUDE
        iresearch/search/detail/boolean_exclusion.hpp
        @PLAN.INCLUDE@
    CALL
        "template struct ExclusionMaker<@PLAN.FAMILY@, @PLAN.CTX@, ${irs_slice}>;"
    AXES PLAN=IRS_PLANS EXCLUDE=IRS_EXCLUDE_SLICES
    EXPAND INPUT=IRS_INPUTS
    SKIP probe_docs probe_scored
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX exclusion_folded
    NAMESPACE irs::detail::builder
    INCLUDE
        iresearch/search/detail/boolean_exclusion.hpp
        @PLAN.INCLUDE@
    CALL
        "template struct ExclusionMaker<@PLAN.FAMILY@, @PLAN.CTX@, ${irs_slice}>;"
    AXES INPUT=IRS_INPUTS
    EXPAND PLAN=IRS_PLANS EXCLUDE=IRS_FOLDED_SLICE
    SKIP probe_docs probe_scored
)
set(irs_exclusion_window_call
    "template struct ExclusionWindowMaker<@PLAN.FAMILY@, @PLAN.CTX@, ${irs_slice}>;"
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX exclusion_window
    NAMESPACE irs::detail::builder
    INCLUDE iresearch/search/detail/boolean_exclusion_window.hpp @PLAN.INCLUDE@
    CALL "${irs_exclusion_window_call}"
    AXES PLAN=IRS_PLANS EXCLUDE=IRS_EXCLUDE_SLICES INPUT=IRS_INPUTS
    SKIP count docs fill_docs fill_scored lead_docs lead_scored probe_docs
         probe_scored
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX exclusion_window
    NAMESPACE irs::detail::builder
    INCLUDE iresearch/search/detail/boolean_exclusion_window.hpp @PLAN.INCLUDE@
    CALL "${irs_exclusion_window_call}"
    AXES PLAN=IRS_PLANS EXCLUDE=IRS_EXCLUDE_SLICES
    EXPAND INPUT=IRS_INPUTS
    SKIP fill_scored hits lead_scored top probe_docs probe_scored
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX exclusion_window_folded
    NAMESPACE irs::detail::builder
    INCLUDE iresearch/search/detail/boolean_exclusion_window.hpp @PLAN.INCLUDE@
    CALL "${irs_exclusion_window_call}"
    AXES INPUT=IRS_INPUTS
    EXPAND PLAN=IRS_PLANS EXCLUDE=IRS_FOLDED_SLICE
    SKIP fill_scored lead_scored probe_docs probe_scored
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX negation
    NAMESPACE irs::detail::builder
    INCLUDE
        iresearch/search/detail/boolean_negation.hpp
        @PLAN.INCLUDE@
    CALL "template struct NegationMaker<@PLAN.FAMILY@, @PLAN.CTX@>;"
    EXPAND PLAN=IRS_PLANS
    SKIP count fill_scored hits lead_scored probe_docs probe_scored top
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX negation_scored
    NAMESPACE irs::detail::builder
    INCLUDE
        iresearch/search/detail/boolean_negation.hpp
        @PLAN.INCLUDE@
    CALL "template struct ScoredNegationMaker<@PLAN.FAMILY@, @PLAN.CTX@>;"
    EXPAND PLAN=IRS_PLANS
    SKIP count docs fill_docs fill_scored lead_docs lead_scored probe_docs
         probe_scored
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX probe_exclusion
    NAMESPACE irs::probe
    INCLUDE iresearch/search/probe/boolean_exclusion.hpp
    CALL "template struct ExclusionMaker<@SCORING.SCORING@, ${irs_slice}>;"
    AXES SCORING=IRS_SCORING EXCLUDE=IRS_EXCLUDE_SLICES
    EXPAND INPUT=IRS_INPUTS
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX probe_exclusion_folded
    NAMESPACE irs::probe
    INCLUDE iresearch/search/probe/boolean_exclusion.hpp
    CALL "template struct ExclusionMaker<@SCORING.SCORING@, ${irs_slice}>;"
    EXPAND
        SCORING=IRS_SCORING
        EXCLUDE=IRS_FOLDED_SLICE
        INPUT=IRS_INPUTS
)
sdb_instantiate(
    iresearch
    DIR search/boolean
    PREFIX probe_optional
    NAMESPACE irs::probe
    INCLUDE iresearch/search/probe/boolean_optional.hpp
    CALL "template struct OptionalMaker<@SCORING.SCORING@>;"
    EXPAND SCORING=IRS_SCORING
)
sdb_instantiate(
    iresearch
    DIR search/top
    PREFIX pruned_conjunction
    NAMESPACE irs::top
    INCLUDE iresearch/search/top/make_pruned_conjunction.hpp
    CALL "template struct PrunedConjunctionMaker<${irs_slice}>;"
    AXES EXCLUDE=IRS_ALL_EXCLUDE_SLICES INPUT=IRS_INPUTS
)
sdb_instantiate(
    iresearch
    DIR search/top
    PREFIX pruned_conjunction_nested
    NAMESPACE irs::top
    INCLUDE iresearch/search/top/make_pruned_conjunction_nested.hpp
    CALL "template struct NestedPrunedConjunctionMaker<${irs_slice}>;"
    AXES EXCLUDE=IRS_ALL_EXCLUDE_SLICES INPUT=IRS_INPUTS
)
sdb_instantiate(
    iresearch
    DIR search/top
    PREFIX pruned_disjunction
    NAMESPACE irs::top
    INCLUDE iresearch/search/top/make_pruned_disjunction.hpp
    CALL "template struct PrunedDisjunctionMaker<${irs_slice}>;"
    AXES EXCLUDE=IRS_ALL_EXCLUDE_SLICES INPUT=IRS_INPUTS
)
sdb_instantiate(
    iresearch
    DIR search/top
    PREFIX pruned_union
    NAMESPACE irs::top
    INCLUDE iresearch/search/top/make_pruned_disjunction.hpp
    CALL "template struct PrunedUnionMaker<irs::Pins<@EXCLUDE.PIN@>>;"
    AXES EXCLUDE=IRS_ALL_EXCLUDE_SLICES
)
sdb_instantiate(
    iresearch
    DIR search/phrase
    NAMESPACE irs::detail
    INCLUDE
        iresearch/search/detail/make_impl.hpp
        iresearch/search/detail/phrase_of.hpp
        @MAKER.INCLUDE@
    CALL
        "template struct @MAKER.MAKER@<@MAKER.FAMILY@, PhraseKind<PhraseMatch::@MATCH.MATCH@>, @PHRASE.QUERY@>;"
    AXES PHRASE=IRS_PHRASES MATCH=IRS_PHRASE_MATCHES
    EXPAND MAKER=IRS_PHRASE_MAKERS
)
sdb_instantiate(
    iresearch
    DIR search/ngram
    NAMESPACE irs::detail
    INCLUDE
        iresearch/search/detail/make_impl.hpp
        iresearch/search/detail/ngram_of.hpp
        @MAKER.INCLUDE@
    CALL
        "template struct @MAKER.MAKER@<@MAKER.FAMILY@, NGramKind<NGramMatch::@MATCH.MATCH@>, NGramSimilarityQuery>;"
    AXES MATCH=IRS_NGRAM_MATCHES
    EXPAND MAKER=IRS_MAKERS
)
sdb_instantiate(
    iresearch
    DIR search/token_phrase
    PREFIX token_phrase
    NAMESPACE irs::detail
    INCLUDE
        iresearch/search/detail/make_impl.hpp
        iresearch/search/detail/token_phrase_of.hpp
        @MAKER.INCLUDE@
    CALL
        "template struct @MAKER.MAKER@<@MAKER.FAMILY@, TokenPhraseKind, TokenPhraseQuery>;"
    EXPAND MAKER=IRS_MAKERS
)
sdb_instantiate(
    iresearch
    DIR search/wildcard_ngram
    PREFIX wildcard_ngram
    NAMESPACE irs::detail
    INCLUDE
        iresearch/search/detail/make_impl.hpp
        iresearch/search/detail/wildcard_ngram_of.hpp
        @MAKER.INCLUDE@
    CALL
        "template struct @MAKER.MAKER@<@MAKER.FAMILY@, WildcardNGramKind, WildcardNGramQuery>;"
    EXPAND MAKER=IRS_MAKERS
)
sdb_instantiate(
    iresearch
    DIR search/query
    PREFIX builders
    NAMESPACE irs
    INCLUDE
        iresearch/search/queries/query_builder_plans.hpp
        @QUERY.MAKE@
        @QUERY.HEADER@
    CALL "template class QueryBuilderImpl<@QUERY.TYPE@>;"
    EXPAND QUERY=IRS_QUERY_BUILDERS
)
sdb_instantiate(
    iresearch
    DIR search/query
    PREFIX multi_term
    NAMESPACE irs
    INCLUDE
        iresearch/search/queries/query_builder_plans.hpp
        iresearch/search/detail/make_term.hpp
        iresearch/search/queries/multiterm_query.hpp
    CALL "template class QueryBuilderImpl<MultiTermQuery>;"
)
sdb_instantiate(
    iresearch
    DIR search/query
    PREFIX wildcard_ngram
    NAMESPACE irs
    INCLUDE
        iresearch/search/queries/query_builder_plans.hpp
        iresearch/search/detail/wildcard_ngram_of.hpp
    CALL "template class QueryBuilderImpl<WildcardNGramQuery>;"
)

if(IRESEARCH_BENCH)
    return()
endif()

target_sources(
    iresearch
    PRIVATE
        ann/make.cpp
        ann/make_exact.cpp
        ann/make_hnsw.cpp
        ann/make_ivf.cpp
        count/make_exact.cpp
        count/make_hnsw.cpp
        docs/make_exact.cpp
        docs/make_hnsw.cpp
        explain/plan.cpp
        filters/geo_filter.cpp
        filters/nested_filter.cpp
        filters/shingle_phrase.cpp
        filters/vector_exact_filter.cpp
        filters/vector_radius_filter.cpp
        filters/vector_similarity_filter.cpp
        hits/make_exact.cpp
        hits/make_hnsw.cpp
        hits/make_ivf.cpp
        lead/make_hnsw.cpp
        lead/make_ivf.cpp
        offsets/make.cpp
        offsets/make_posting.cpp
        queries/hnsw_query.cpp
        queries/nested_query.cpp
        queries/vector_similarity_query.cpp
        scorers/dfi.cpp
        scorers/idf.cpp
        scorers/indri_dirichlet.cpp
        scorers/lm_dirichlet.cpp
        scorers/lm_jelinek_mercer.cpp
        scorers/lm_similarity.cpp
        scorers/raw_boost.cpp
        scorers/raw_dl.cpp
        scorers/raw_tf.cpp
        scorers/tfidf.cpp
        scorers/vector_similarity_scorer.cpp
)

sdb_instantiation_axis(
    IRS_GEO_ACCEPTORS
    "contains ACCEPTOR=GeoContainsAcceptor"
    "intersects ACCEPTOR=GeoIntersectsAcceptor"
    "is_contained ACCEPTOR=GeoIsContainedAcceptor"
)
sdb_instantiation_axis(
    IRS_GEO_PARSERS
    "json PARSER=SourceJsonParser"
    "wkb PARSER=SourceWkbParser"
    "point PARSER=SourcePointParser"
    "s2_shape PARSER=S2ShapeParser"
    "s2_point PARSER=S2PointParser"
)
sdb_instantiation_axis(
    IRS_GEO_DISTANCE_ACCEPTORS
    "exclusive ACCEPTOR=GeoDistanceAcceptor<false>"
    "inclusive ACCEPTOR=GeoDistanceAcceptor<true>"
    "range_open ACCEPTOR=GeoDistanceRangeAcceptor<false,false>"
    "range_max_inclusive ACCEPTOR=GeoDistanceRangeAcceptor<false,true>"
    "range_min_inclusive ACCEPTOR=GeoDistanceRangeAcceptor<true,false>"
    "range_closed ACCEPTOR=GeoDistanceRangeAcceptor<true,true>"
)
sdb_instantiation_axis(
    IRS_FULL_QUERY_BUILDERS
    "exact_vector TYPE=ExactVectorQuery MAKE=iresearch/search/detail/make_query.hpp HEADER=iresearch/search/queries/vector_exact_query.hpp"
    "hnsw TYPE=HnswQuery MAKE=iresearch/search/detail/make_query.hpp HEADER=iresearch/search/queries/hnsw_query.hpp"
    "knn_vector TYPE=KnnVectorQuery MAKE=iresearch/search/detail/make_query.hpp HEADER=iresearch/search/queries/vector_similarity_query.hpp"
    "nested TYPE=ByNestedQuery MAKE=iresearch/search/detail/nested_of.hpp"
    "range_vector TYPE=RangeVectorQuery MAKE=iresearch/search/detail/vector_of.hpp"
)

sdb_instantiate(
    iresearch
    DIR search/geo
    NAMESPACE irs::detail
    INCLUDE
        iresearch/search/detail/geo_of.hpp
        iresearch/search/detail/geo_parsers.hpp
        iresearch/search/filters/geo_filter.hpp
        iresearch/search/queries/geo_query.hpp
        iresearch/search/detail/make_impl.hpp
        @MAKER.INCLUDE@
    CALL
        "template struct @MAKER.MAKER@<@MAKER.FAMILY@, GeoKind, GeoQuery<@PARSER.PARSER@, @ACCEPTOR.ACCEPTOR@>>;"
    AXES ACCEPTOR=IRS_GEO_ACCEPTORS
    EXPAND PARSER=IRS_GEO_PARSERS MAKER=IRS_MAKERS
)
sdb_instantiate(
    iresearch
    DIR search/geo
    PREFIX distance
    NAMESPACE irs::detail
    INCLUDE
        iresearch/search/detail/geo_of.hpp
        iresearch/search/detail/geo_parsers.hpp
        iresearch/search/filters/geo_filter.hpp
        iresearch/search/queries/geo_query.hpp
        iresearch/search/detail/make_impl.hpp
        @MAKER.INCLUDE@
    CALL
        "template struct @MAKER.MAKER@<@MAKER.FAMILY@, GeoKind, GeoQuery<@PARSER.PARSER@, @ACCEPTOR.ACCEPTOR@>>;"
    AXES ACCEPTOR=IRS_GEO_DISTANCE_ACCEPTORS
    EXPAND PARSER=IRS_GEO_PARSERS MAKER=IRS_MAKERS
)
sdb_instantiate(
    iresearch
    DIR search/query
    NAMESPACE irs
    INCLUDE
        iresearch/search/queries/query_builder_plans.hpp
        @QUERY.MAKE@
        @QUERY.HEADER@
    CALL "template class QueryBuilderImpl<@QUERY.TYPE@>;"
    AXES QUERY=IRS_FULL_QUERY_BUILDERS
)
sdb_instantiate(
    iresearch
    DIR search/offsets
    PREFIX phrase
    NAMESPACE irs::offsets
    INCLUDE iresearch/search/offsets/make_impl.hpp
    CALL
        "template struct PhraseMaker<detail::PhraseMatch::@MATCH.MATCH@, @PHRASE.QUERY@>;"
    AXES PHRASE=IRS_PHRASES MATCH=IRS_PHRASE_MATCHES
)
sdb_instantiate(
    iresearch
    DIR search/offsets
    PREFIX ngram
    NAMESPACE irs::offsets
    INCLUDE iresearch/search/offsets/make_impl.hpp
    CALL "template struct NGramMaker<detail::NGramMatch::@MATCH.MATCH@>;"
    AXES MATCH=IRS_NGRAM_MATCHES
)
