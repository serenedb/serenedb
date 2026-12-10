/*
 * Copyright owned by the Transaction Processing Performance Council.
 *
 * A copy of the license is included under extension/tpch/dbgen/LICENSE
 * in this repository.
 *
 * You may not use this file except in compliance with the License.
 *
 * THE TPC SOFTWARE IS AVAILABLE WITHOUT CHARGE FROM TPC.
 */
#include "iresearch/tpch/dbgen/dbgen_gunk.hpp"

#include "iresearch/tpch/dbgen/dss.h"
#include "iresearch/tpch/dbgen/dsstypes.h"

void load_dists(long textBufferSize, DBGenContext *ctx) {
	auto &dists = *ctx->dists;
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "p_cntr", &dists.p_cntr_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "colors", &dists.colors);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "p_types", &dists.p_types_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "nations", &dists.nations);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "regions", &dists.regions);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "o_oprio", &dists.o_priority_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "instruct", &dists.l_instruct_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "smode", &dists.l_smode_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "category", &dists.l_category_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "rflag", &dists.l_rflag_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "msegmnt", &dists.c_mseg_set);

	/* load the distributions that contain text generation */
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "nouns", &dists.nouns);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "verbs", &dists.verbs);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "adjectives", &dists.adjectives);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "adverbs", &dists.adverbs);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "auxillaries", &dists.auxillaries);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "terminators", &dists.terminators);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "articles", &dists.articles);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "prepositions", &dists.prepositions);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "grammar", &dists.grammar);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "np", &dists.np);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "vp", &dists.vp);

	/* populate the text buffer used to generate random text */
	init_text_pool(textBufferSize, ctx);
}

static void cleanup_dist(distribution *target) {
	if (!target) {
		return;
	}
	if (target->list) {
		for (int i = 0; i < target->count; i++) {
			if (target->list[i].text) {
				free(target->list[i].text);
			}
		}
		free(target->list);
	}
}

DBGenDistributions::~DBGenDistributions() {
	cleanup_dist(&p_cntr_set);
	cleanup_dist(&colors);
	cleanup_dist(&p_types_set);
	cleanup_dist(&nations);
	cleanup_dist(&regions);
	cleanup_dist(&o_priority_set);
	cleanup_dist(&l_instruct_set);
	cleanup_dist(&l_smode_set);
	cleanup_dist(&l_category_set);
	cleanup_dist(&l_rflag_set);
	cleanup_dist(&c_mseg_set);
	cleanup_dist(&nouns);
	cleanup_dist(&verbs);
	cleanup_dist(&adjectives);
	cleanup_dist(&adverbs);
	cleanup_dist(&auxillaries);
	cleanup_dist(&terminators);
	cleanup_dist(&articles);
	cleanup_dist(&prepositions);
	cleanup_dist(&grammar);
	cleanup_dist(&np);
	cleanup_dist(&vp);
}
