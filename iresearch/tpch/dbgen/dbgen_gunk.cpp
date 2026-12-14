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

static bool read_dists(long textBufferSize, DBGenContext *ctx) {
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "p_cntr", &p_cntr_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "colors", &colors);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "p_types", &p_types_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "nations", &nations);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "regions", &regions);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "o_oprio", &o_priority_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "instruct", &l_instruct_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "smode", &l_smode_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "category", &l_category_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "rflag", &l_rflag_set);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "msegmnt", &c_mseg_set);

	/* load the distributions that contain text generation */
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "nouns", &nouns);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "verbs", &verbs);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "adjectives", &adjectives);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "adverbs", &adverbs);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "auxillaries", &auxillaries);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "terminators", &terminators);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "articles", &articles);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "prepositions", &prepositions);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "grammar", &grammar);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "np", &np);
	read_dist(tpch_env_config(DIST_TAG, DIST_DFLT), "vp", &vp);

	/* index the words the text pool is generated from */
	init_text_pool(textBufferSize, ctx);
	return true;
}

void load_dists(long textBufferSize, DBGenContext *ctx) {
	[[maybe_unused]] static const bool loaded = read_dists(textBufferSize, ctx);
}
