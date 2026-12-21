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
#include "dbgen/dbgen_gunk.hpp"

#include "dbgen/dss.h"
#include "dbgen/dsstypes.h"

static bool read_dists(long textBufferSize, DBGenContext *ctx) {
	read_dist("p_cntr", &p_cntr_set);
	read_dist("colors", &colors);
	read_dist("p_types", &p_types_set);
	read_dist("nations", &nations);
	read_dist("regions", &regions);
	read_dist("o_oprio", &o_priority_set);
	read_dist("instruct", &l_instruct_set);
	read_dist("smode", &l_smode_set);
	read_dist("category", &l_category_set);
	read_dist("rflag", &l_rflag_set);
	read_dist("msegmnt", &c_mseg_set);

	/* load the distributions that contain text generation */
	read_dist("nouns", &nouns);
	read_dist("verbs", &verbs);
	read_dist("adjectives", &adjectives);
	read_dist("adverbs", &adverbs);
	read_dist("auxillaries", &auxillaries);
	read_dist("terminators", &terminators);
	read_dist("articles", &articles);
	read_dist("prepositions", &prepositions);
	read_dist("grammar", &grammar);
	read_dist("np", &np);
	read_dist("vp", &vp);

	/* index the words the text pool is generated from */
	init_text_pool(textBufferSize, ctx);
	return true;
}

void load_dists(long textBufferSize, DBGenContext *ctx) {
	[[maybe_unused]] static const bool loaded = read_dists(textBufferSize, ctx);
}
