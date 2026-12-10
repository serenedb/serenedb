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
/*
 * text.c --- pseaudo text generator for use in DBGEN 2.0
 *
 * Defined Routines:
 *		dbg_text() -- select and translate a sentance form
 */

#ifdef TEXT_TEST
#define DECLARER
#endif /* TEST */

#include "iresearch/tpch/dbgen/config.h"

#include <stdlib.h>
#ifndef _WIN32
 /* Change for Windows NT */
#include <unistd.h>
#endif /* _WIN32 */
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <math.h>
#include <signal.h>
#include <stdio.h> /* */
#include <string.h>
#ifdef HP
#include <strings.h>
#endif
#if (defined(WIN32) && !defined(_POSIX_))
#include <process.h>
#pragma warning(disable : 4201)
#pragma warning(disable : 4214)
#pragma warning(disable : 4514)
#define WIN32_LEAN_AND_MEAN
#define NOATOM
#define NOGDICAPMASKS
#define NOMETAFILE
#define NOMINMAX
#define NOMSG
#define NOOPENFILE
#define NORASTEROPS
#define NOSCROLL
#define NOSOUND
#define NOSYSMETRICS
#define NOTEXTMETRIC
#define NOWH
#define NOCOMM
#define NOKANJI
#define NOMCX
#include <windows.h>
#pragma warning(default : 4201)
#pragma warning(default : 4214)
#endif

#include "iresearch/tpch/dbgen/dss.h"
#include "iresearch/tpch/dbgen/dsstypes.h"
#include "iresearch/tpch/dbgen/text_pool_checkpoints.h"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/storage/storage_info.hpp"

#include <atomic>
#include <thread>

using duckdb::idx_t;
using duckdb::InternalException;
using duckdb::MinValue;

static char *gen_text(char *dest, seed_t *seed, const distribution *s) {
	long i = 0;
	DSS_HUGE j;

	RANDOM(j, 1, s->list[s->count - 1].weight, seed);
	while (s->list[i].weight < j)
		i++;
	char *src = s->list[i].text;
	int ind = 0;
	while (src[ind]) {
		dest[ind] = src[ind];
		ind++;
	}
	dest[ind] = ' ';
	return dest + ind + 1;
}

#define NOUN_MAX_WEIGHT 340
#define ADJECTIVES_MAX_WEIGHT 289
#define ADVERBS_MAX_WEIGHT 262
#define AUXILLARIES_MAX_WEIGHT 18
#define VERBS_MAX_WEIGHT 174
#define PREPOSITIONS_MAX_WEIGHT 456

/*
 * The text pool is 300MiB of pseudo-text in one contiguous arena, split into chunks that are generated in
 * place on first use. Every chunk starts from a precomputed checkpoint (sentence offset + RNG state), so
 * chunks are independent of each other and can be generated in parallel by the dbgen worker threads.
 * Untouched chunks cost no physical memory.
 */
static_assert(TEXT_POOL_SIZE == ((long)TEXT_POOL_CHUNK_COUNT << TEXT_POOL_CHUNK_SHIFT),
              "text pool checkpoints do not match TEXT_POOL_SIZE");
static_assert((idx_t(1) << TEXT_POOL_CHUNK_SHIFT) == DEFAULT_BLOCK_ALLOC_SIZE,
              "a text pool chunk is sized like a memory block");

enum class TextPoolChunkState : uint8_t { EMPTY = 0, GENERATING = 1, READY = 2 };

struct DBGenTextPool {
	explicit DBGenTextPool(const DBGenDistributions &dists) : dists(dists) {
	}

	const DBGenDistributions &dists;
	char *noun_index[NOUN_MAX_WEIGHT + 1];
	char *adjectives_index[ADJECTIVES_MAX_WEIGHT + 1];
	char *adverbs_index[ADVERBS_MAX_WEIGHT + 1];
	char *auxillaries_index[AUXILLARIES_MAX_WEIGHT + 1];
	char *verbs_index[VERBS_MAX_WEIGHT + 1];
	char *prepositions_index[PREPOSITIONS_MAX_WEIGHT + 1];
	duckdb::unsafe_unique_array<char> text;
	std::atomic<TextPoolChunkState> chunk_state[TEXT_POOL_CHUNK_COUNT];
};

// generate a lookup table for weight -> str
static void gen_index(char **index, const distribution *s) {
	for (size_t w = 0; w <= s->list[s->count - 1].weight; w++) {
		long i = 0;
		while (s->list[i].weight < w)
			i++;
		index[w] = s->list[i].text;
	}
}

static char *gen_text_index(char *dest, seed_t *seed, char *const *index, const distribution *s) {
	DSS_HUGE j;

	RANDOM(j, 1, s->list[s->count - 1].weight, seed);
	char *src = index[j];
	int ind = 0;
	while (src[ind]) {
		dest[ind] = src[ind];
		ind++;
	}
	dest[ind] = ' ';
	return dest + ind + 1;
}

static char *gen_vp(char *dest, seed_t *seed, const DBGenTextPool &pool) {
	auto &d = pool.dists;
	DSS_HUGE j;
	RANDOM(j, 1, d.vp.list[d.vp.count - 1].weight, seed);
	int index = 0;
	index += d.vp.list[0].weight < j;
	index += d.vp.list[1].weight < j;
	index += d.vp.list[2].weight < j;

	if (index == 0) {
		dest = gen_text_index(dest, seed, pool.verbs_index, &d.verbs);
	} else if (index == 1) {
		dest = gen_text_index(dest, seed, pool.auxillaries_index, &d.auxillaries);
		dest = gen_text_index(dest, seed, pool.verbs_index, &d.verbs);
	} else if (index == 2) {
		dest = gen_text_index(dest, seed, pool.verbs_index, &d.verbs);
		dest = gen_text_index(dest, seed, pool.adverbs_index, &d.adverbs);
	} else {
		dest = gen_text_index(dest, seed, pool.auxillaries_index, &d.auxillaries);
		dest = gen_text_index(dest, seed, pool.verbs_index, &d.verbs);
		dest = gen_text_index(dest, seed, pool.adverbs_index, &d.adverbs);
	}
	return dest;
}

static char *gen_np(char *dest, seed_t *seed, const DBGenTextPool &pool) {
	auto &d = pool.dists;
	DSS_HUGE j;
	RANDOM(j, 1, d.np.list[d.np.count - 1].weight, seed);
	int index = 0;
	index += d.np.list[0].weight < j;
	index += d.np.list[1].weight < j;
	index += d.np.list[2].weight < j;

	if (index == 0) {
		dest = gen_text_index(dest, seed, pool.noun_index, &d.nouns);
	} else if (index == 1) {
		dest = gen_text_index(dest, seed, pool.adjectives_index, &d.adjectives);
		dest = gen_text_index(dest, seed, pool.noun_index, &d.nouns);
	} else if (index == 2) {
		dest = gen_text_index(dest, seed, pool.adjectives_index, &d.adjectives);
		dest[-1] = ',';
		*(dest++) = ' ';
		dest = gen_text_index(dest, seed, pool.adjectives_index, &d.adjectives);
		dest = gen_text_index(dest, seed, pool.noun_index, &d.nouns);
	} else {
		dest = gen_text_index(dest, seed, pool.adverbs_index, &d.adverbs);
		dest = gen_text_index(dest, seed, pool.adjectives_index, &d.adjectives);
		dest = gen_text_index(dest, seed, pool.noun_index, &d.nouns);
	}
	return dest;
}

static char *gen_preposition(char *dest, seed_t *seed, const DBGenTextPool &pool) {
	dest = gen_text_index(dest, seed, pool.prepositions_index, &pool.dists.prepositions);
	*(dest++) = 't';
	*(dest++) = 'h';
	*(dest++) = 'e';
	*(dest++) = ' ';
	return gen_np(dest, seed, pool);
}

static char *gen_terminator(char *dest, seed_t *seed, const DBGenTextPool &pool) {
	dest = gen_text(--dest, seed, &pool.dists.terminators);
	return dest - 1;
}

static char *gen_sentence(char *dest, seed_t *seed, const DBGenTextPool &pool) {
	auto &grammar = pool.dists.grammar;
	const char *cptr;
	int i;

	DSS_HUGE j;
	RANDOM(j, 1, grammar.list[grammar.count - 1].weight, seed);
	int index = 0;
	index += grammar.list[0].weight < j;
	index += grammar.list[1].weight < j;
	index += grammar.list[2].weight < j;
	index += grammar.list[3].weight < j;
	cptr = grammar.list[index].text;

	if (index == 0) {
		dest = gen_np(dest, seed, pool);
		dest = gen_vp(dest, seed, pool);
		dest = gen_terminator(dest, seed, pool);
	} else if (index == 1) {
		dest = gen_np(dest, seed, pool);
		dest = gen_vp(dest, seed, pool);
		dest = gen_preposition(dest, seed, pool);
		dest = gen_terminator(dest, seed, pool);
	} else if (index == 2) {
		dest = gen_np(dest, seed, pool);
		dest = gen_vp(dest, seed, pool);
		dest = gen_np(dest, seed, pool);
		dest = gen_terminator(dest, seed, pool);
	} else if (index == 3) {
		dest = gen_np(dest, seed, pool);
		dest = gen_preposition(dest, seed, pool);
		dest = gen_vp(dest, seed, pool);
		dest = gen_np(dest, seed, pool);
		dest = gen_terminator(dest, seed, pool);
	} else {
		dest = gen_np(dest, seed, pool);
		dest = gen_preposition(dest, seed, pool);
		dest = gen_vp(dest, seed, pool);
		dest = gen_preposition(dest, seed, pool);
		dest = gen_terminator(dest, seed, pool);
	}
	*dest = ' ';
	return dest + 1;
}

// generate the bytes [chunk_start, chunk_end) in place
static void gen_text_pool_chunk(DBGenTextPool &pool, idx_t chunk) {
	auto &start_checkpoint = TEXT_POOL_CHECKPOINTS[chunk];
	auto &end_checkpoint = TEXT_POOL_CHECKPOINTS[chunk + 1];
	const idx_t chunk_start = chunk << TEXT_POOL_CHUNK_SHIFT;
	const idx_t chunk_end = chunk_start + (idx_t(1) << TEXT_POOL_CHUNK_SHIFT);

	seed_t seed = {};
	seed.value = start_checkpoint.seed;
	char sentence[TEXT_POOL_MAX_SENTENCE_LEN + 1];

	idx_t pos = start_checkpoint.offset;
	idx_t sentence_start = pos;
	DSS_HUGE sentence_seed = seed.value;
	while (pos < chunk_end) {
		// the sentence covering the chunk end must match the next checkpoint
		sentence_start = pos;
		sentence_seed = seed.value;
		auto length = idx_t(gen_sentence(sentence, &seed, pool) - sentence);
		D_ASSERT(length <= TEXT_POOL_MAX_SENTENCE_LEN);
		// copy the part of the sentence that falls inside this chunk
		idx_t copy_begin = pos < chunk_start ? chunk_start - pos : 0;
		idx_t copy_end = MinValue<idx_t>(length, chunk_end - pos);
		if (copy_begin < copy_end) {
			memcpy(pool.text.get() + (pos + copy_begin), sentence + copy_begin, copy_end - copy_begin);
		}
		pos += length;
	}
	if (pos == chunk_end) {
		// the next chunk starts exactly on a sentence boundary
		sentence_start = pos;
		sentence_seed = seed.value;
	}
	if (end_checkpoint.offset != sentence_start || (DSS_HUGE)end_checkpoint.seed != sentence_seed) {
		throw InternalException("TPC-H text pool checkpoint %llu does not match the generated text", chunk + 1);
	}
}

static void ensure_text_pool_chunk(DBGenTextPool &pool, idx_t chunk) {
	auto &state = pool.chunk_state[chunk];
	auto current = state.load(std::memory_order_acquire);
	if (current == TextPoolChunkState::READY) {
		return;
	}
	if (current == TextPoolChunkState::EMPTY &&
	    state.compare_exchange_strong(current, TextPoolChunkState::GENERATING, std::memory_order_acq_rel)) {
		try {
			gen_text_pool_chunk(pool, chunk);
		} catch (...) {
			state.store(TextPoolChunkState::EMPTY, std::memory_order_release);
			throw;
		}
		state.store(TextPoolChunkState::READY, std::memory_order_release);
		return;
	}
	// another thread is generating this chunk
	while (state.load(std::memory_order_acquire) != TextPoolChunkState::READY) {
		std::this_thread::yield();
	}
}

/*
 * init_text_pool() --
 *    reserve the text pool; chunks are generated lazily by dbg_text_source().
 */
void init_text_pool(long bSize, DBGenContext *ctx) {
	if (bSize != TEXT_POOL_SIZE) {
		throw InternalException("TPC-H text pool must be %ld bytes", (long)TEXT_POOL_SIZE);
	}
	if ((DSS_HUGE)TEXT_POOL_CHECKPOINTS[0].seed != ctx->Seed[5].value || TEXT_POOL_CHECKPOINTS[0].offset != 0) {
		throw InternalException("TPC-H text pool checkpoints do not match the text seed");
	}
	auto &dists = *ctx->dists;
	D_ASSERT(!dists.text_pool);
	decltype(dists.text_pool) pool(new DBGenTextPool(dists));
	gen_index(pool->noun_index, &dists.nouns);
	gen_index(pool->adjectives_index, &dists.adjectives);
	gen_index(pool->adverbs_index, &dists.adverbs);
	gen_index(pool->auxillaries_index, &dists.auxillaries);
	gen_index(pool->verbs_index, &dists.verbs);
	gen_index(pool->prepositions_index, &dists.prepositions);

	pool->text = duckdb::make_unsafe_uniq_array_uninitialized<char>(TEXT_POOL_SIZE);
	dists.text_pool = std::move(pool);
}

void DBGenTextPoolDeleter::operator()(DBGenTextPool *pool) const {
	delete pool;
}

/*
 * dbg_text_source() --
 *		select a random slice of the text pool; the result stays valid while the generator's distributions live
 */
int dbg_text_source(int min, int max, seed_t *seed, const char **source, DBGenContext *ctx) {
	auto &pool = *ctx->dists->text_pool;
	DSS_HUGE hgLength = 0, hgOffset;
	RANDOM(hgOffset, 0, TEXT_POOL_SIZE - max, seed);
	RANDOM(hgLength, min, max, seed);
	D_ASSERT(hgLength > 0 && hgLength < (1 << TEXT_POOL_CHUNK_SHIFT));
	auto first_chunk = idx_t(hgOffset) >> TEXT_POOL_CHUNK_SHIFT;
	auto last_chunk = idx_t(hgOffset + hgLength - 1) >> TEXT_POOL_CHUNK_SHIFT;
	ensure_text_pool_chunk(pool, first_chunk);
	if (last_chunk != first_chunk) {
		ensure_text_pool_chunk(pool, last_chunk);
	}
	*source = pool.text.get() + hgOffset;
#ifndef _MSC_VER
	// the bytes are copied out later, when the chunk is appended; warm the cache lines now
	for (auto line = *source; line < *source + hgLength; line += 64) {
		__builtin_prefetch(line);
	}
#endif
	return (int)hgLength;
}

