//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/row_run.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/formats/row_lexer.hpp"

#include <bit>
#include <cstring>

#if defined(__BMI2__) && !defined(DUCKDB_ROW_RUN_BMI2)
#define DUCKDB_ROW_RUN_BMI2 1
#endif

#if defined(DUCKDB_ROW_RUN_BMI2)
#include <immintrin.h>
#endif

namespace duckdb {

struct RowRunArgs {
	const char *data;
	idx_t base;
	idx_t end;
	const uint64_t *expected;
	idx_t columns;
	idx_t max_line_size;
	idx_t origin;
	idx_t anchor;
	char delimiter;
	char quote;
	char stop;
	char escape;
	char comment;
	bool duckdb;
	bool settle_length;
	bool no_quoted_newline;
	bool check_arity;
	bool track_fields;
	bool merge_lines;
	bool empty_lines;
	bool field_start_quotes;
	bool empty_space;
	bool physical_lines;
	void *shapes;
	bool (*emit_shape)(void *shapes, const RowCount &row);
};

struct RowRunState {
	idx_t pos;
	idx_t phase;
	idx_t rows;
	idx_t lines;
	idx_t open_rows;
	idx_t last_row_end;
	idx_t first_row_end;
	idx_t last_term;
	idx_t first_term;
	idx_t field_start;
	uint64_t after_term;
	uint64_t after_delimiter;
	uint64_t in_quotes;
	uint64_t after_closer;
	uint64_t after_opener;
	uint64_t pending_flag;
	uint64_t escape_carry;
	uint64_t start_space;
	uint64_t non_ascii;
	uint32_t *rows_out;
	uint32_t *ends_out;
	idx_t delimiters;
	idx_t empty_lines;
	idx_t line_start;
	idx_t shape_stop;
	bool trailing_empty;
	bool settled;
	bool quotes;
	bool ever_quoted;
};

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__)) && !defined(_MSC_VER)
#define DUCKDB_ROW_RUN_AVX512 1
bool RowRunAvx512Supported();
template <bool EXTRACT, bool STRICT_ROWS, bool QUOTES, bool ESCAPE, bool SHAPE, bool BACKSLASH = false>
void RowRunAvx512(const RowRunArgs &args, RowRunState &state);
#endif

static constexpr idx_t ROW_RUN_BLOCK = 64;
static constexpr idx_t ROW_RUN_BATCH = 64;
static constexpr idx_t ROW_RUN_PREFETCH = 4096;

static inline uint64_t Lowest(uint64_t bits) {
	return bits & (0 - bits);
}

static inline uint64_t AtOrAbove(uint64_t bit) {
	return ~(bit - 1);
}

static inline uint64_t Above(uint64_t bit) {
	return ~((bit << 1) - 1);
}

template <class EMIT>
[[gnu::always_inline]] static inline bool ShapeBlockRows(uint64_t terms, uint64_t delims, uint64_t after_terms,
                                                         uint64_t from_delims, idx_t pos, idx_t &delimiters,
                                                         idx_t &empty_lines, idx_t &line_start, EMIT &&emit) {
	uint64_t from = ~uint64_t(0);
	for (uint64_t todo = terms; todo; todo &= todo - 1) {
		const uint64_t bit = Lowest(todo);
		const idx_t at = std::countr_zero(bit);
		const uint64_t span = from & (bit - 1);
		from = Above(bit);
		if (after_terms & bit) {
			empty_lines++;
			line_start = pos + at + 1;
			continue;
		}
		delimiters += std::popcount(delims & span);
		const idx_t stop = pos + at + 1;
		const auto flags = static_cast<uint8_t>(from_delims & bit ? ROW_COUNT_EMPTY_LAST : 0);
		const bool full = emit(RowCount {delimiters + 1, empty_lines, line_start, stop, flags});
		delimiters = 0;
		line_start = stop;
		if (full) {
			return true;
		}
	}
	delimiters += std::popcount(delims & from);
	return false;
}

static inline uint64_t Highest(uint64_t bits) {
	return bits ? uint64_t(1) << (63 - std::countl_zero(bits)) : 0;
}

static inline uint64_t BitsBelow(idx_t count) {
	return count >= 64 ? ~uint64_t(0) : (uint64_t(1) << count) - 1;
}

struct PlainBlockMasks {
	uint64_t after_terms;
	uint64_t row_ends;
	uint64_t line_ends;
	uint64_t row_starts;
	uint64_t boundaries;
	uint64_t field_bits;
};

template <bool STRICT_ROWS>
[[gnu::always_inline]] static inline PlainBlockMasks PlainMasks(uint64_t terms, uint64_t delims, uint64_t before_term,
                                                                uint64_t before_delimiter, bool merge_lines,
                                                                bool empty_lines) {
	PlainBlockMasks masks;
	masks.after_terms = (terms << 1) | before_term;
	const uint64_t merged = STRICT_ROWS || merge_lines ? masks.after_terms : 0;
	masks.row_ends = terms & ~merged;
	masks.line_ends = !STRICT_ROWS && empty_lines ? masks.row_ends & ~masks.after_terms : masks.row_ends;
	masks.row_starts = masks.after_terms & ~(terms & merged);
	masks.boundaries = delims | masks.row_ends;
	masks.field_bits = (delims << 1) | before_delimiter | masks.row_starts;
	return masks;
}

[[gnu::always_inline]] static inline uint64_t RowEndPattern(uint64_t row_ends, uint64_t boundaries) {
#if defined(DUCKDB_ROW_RUN_BMI2)
	return _pext_u64(row_ends, boundaries);
#else
	uint64_t pattern = 0;
	for (uint64_t rest = row_ends; rest; rest &= rest - 1) {
		pattern |= uint64_t(1) << std::popcount(boundaries & (Lowest(rest) - 1));
	}
	return pattern;
#endif
}

[[gnu::always_inline]] static inline bool NextPhase(const uint64_t *expected, idx_t columns, idx_t phase,
                                                    uint64_t boundaries, uint64_t row_ends, idx_t &next_phase) {
	if (phase >= columns) {
		return false;
	}
	const idx_t count = std::popcount(boundaries);
	const uint64_t pattern = RowEndPattern(row_ends, boundaries);
#if defined(DUCKDB_ROW_RUN_BMI2)
	const uint64_t wrong = _bzhi_u64(pattern ^ expected[phase], static_cast<uint32_t>(count));
#else
	const uint64_t wrong = (pattern ^ expected[phase]) & BitsBelow(count);
#endif
	if (wrong) {
		return false;
	}
	next_phase = pattern ? count + std::countl_zero(pattern) - 64 : phase + count;
	return next_phase < columns;
}

[[gnu::always_inline]] static inline uint64_t FlagFields(uint64_t specials, uint64_t boundaries, uint64_t &pending) {
	unsigned long long carry;
	const uint64_t flagged = __builtin_addcll(~boundaries, specials, pending, &carry) & boundaries;
	pending = carry;
	return flagged;
}

struct RowRunSteps {
	idx_t phase;
	idx_t rows;
	idx_t lines;
	idx_t open_rows;
	uint64_t after_term;
	uint64_t after_delimiter;
	uint64_t pending_flag;
	uint32_t *rows_out;
	uint32_t *ends_out;
};

template <class SIMD, bool EXTRACT, bool STRICT_ROWS, bool QUOTES>
[[gnu::always_inline]] static inline idx_t RowRunConsume(const RowRunArgs &a,
                                                         const uint64_t (*block_masks)[ROW_RUN_BATCH], bool quoted,
                                                         idx_t usable, idx_t batch_pos, RowRunSteps &steps) {
	const uint64_t *const expected = a.expected;
	const idx_t columns = a.columns;
	const bool merge_lines = a.merge_lines;
	const bool empty_lines = a.empty_lines;
	const bool check_arity = a.check_arity;
	idx_t phase = steps.phase;
	uint64_t counts = 0;
	idx_t open_rows = steps.open_rows;
	uint64_t before_term = steps.after_term;
	uint64_t before_delimiter = steps.after_delimiter;
	uint64_t pending_flag = steps.pending_flag;
	uint32_t *rows_out = steps.rows_out;
	uint32_t *ends_out = steps.ends_out;
	idx_t consumed = 0;
	for (; consumed < usable; consumed++) {
		const uint64_t terms = block_masks[0][consumed];
		const uint64_t delims = block_masks[1][consumed];
		const auto masks =
		    PlainMasks<STRICT_ROWS>(terms, delims, before_term, before_delimiter, merge_lines, empty_lines);
		idx_t next_phase = phase;
		if ((STRICT_ROWS || check_arity) && masks.boundaries &&
		    !NextPhase(expected, columns, phase, masks.boundaries, masks.row_ends, next_phase)) {
			break;
		}
		phase = next_phase;
		if constexpr (EXTRACT) {
			const auto offset = static_cast<uint32_t>(batch_pos + consumed * ROW_RUN_BLOCK - a.anchor);
			rows_out = SIMD::template WriteBitIndexes<4>(rows_out, offset, masks.row_starts);
			uint64_t flagged = 0;
			if constexpr (QUOTES) {
				const uint64_t raw_quote = quoted ? block_masks[2][consumed] : 0;
				if (raw_quote | pending_flag) {
					flagged = FlagFields(raw_quote, masks.boundaries, pending_flag);
				}
			}
			ends_out = flagged ? SIMD::template WriteBitIndexes<8, true>(ends_out, offset, masks.boundaries, flagged)
			                   : SIMD::template WriteBitIndexes<8>(ends_out, offset, masks.boundaries);
			open_rows += std::popcount(masks.row_starts);
			open_rows -= std::popcount(masks.row_ends);
		}
		counts += std::popcount(masks.row_ends) + (uint64_t(std::popcount(terms)) << 32);
		before_term = terms >> (ROW_RUN_BLOCK - 1);
		before_delimiter = delims >> (ROW_RUN_BLOCK - 1);
	}
	steps.phase = phase;
	steps.rows += counts & 0xFFFFFFFF;
	steps.lines += counts >> 32;
	steps.open_rows = open_rows;
	steps.after_term = before_term;
	steps.after_delimiter = before_delimiter;
	steps.pending_flag = pending_flag;
	steps.rows_out = rows_out;
	steps.ends_out = ends_out;
	return consumed;
}

struct RowRunShapes {
	idx_t delimiters;
	idx_t empty_lines;
	idx_t line_start;
	idx_t stop;
};

[[gnu::always_inline]] static inline idx_t RowRunShapeRows(const RowRunArgs &a,
                                                           const uint64_t (*block_masks)[ROW_RUN_BATCH], idx_t usable,
                                                           idx_t batch_pos, RowRunSteps &steps, RowRunShapes &shapes) {
	idx_t rows = 0;
	uint64_t before_term = steps.after_term;
	uint64_t before_delimiter = steps.after_delimiter;
	idx_t delimiters = shapes.delimiters;
	idx_t empty_lines = shapes.empty_lines;
	idx_t line_start = shapes.line_start;
	idx_t consumed = 0;
	for (; consumed < usable; consumed++) {
		const uint64_t terms = block_masks[0][consumed];
		const uint64_t delims = block_masks[1][consumed];
		const uint64_t after_terms = (terms << 1) | before_term;
		const uint64_t from_delims = (delims << 1) | before_delimiter;
		const idx_t block_pos = batch_pos + consumed * ROW_RUN_BLOCK;
		if (ShapeBlockRows(terms, delims, after_terms, from_delims, block_pos, delimiters, empty_lines, line_start,
		                   [&](const RowCount &count) { return a.emit_shape(a.shapes, count); })) {
			shapes.stop = line_start;
			consumed++;
			break;
		}
		rows += std::popcount(terms & ~after_terms);
		before_term = terms >> (ROW_RUN_BLOCK - 1);
		before_delimiter = delims >> (ROW_RUN_BLOCK - 1);
	}
	steps.rows += rows;
	steps.after_term = before_term;
	steps.after_delimiter = before_delimiter;
	shapes.delimiters = delimiters;
	shapes.empty_lines = empty_lines;
	shapes.line_start = line_start;
	return consumed;
}

template <class SIMD, bool EXTRACT, bool STRICT_ROWS, bool QUOTES, bool ESCAPE, bool SHAPE, bool BACKSLASH = false>
static void RowRunBlocks(const RowRunArgs &a, RowRunState &s) {
	using Vector = typename SIMD::Vector;
	alignas(64) uint64_t block_masks[3][ROW_RUN_BATCH];
	uint64_t *const term_masks = block_masks[0];
	uint64_t *const delim_masks = block_masks[1];
	uint64_t *const quote_masks = block_masks[2];
	uint64_t escaped_masks[ESCAPE ? ROW_RUN_BATCH : 1];
	uint64_t escaper_masks[ESCAPE ? ROW_RUN_BATCH : 1];
	const char *const data = a.data;
	const idx_t base = a.base;
	const idx_t end = a.end;
	const uint64_t *const expected = a.expected;
	const idx_t columns = a.columns;
	const idx_t max_line_size = a.max_line_size;
	const char delimiter = a.delimiter;
	const bool merge_lines = a.merge_lines;
	const bool empty_lines = a.empty_lines;
	const bool check_arity = a.check_arity;
	const bool track_fields = a.track_fields;
	idx_t pos = s.pos;
	idx_t phase = s.phase;
	idx_t rows = s.rows;
	idx_t lines = s.lines;
	idx_t open_rows = s.open_rows;
	idx_t last_row_end = s.last_row_end;
	idx_t field_start = s.field_start;
	uint64_t after_term = s.after_term;
	uint64_t after_delimiter = s.after_delimiter;
	uint64_t in_quotes = s.in_quotes;
	uint64_t after_closer = s.after_closer;
	uint64_t after_opener = s.after_opener;
	uint64_t pending_flag = s.pending_flag;
	uint64_t escape_carry = s.escape_carry;
	bool dense_escapes = false;
	uint64_t non_ascii = s.non_ascii;
	uint32_t *rows_out = s.rows_out;
	uint32_t *ends_out = s.ends_out;
	bool settled = s.settled;
	bool quotes = s.quotes;
	bool ever_quoted = s.ever_quoted;
	bool need_first_term = s.first_term == DConstants::INVALID_INDEX;
	idx_t last_term = DConstants::INVALID_INDEX;
	uint64_t last_bounds = 0;
	uint64_t start_space = s.start_space;
	bool trailing_empty = s.trailing_empty;
	RowRunShapes shapes {s.delimiters, s.empty_lines, s.line_start, DConstants::INVALID_INDEX};
	const idx_t run_start = pos;
	const auto settles = [&](bool block_settled) {
		return block_settled ||
		       (a.settle_length && a.no_quoted_newline && pos + ROW_RUN_BLOCK - a.origin > max_line_size);
	};
	const auto too_long = [&](idx_t reach, bool block_settled) {
		const idx_t prior = last_row_end == DConstants::INVALID_INDEX ? a.origin : last_row_end;
		const idx_t limit =
		    last_row_end == DConstants::INVALID_INDEX && !block_settled ? max_line_size / 2 : max_line_size;
		return reach - prior > limit;
	};
	const auto special = [&]<bool STEADY> [[gnu::always_inline]] (const Vector &vector) {
		if constexpr (SHAPE) {
			return vector.ContainsAny('\r', a.comment, a.escape);
		} else if constexpr (STEADY && QUOTES) {
			return vector.ContainsAny('\r');
		} else if constexpr (ESCAPE) {
			return vector.ContainsAny('\r', a.stop, a.escape);
		} else {
			return vector.ContainsAny('\r', a.stop);
		}
	};
	const auto plain_block = [&]<bool STEADY, bool STRICT> [[gnu::always_inline]] (uint64_t terms, uint64_t delims) {
		const auto masks = PlainMasks<STRICT>(terms, delims, after_term, after_delimiter, merge_lines, empty_lines);
		const bool block_settled = settles(settled);
		idx_t next_phase = phase;
		if ((STRICT || check_arity) && masks.boundaries &&
		    !NextPhase(expected, columns, phase, masks.boundaries, masks.row_ends, next_phase)) {
			return false;
		}
		const idx_t reach = masks.line_ends ? pos + std::countr_zero(masks.line_ends) : pos + ROW_RUN_BLOCK;
		if (STEADY ? reach - last_row_end > max_line_size : too_long(reach, block_settled)) {
			return false;
		}
		settled = block_settled;
		phase = next_phase;
		if constexpr (EXTRACT) {
			const auto offset = static_cast<uint32_t>(pos - a.anchor);
			rows_out = SIMD::template WriteBitIndexes<4>(rows_out, offset, masks.row_starts);
			ends_out = SIMD::template WriteBitIndexes<8>(ends_out, offset, masks.boundaries);
			open_rows += std::popcount(masks.row_starts);
			open_rows -= std::popcount(masks.row_ends);
		}
		if (STRICT || track_fields) {
			if (masks.field_bits) {
				field_start = pos + 63 - std::countl_zero(masks.field_bits);
			}
			if ((delims | terms) >> (ROW_RUN_BLOCK - 1)) {
				field_start = pos + ROW_RUN_BLOCK;
			}
		}
		if (masks.line_ends) {
			if (!STEADY && last_row_end == DConstants::INVALID_INDEX) {
				s.first_row_end = reach;
			}
			last_row_end = pos + 63 - std::countl_zero(masks.line_ends);
		}
		if (terms) {
			last_term = pos + 63 - std::countl_zero(terms);
			if (!STEADY && need_first_term) {
				need_first_term = false;
				s.first_term = pos + std::countr_zero(terms);
			}
		}
		rows += std::popcount(masks.row_ends);
		lines += std::popcount(terms);
		after_delimiter = delims >> (ROW_RUN_BLOCK - 1);
		after_term = terms >> (ROW_RUN_BLOCK - 1);
		last_bounds = terms | delims;
		pos += ROW_RUN_BLOCK;
		return true;
	};
	bool running = true;
	while (!SHAPE && running && pos + ROW_RUN_BLOCK <= end &&
	       !(last_row_end != DConstants::INVALID_INDEX && !need_first_term)) {
		const char *const block = data + (pos - base);
		__builtin_prefetch(block + ROW_RUN_PREFETCH);
		const Vector vector(block);
		const bool high = vector.HasNonAscii();
		running = !special.template operator()<false>(vector) &&
		          plain_block.template operator()<false, false>(vector.Equal('\n'), vector.Equal(delimiter));
		non_ascii |= running && high;
	}
	const auto space_after = [&]() -> uint64_t {
		if (pos == run_start) {
			return s.start_space;
		}
		return a.duckdb && ((last_bounds >> (ROW_RUN_BLOCK - 2)) & 1) && data[pos - 1 - base] == ' ';
	};
	while (running && pos + ROW_RUN_BLOCK <= end) {
		const idx_t room = (end - pos) / ROW_RUN_BLOCK;
		const idx_t blocks = room < ROW_RUN_BATCH ? room : ROW_RUN_BATCH;
		const char *const batch = data + (pos - base);
		typename SIMD::QuoteScan quote_scan;
		Vector seen;
		idx_t classified = 0;
		const uint64_t batch_escape_carry = escape_carry;
		uint64_t escape_carries = 0;
		uint64_t escapes_seen = 0;
		idx_t escape_blocks = 0;
		uint64_t escape_block_bits = 0;
		const auto classify = [&]<bool INLINE_QUOTES, bool DENSE_ESCAPES = false> [[gnu::always_inline]] () {
			for (; classified < blocks; classified++) {
				const char *const block = batch + classified * ROW_RUN_BLOCK;
				__builtin_prefetch(block + ROW_RUN_PREFETCH);
				const Vector vector(block);
				if (BACKSLASH ? vector.ContainsAny('\r') : special.template operator()<INLINE_QUOTES>(vector)) {
					break;
				}
				term_masks[classified] = vector.Equal('\n');
				delim_masks[classified] = vector.Equal(delimiter);
				if constexpr (INLINE_QUOTES) {
					quote_scan.Note(vector, a.quote, quote_masks, classified);
					if constexpr (ESCAPE) {
						const uint64_t backslash = vector.Equal(a.escape);
						if (backslash | escape_carry) {
							simdjson::builtin::json_escape_scanner scanner {escape_carry};
							const uint64_t escaped = scanner.next(backslash).escaped;
							escape_carry = scanner.next_is_escaped;
							escaped_masks[classified] = escaped;
							escaper_masks[classified] = backslash & ~escaped;
							escape_block_bits |= uint64_t(1) << classified;
						}
						escape_carries |= escape_carry << classified;
					}
				}
				if constexpr (BACKSLASH) {
					const uint64_t backslash = vector.Equal(a.escape);
					quote_masks[classified] = backslash;
					if (DENSE_ESCAPES || (backslash | escape_carry)) {
						simdjson::builtin::json_escape_scanner scanner {escape_carry};
						const uint64_t escaped = scanner.next_branchless(backslash).escaped;
						escape_carry = scanner.next_is_escaped;
						term_masks[classified] &= ~escaped;
						delim_masks[classified] &= ~escaped;
						escapes_seen |= backslash;
						escape_blocks += backslash != 0;
					}
					escape_carries |= escape_carry << classified;
				}
				seen.Merge(vector);
			}
		};
		const bool inline_quotes = QUOTES && (settled || a.physical_lines);
		if (inline_quotes) {
			classify.template operator()<QUOTES>();
		} else if (BACKSLASH && dense_escapes) {
			classify.template operator()<false, true>();
		} else {
			classify.template operator()<false>();
		}
		if constexpr (BACKSLASH) {
			dense_escapes = escape_blocks * 8 > classified;
		}
		running = classified == blocks;
		idx_t first_high = blocks;
		if (seen.HasNonAscii()) {
			for (first_high = 0; !Vector(batch + first_high * ROW_RUN_BLOCK).HasNonAscii(); first_high++) {
			}
		}
		const idx_t prior = last_row_end == DConstants::INVALID_INDEX ? a.origin : last_row_end;
		const bool careful = pos + classified * ROW_RUN_BLOCK - prior > max_line_size;
		idx_t usable = classified;
		bool quoted = false;
		uint64_t carries = 0;
		const uint64_t batch_after_closer = after_closer;
		if constexpr (QUOTES) {
			const bool carried =
			    (in_quotes | after_closer | after_opener | pending_flag | (ESCAPE ? batch_escape_carry : 0)) != 0;
			if (inline_quotes && (carried || quote_scan.Any() || escape_block_bits)) {
				quote_scan.Load(batch, classified, a.quote, quote_masks);
				if (careful) {
					usable = 0;
					while (!carried && usable < classified && !quote_masks[usable] &&
					       !((escape_block_bits >> usable) & 1)) {
						usable++;
					}
					running = false;
				} else {
					quoted = true;
					if constexpr (ESCAPE) {
						for (uint64_t rest = escape_block_bits; rest; rest &= rest - 1) {
							const idx_t block = std::countr_zero(rest);
							quote_masks[block] &= ~escaped_masks[block];
						}
					}
					uint64_t line_feeds[ROW_RUN_BATCH];
					if (a.physical_lines) {
						memcpy(line_feeds, term_masks, classified * sizeof(uint64_t));
					}
					D_ASSERT(!(STRICT_ROWS || ESCAPE) || a.field_start_quotes == STRICT_ROWS);
					if constexpr (ESCAPE) {
						usable = quote_scan.template Fix<false>(term_masks, delim_masks, quote_masks, classified,
						                                        in_quotes, after_closer, after_term, after_delimiter,
						                                        carries);
					} else if (STRICT_ROWS || a.field_start_quotes) {
						usable = quote_scan.template Fix<true>(term_masks, delim_masks, quote_masks, classified,
						                                       in_quotes, after_closer, after_term, after_delimiter,
						                                       carries);
					} else {
						usable = quote_scan.template Fix<false>(term_masks, delim_masks, quote_masks, classified,
						                                        in_quotes, after_closer, after_term, after_delimiter,
						                                        carries);
					}
					if constexpr (ESCAPE) {
						for (uint64_t rest = escape_block_bits & BitsBelow(usable); rest; rest &= rest - 1) {
							const idx_t block = std::countr_zero(rest);
							const uint64_t in =
							    SIMD::PrefixXor(quote_masks[block]) ^ (uint64_t(0) - ((carries >> block) & 1));
							if (escaper_masks[block] & ~in) {
								usable = block;
								break;
							}
						}
					}
					if (a.physical_lines) {
						for (idx_t block = 0; block < usable; block++) {
							if (term_masks[block] != line_feeds[block]) {
								usable = block;
								break;
							}
						}
					}
					running = running && usable == classified;
				}
			}
		}
		if constexpr (BACKSLASH) {
			const bool carried = (batch_escape_carry | pending_flag) != 0;
			if (carried || escapes_seen) {
				if (careful) {
					usable = 0;
					while (!carried && usable < classified && !quote_masks[usable]) {
						usable++;
					}
					running = false;
				} else {
					quoted = true;
				}
			}
		}
		idx_t consumed = 0;
		const idx_t batch_pos = pos;
		const uint64_t batch_after_term = after_term;
		const uint64_t batch_after_delimiter = after_delimiter;
		const uint64_t batch_start_space = space_after();
		const idx_t batch_last_row_end = last_row_end;
		if (careful) {
			while (!SHAPE && consumed < usable &&
			       plain_block.template operator()<true, STRICT_ROWS>(term_masks[consumed], delim_masks[consumed])) {
				consumed++;
			}
			running = running && !SHAPE;
		} else {
			RowRunSteps steps {phase,           rows,         lines,    open_rows, after_term,
			                   after_delimiter, pending_flag, rows_out, ends_out};
			if constexpr (SHAPE) {
				consumed = RowRunShapeRows(a, block_masks, usable, batch_pos, steps, shapes);
			} else if (!EXTRACT && usable == ROW_RUN_BATCH &&
			           SIMD::template Consume<STRICT_ROWS>(a, block_masks, steps)) {
				consumed = usable;
			} else {
				consumed = RowRunConsume<SIMD, EXTRACT, STRICT_ROWS, QUOTES || BACKSLASH>(a, block_masks, quoted, usable,
				                                                                       batch_pos, steps);
			}
			phase = steps.phase;
			rows = steps.rows;
			lines = steps.lines;
			open_rows = steps.open_rows;
			after_term = steps.after_term;
			after_delimiter = steps.after_delimiter;
			pending_flag = steps.pending_flag;
			rows_out = steps.rows_out;
			ends_out = steps.ends_out;
			pos = batch_pos + consumed * ROW_RUN_BLOCK;
			bool need_row_end = true;
			bool need_term = true;
			bool need_field = STRICT_ROWS || track_fields;
			if (consumed) {
				last_bounds = term_masks[consumed - 1] | delim_masks[consumed - 1];
				if (need_field && (last_bounds >> (ROW_RUN_BLOCK - 1))) {
					field_start = pos;
					need_field = false;
				}
			}
			for (idx_t i = consumed; i-- > 0 && (need_row_end || need_term || need_field);) {
				const uint64_t terms = term_masks[i];
				const auto masks = PlainMasks<STRICT_ROWS>(
				    terms, delim_masks[i], i ? term_masks[i - 1] >> (ROW_RUN_BLOCK - 1) : batch_after_term,
				    i ? delim_masks[i - 1] >> (ROW_RUN_BLOCK - 1) : batch_after_delimiter, merge_lines, empty_lines);
				const idx_t block_last = batch_pos + i * ROW_RUN_BLOCK + 63;
				if (need_row_end && masks.line_ends) {
					last_row_end = block_last - std::countl_zero(masks.line_ends);
					need_row_end = false;
				}
				if (need_term && terms) {
					last_term = block_last - std::countl_zero(terms);
					need_term = false;
				}
				if (need_field && masks.field_bits) {
					field_start = block_last - std::countl_zero(masks.field_bits);
					need_field = false;
				}
			}
			bool need_first_row_end = SHAPE && batch_last_row_end == DConstants::INVALID_INDEX;
			for (idx_t i = 0; SHAPE && i < consumed && (need_first_row_end || need_first_term); i++) {
				const uint64_t terms = term_masks[i];
				const auto masks = PlainMasks<STRICT_ROWS>(
				    terms, delim_masks[i], i ? term_masks[i - 1] >> (ROW_RUN_BLOCK - 1) : batch_after_term,
				    i ? delim_masks[i - 1] >> (ROW_RUN_BLOCK - 1) : batch_after_delimiter, merge_lines, empty_lines);
				const idx_t block_pos = batch_pos + i * ROW_RUN_BLOCK;
				if (need_first_row_end && masks.line_ends) {
					s.first_row_end = block_pos + std::countr_zero(masks.line_ends);
					need_first_row_end = false;
				}
				if (need_first_term && terms) {
					s.first_term = block_pos + std::countr_zero(terms);
					need_first_term = false;
				}
			}
		}
		if constexpr (BACKSLASH || ESCAPE) {
			escape_carry = consumed ? (escape_carries >> (consumed - 1)) & 1 : batch_escape_carry;
		}
		settled = settled || (a.settle_length && a.no_quoted_newline && pos - a.origin > max_line_size);
		non_ascii |= first_high < consumed;
		running = running && consumed == usable;
		if constexpr (QUOTES) {
			if (quoted && consumed) {
				if (!quotes || !ever_quoted) {
					uint64_t seen_quotes = 0;
					for (idx_t i = 0; i < consumed; i++) {
						seen_quotes |= quote_masks[i];
					}
					quotes = quotes || seen_quotes;
					ever_quoted = ever_quoted || seen_quotes || (carries & BitsBelow(consumed));
				}
				const idx_t last = consumed - 1;
				const uint64_t in = SIMD::PrefixXor(quote_masks[last]) ^ (uint64_t(0) - ((carries >> last) & 1));
				in_quotes = in >> (ROW_RUN_BLOCK - 1);
				after_closer = (quote_masks[last] & ~in) >> (ROW_RUN_BLOCK - 1);
				after_opener = (quote_masks[last] & in) >> (ROW_RUN_BLOCK - 1);
			}
		}
		if constexpr (SHAPE) {
			if (shapes.stop != DConstants::INVALID_INDEX) {
				break;
			}
			if (consumed) {
				const idx_t last = consumed - 1;
				const uint64_t terms = term_masks[last];
				const uint64_t delims = delim_masks[last];
				const uint64_t after_terms =
				    (terms << 1) | (last ? term_masks[last - 1] >> (ROW_RUN_BLOCK - 1) : batch_after_term);
				const uint64_t from_delims =
				    (delims << 1) | (last ? delim_masks[last - 1] >> (ROW_RUN_BLOCK - 1) : batch_after_delimiter);
				uint64_t special_before = after_terms;
				if constexpr (QUOTES) {
					if (a.field_start_quotes && quoted) {
						const auto in_at = [&](idx_t block) {
							return SIMD::PrefixXor(quote_masks[block]) ^ (uint64_t(0) - ((carries >> block) & 1));
						};
						const uint64_t raw_quote = quote_masks[last];
						const uint64_t closer_before =
						    last ? (quote_masks[last - 1] & ~in_at(last - 1)) >> (ROW_RUN_BLOCK - 1)
						         : batch_after_closer;
						if (raw_quote | closer_before) {
							special_before |= ((raw_quote & ~in_at(last)) << 1) | closer_before;
						}
					}
				}
				if (a.empty_space) {
					const char *const block = batch + last * ROW_RUN_BLOCK;
					const uint64_t space_before =
					    last ? (((term_masks[last - 1] | delim_masks[last - 1]) >> (ROW_RUN_BLOCK - 2)) & 1) &
					               (block[-1] == ' ')
					         : batch_start_space;
					special_before |= (((from_delims | after_terms) & Vector(block).Equal(' ')) << 1) | space_before;
				}
				const uint64_t last_bit = uint64_t(1) << (ROW_RUN_BLOCK - 1);
				trailing_empty = (delims & last_bit) && ((from_delims & last_bit) || !(special_before & last_bit));
			}
		}
	}
	s.start_space = space_after();
	s.trailing_empty = trailing_empty;
	s.delimiters = shapes.delimiters;
	s.empty_lines = shapes.empty_lines;
	s.line_start = shapes.line_start;
	s.shape_stop = shapes.stop;
	s.pos = pos;
	s.phase = phase;
	s.rows = rows;
	s.lines = lines;
	s.open_rows = open_rows;
	s.last_row_end = last_row_end;
	s.last_term = last_term;
	s.field_start = field_start;
	s.after_term = after_term;
	s.after_delimiter = after_delimiter;
	s.in_quotes = in_quotes;
	s.after_closer = after_closer;
	s.after_opener = after_opener;
	s.pending_flag = pending_flag;
	s.escape_carry = escape_carry;
	s.non_ascii = non_ascii;
	s.rows_out = rows_out;
	s.ends_out = ends_out;
	s.settled = settled;
	s.quotes = quotes;
	s.ever_quoted = ever_quoted;
}

} // namespace duckdb
