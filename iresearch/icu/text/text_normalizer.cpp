#include "iresearch/icu/text/text_normalizer.hpp"

#include "iresearch/analysis/text/case/case.hpp"
#include "iresearch/analysis/text/classify/block_masks.hpp"
#include "iresearch/icu/text/text_data.hpp"
#include "iresearch/icu/text/text_utf8.hpp"
#include "iresearch/utils/utf8_character_utils.hpp"
#include "iresearch/utils/utf8_utils.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <span>

namespace duckdb {
namespace text {

namespace {

constexpr uint32_t HANGUL_S_BASE = 0xAC00;
constexpr uint32_t HANGUL_L_BASE = 0x1100;
constexpr uint32_t HANGUL_V_BASE = 0x1161;
constexpr uint32_t HANGUL_T_BASE = 0x11A7;
constexpr uint32_t HANGUL_L_COUNT = 19;
constexpr uint32_t HANGUL_V_COUNT = 21;
constexpr uint32_t HANGUL_T_COUNT = 28;
constexpr uint32_t HANGUL_N_COUNT = HANGUL_V_COUNT * HANGUL_T_COUNT;
constexpr uint32_t HANGUL_S_COUNT = HANGUL_L_COUNT * HANGUL_N_COUNT;

constexpr uint32_t HAS_CANONICAL = 1;
constexpr uint32_t HAS_COMPATIBILITY = 2;
constexpr uint32_t HAS_CASEFOLD = 4;
constexpr uint32_t NFC_QC_NOT_YES = 16;
constexpr uint32_t NFKC_QC_NOT_YES = 32;

constexpr uint32_t NORMALIZATION_ARRAY_COUNT = 7;

constexpr size_t STRIP_MODE = 5;
constexpr size_t MODE_COUNT = 6;
constexpr uint8_t STRIP_PASSES = 1 << STRIP_MODE;

struct NormalizationEntry {
	uint32_t canonical;
	uint32_t compatibility;
	uint32_t casefold;
	uint32_t ccc_and_flags;
};

struct NormalizationData {
	const NormalizationEntry *entries;
	const uint32_t *chars;
	const uint32_t *composition_first;
	const uint32_t *composition_second;
	const uint32_t *composition_result;
	uint32_t composition_count;
	uint32_t composition_min_second;
	CodePointTable table;
	uint64_t bmp_nonspacing_marks[0x10000 / 64];
	std::array<irs::analysis::classify::NibbleClasses, MODE_COUNT> unsafe_leads;
	std::array<std::array<uint64_t, 0x10000 / 64>, MODE_COUNT> bmp_passes;
	std::array<std::array<uint64_t, 8>, MODE_COUNT> unsafe_four_byte_blocks;
	std::array<uint64_t, 0x10000 / 64> bmp_composition_seconds;

	const NormalizationEntry &Get(uint32_t c) const {
		return entries[table.Get(c)];
	}
};

bool IsHangulSyllable(uint32_t c) {
	return c >= HANGUL_S_BASE && c < HANGUL_S_BASE + HANGUL_S_COUNT;
}

bool IsComposing(NormalizationForm form) {
	return form == NormalizationForm::NFC || form == NormalizationForm::NFKC || form == NormalizationForm::NFKC_CF;
}

bool IsMark(uint32_t c) {
	return irs::utf8_utils::CharPrimaryCategory(c) == 'M';
}

constexpr uint8_t FormBit(NormalizationForm form) {
	return static_cast<uint8_t>(1 << static_cast<uint8_t>(form));
}

constexpr uint8_t ALL_PASS = (1 << MODE_COUNT) - 1;

uint8_t PassesMask(const NormalizationData &data, uint32_t c) {
	if (c < 0x80) {
		return ALL_PASS;
	}
	if (IsHangulSyllable(c)) {
		return FormBit(NormalizationForm::NFC) | FormBit(NormalizationForm::NFKC) | FormBit(NormalizationForm::NFKC_CF);
	}
	const auto ccc_and_flags = data.Get(c).ccc_and_flags;
	if ((ccc_and_flags & 0xFF) != 0) {
		return 0;
	}
	const auto flags = ccc_and_flags >> 8;
	uint8_t mask = 0;
	if ((flags & NFC_QC_NOT_YES) == 0) {
		mask |= FormBit(NormalizationForm::NFC);
	}
	if ((flags & HAS_CANONICAL) == 0) {
		mask |= FormBit(NormalizationForm::NFD);
	}
	if ((flags & NFKC_QC_NOT_YES) == 0) {
		mask |= FormBit(NormalizationForm::NFKC);
	}
	if ((flags & HAS_COMPATIBILITY) == 0) {
		mask |= FormBit(NormalizationForm::NFKD);
	}
	if ((flags & (NFKC_QC_NOT_YES | HAS_CASEFOLD)) == 0) {
		mask |= FormBit(NormalizationForm::NFKC_CF);
	}
	constexpr uint8_t STRIP_NEEDS = FormBit(NormalizationForm::NFC) | FormBit(NormalizationForm::NFD);
	if ((mask & STRIP_NEEDS) == STRIP_NEEDS && !IsMark(c)) {
		mask |= STRIP_PASSES;
	}
	return mask;
}

const NormalizationData &GetData() {
	static const NormalizationData data = []() {
		TextUnitReader reader(LoadUnit(text_units[text_normalization_unit]), NORMALIZATION_ARRAY_COUNT);
		NormalizationData result {};
		result.entries = reinterpret_cast<const NormalizationEntry *>(reader.Read<uint32_t>());
		result.chars = reader.Read<uint32_t>();
		result.composition_first = reader.Read<uint32_t>(result.composition_count);
		result.composition_second = reader.Read<uint32_t>();
		result.composition_result = reader.Read<uint32_t>();
		result.table.stage1 = reader.Read<uint16_t>();
		result.table.stage2 = reader.Read<uint16_t>();
		result.composition_min_second = std::min(HANGUL_V_BASE, HANGUL_T_BASE + 1);
		for (uint32_t i = 0; i < result.composition_count; i++) {
			const auto second = result.composition_second[i];
			result.composition_min_second = std::min(result.composition_min_second, second);
			if (second < 0x10000) {
				result.bmp_composition_seconds[second / 64] |= uint64_t {1} << (second % 64);
			}
		}
		for (auto c = HANGUL_V_BASE; c < HANGUL_V_BASE + HANGUL_V_COUNT; c++) {
			result.bmp_composition_seconds[c / 64] |= uint64_t {1} << (c % 64);
		}
		for (auto c = HANGUL_T_BASE + 1; c < HANGUL_T_BASE + HANGUL_T_COUNT; c++) {
			result.bmp_composition_seconds[c / 64] |= uint64_t {1} << (c % 64);
		}
		std::array<std::array<bool, 256>, MODE_COUNT> unsafe {};
		for (uint32_t c = 0x80; c <= 0x10FFFF; c++) {
			if (c == 0xD800) {
				c = 0xDFFF;
				continue;
			}
			const auto passes = PassesMask(result, c);
			if (passes == ALL_PASS && c >= 0x10000) {
				continue;
			}
			uint8_t lead[irs::utf8_utils::kMaxCharSize];
			irs::utf8_utils::FromChar32(c, lead);
			for (size_t mode = 0; mode < MODE_COUNT; mode++) {
				if (((passes >> mode) & 1) == 0) {
					unsafe[mode][lead[0]] = true;
					if (c >= 0x10000) {
						result.unsafe_four_byte_blocks[mode][lead[0] & 0x07] |= uint64_t {1} << (lead[1] & 0x3F);
					}
				} else if (c < 0x10000) {
					result.bmp_passes[mode][c / 64] |= uint64_t {1} << (c % 64);
				}
			}
		}

		for (size_t mode = 0; mode < MODE_COUNT; mode++) {
			result.bmp_passes[mode][0] = ~uint64_t {0};
			result.bmp_passes[mode][1] = ~uint64_t {0};
			for (uint32_t c = 0xD800; c <= 0xDFFF; c += 64) {
				result.bmp_passes[mode][c / 64] = ~uint64_t {0};
			}
			for (size_t lead = 0; lead < 256; lead++) {
				if (unsafe[mode][lead]) {
					result.unsafe_leads[mode].Add(static_cast<uint8_t>(lead), 0);
				}
			}
			SDB_ASSERT(result.unsafe_leads[mode].Blockable());
		}
		for (uint32_t i = 0; i < nonspacing_marks_count; i++) {
			auto last = std::min<uint32_t>(nonspacing_marks[i].last, 0xFFFF);
			for (auto c = nonspacing_marks[i].first; c <= last; c++) {
				result.bmp_nonspacing_marks[c / 64] |= uint64_t(1) << (c % 64);
			}
		}
		return result;
	}();
	return data;
}

template <bool STRIP, class Buffer>
void AppendMapping(const NormalizationData &data, uint32_t mapping, Buffer &output) {
	auto offset = mapping & 0xFFFFFF;
	auto length = mapping >> 24;
	if (length == 1) {
		auto c = data.chars[offset];
		if (!STRIP || !IsMark(c)) {
			output.push_back(c);
		}
		return;
	}
	if constexpr (STRIP) {
		for (auto c : std::span {data.chars + offset, length}) {
			if (!IsMark(c)) {
				output.push_back(c);
			}
		}
	} else {
		output.insert(output.end(), data.chars + offset, data.chars + offset + length);
	}
}

bool ModePasses(const NormalizationData &data, size_t mode, uint32_t c) {
	if (c < 0x10000) {
		return (data.bmp_passes[mode][c / 64] >> (c % 64)) & 1;
	}
	return c > 0x10FFFF || ((PassesMask(data, c) >> mode) & 1);
}

bool PassesThrough(const NormalizationData &data, NormalizationForm form, uint32_t c) {
	return ModePasses(data, static_cast<size_t>(form), c);
}

bool StripPasses(const NormalizationData &data, uint32_t c) {
	return ModePasses(data, STRIP_MODE, c);
}

uint32_t PassThroughValue(NormalizationForm form, uint32_t c) {
	return form == NormalizationForm::NFKC_CF && c >= 'A' && c <= 'Z' ? c + ('a' - 'A') : c;
}

template <bool STRIP, class Buffer>
void Decompose(const NormalizationData &data, NormalizationForm form, const uint32_t *input, size_t size,
               Buffer &output) {
	for (size_t i = 0; i < size; i++) {
		auto c = input[i];
		if (c < 0x80) {
			output.push_back(form == NormalizationForm::NFKC_CF && c >= 'A' && c <= 'Z' ? c + ('a' - 'A') : c);
			continue;
		}
		if (IsHangulSyllable(c)) {
			auto index = c - HANGUL_S_BASE;
			output.push_back(HANGUL_L_BASE + index / HANGUL_N_COUNT);
			output.push_back(HANGUL_V_BASE + (index % HANGUL_N_COUNT) / HANGUL_T_COUNT);
			if (index % HANGUL_T_COUNT != 0) {
				output.push_back(HANGUL_T_BASE + index % HANGUL_T_COUNT);
			}
			continue;
		}
		if (c > 0x10FFFF) {
			output.push_back(c);
			continue;
		}
		if (STRIP && IsMark(c)) {
			continue;
		}
		auto &entry = data.Get(c);
		auto flags = entry.ccc_and_flags >> 8;
		switch (form) {
		case NormalizationForm::NFC:
		case NormalizationForm::NFD:
			if (flags & HAS_CANONICAL) {
				AppendMapping<STRIP>(data, entry.canonical, output);
				continue;
			}
			break;
		case NormalizationForm::NFKC:
		case NormalizationForm::NFKD:
			if (flags & HAS_COMPATIBILITY) {
				AppendMapping<STRIP>(data, entry.compatibility, output);
				continue;
			}
			break;
		case NormalizationForm::NFKC_CF:
			if (flags & HAS_CASEFOLD) {
				AppendMapping<STRIP>(data, entry.casefold, output);
				continue;
			}
			if (flags & HAS_CANONICAL) {
				AppendMapping<STRIP>(data, entry.canonical, output);
				continue;
			}
			break;
		}
		output.push_back(c);
	}
}

uint8_t GetCombiningClass(const NormalizationData &data, uint32_t c) {
	if (c < 0x300 || c > 0x10FFFF) {
		return 0;
	}
	return static_cast<uint8_t>(data.Get(c).ccc_and_flags & 0xFF);
}

template <class Buffer>
void CanonicalOrder(const NormalizationData &data, Buffer &text, size_t begin) {
	for (size_t i = begin + 1; i < text.size(); i++) {
		auto current = GetCombiningClass(data, text[i]);
		if (current == 0) {
			continue;
		}
		for (size_t j = i; j > begin; j--) {
			auto previous = GetCombiningClass(data, text[j - 1]);
			if (previous == 0 || previous <= current) {
				break;
			}
			std::swap(text[j - 1], text[j]);
		}
	}
}

uint32_t ComposePair(const NormalizationData &data, uint32_t first, uint32_t second) {
	if (first >= HANGUL_L_BASE && first < HANGUL_L_BASE + HANGUL_L_COUNT && second >= HANGUL_V_BASE &&
	    second < HANGUL_V_BASE + HANGUL_V_COUNT) {
		return HANGUL_S_BASE + ((first - HANGUL_L_BASE) * HANGUL_V_COUNT + (second - HANGUL_V_BASE)) * HANGUL_T_COUNT;
	}
	if (IsHangulSyllable(first) && (first - HANGUL_S_BASE) % HANGUL_T_COUNT == 0 && second > HANGUL_T_BASE &&
	    second < HANGUL_T_BASE + HANGUL_T_COUNT) {
		return first + (second - HANGUL_T_BASE);
	}
	uint32_t lower = 0;
	uint32_t upper = data.composition_count;
	while (lower < upper) {
		auto middle = (lower + upper) / 2;
		auto f = data.composition_first[middle];
		auto s = data.composition_second[middle];
		if (first < f || (first == f && second < s)) {
			upper = middle;
		} else if (first > f || second > s) {
			lower = middle + 1;
		} else {
			return data.composition_result[middle];
		}
	}
	return 0;
}

template <class Buffer>
void Compose(const NormalizationData &data, Buffer &text, size_t begin) {
	if (begin == text.size()) {
		return;
	}
	size_t starter_position = begin;
	uint32_t starter = text[begin];
	uint32_t last_class = GetCombiningClass(data, starter);
	if (last_class != 0) {
		last_class = 256;
	}
	size_t composed_position = begin + 1;
	for (size_t i = begin + 1; i < text.size(); i++) {
		auto c = text[i];
		uint32_t c_class = GetCombiningClass(data, c);
		const bool second = c >= 0x10000 || ((data.bmp_composition_seconds[c / 64] >> (c % 64)) & 1);
		auto composite = c >= data.composition_min_second && second ? ComposePair(data, starter, c) : 0;
		if (composite != 0 && (last_class < c_class || last_class == 0)) {
			text[starter_position] = composite;
			starter = composite;
			continue;
		}
		if (c_class == 0) {
			starter_position = composed_position;
			starter = c;
		}
		last_class = c_class;
		text[composed_position++] = c;
	}
	text.resize(composed_position);
}

template <bool STRIP, class Buffer>
void AppendSegment(const NormalizationData &data, NormalizationForm form, const uint32_t *input, size_t size,
                   Buffer &output) {
	auto begin = output.size();
	Decompose<STRIP>(data, form, input, size, output);
	CanonicalOrder(data, output, begin);
	if (IsComposing(form)) {
		Compose(data, output, begin);
	}
}

IRS_FORCE_INLINE inline uint32_t NextChar(const uint8_t *bytes, size_t size, size_t &position) {
	uint32_t c;
	if (const auto length =
	        irs::utf8_utils::DecodeWellFormed(reinterpret_cast<const char *>(bytes + position), size - position, c)) {
		position += length;
		return c;
	}
	return DecodeUtf8(bytes, size, position);
}

IRS_FORCE_INLINE inline size_t PassingLength(const NormalizationData &data, size_t mode, const uint8_t *bytes,
                                             size_t size, size_t position) {
	const auto lead = bytes[position];
	const auto remaining = size - position;
	if (lead < 0xE0) {
		if (lead < 0xC2 || remaining < 2 || !irs::utf8_utils::IsContinuation(bytes[position + 1])) {
			return 0;
		}
		const auto c = (lead & 0x1Fu) << 6 | (bytes[position + 1] & 0x3Fu);
		return (data.bmp_passes[mode][c / 64] >> (c % 64)) & 1 ? 2 : 0;
	}
	if (lead < 0xF0) {
		if (remaining < 3 || !irs::utf8_utils::IsContinuation(bytes[position + 1]) ||
		    !irs::utf8_utils::IsContinuation(bytes[position + 2])) {
			return 0;
		}
		const auto c = (lead & 0x0Fu) << 12 | (bytes[position + 1] & 0x3Fu) << 6 | (bytes[position + 2] & 0x3Fu);
		return (data.bmp_passes[mode][c / 64] >> (c % 64)) & 1 ? 3 : 0;
	}
	if (remaining < 4 || !irs::utf8_utils::IsContinuation(bytes[position + 1]) ||
	    !irs::utf8_utils::IsContinuation(bytes[position + 2]) || !irs::utf8_utils::IsContinuation(bytes[position + 3])) {
		return 0;
	}
	return (data.unsafe_four_byte_blocks[mode][lead & 0x07] >> (bytes[position + 1] & 0x3F)) & 1 ? 0 : 4;
}

template <bool STRIP, class OnSegment>
bool ScanSegments(const NormalizationData &data, NormalizationForm form, std::string_view input,
                  OnSegment &&on_segment) {
	const auto bytes = reinterpret_cast<const uint8_t *>(input.data());
	const auto size = input.size();
	const auto &unsafe = data.unsafe_leads[STRIP ? STRIP_MODE : static_cast<size_t>(form)];
	const auto passes = [&](uint32_t c) {
		return c == REPLACEMENT_CHARACTER || (STRIP ? StripPasses(data, c) : PassesThrough(data, form, c));
	};
	absl::InlinedVector<uint32_t, 16> segment;
	absl::InlinedVector<uint32_t, 32> normalized;
	size_t safe = 0;
	size_t position = 0;
	const auto mode = STRIP ? STRIP_MODE : static_cast<size_t>(form);
	const bool decomposing = !STRIP && (form == NormalizationForm::NFD || form == NormalizationForm::NFKD);
	const auto decomposition = form == NormalizationForm::NFD ? HAS_CANONICAL : HAS_COMPATIBILITY;
	size_t marks_begin = 0;
	size_t marks_end = ~size_t {0};
	uint32_t marks_class = 0;
	irs::analysis::classify::ByteFinder<true> finder {bytes, size, unsafe};
	while ((position = finder.Next(position)) < size) {
		if (auto length = PassingLength(data, mode, bytes, size, position)) {
			do {
				position += length;
			} while (position < size && bytes[position] >= 0xC2 &&
			         (length = PassingLength(data, mode, bytes, size, position)) != 0);
			continue;
		}
		auto next = position;
		auto c = NextChar(bytes, size, next);
		if (passes(c)) {
			position = next;
			continue;
		}
		if (decomposing) {
			const auto ccc_and_flags = IsHangulSyllable(c) ? 0 : data.Get(c).ccc_and_flags;
			const auto ccc = ccc_and_flags & 0xFF;
			if (ccc != 0 && ((ccc_and_flags >> 8) & decomposition) == 0) {
				if (position != marks_end) {
					marks_begin = position;
					marks_class = 0;
				}
				if (ccc >= marks_class) {
					marks_end = position = next;
					marks_class = ccc;
					continue;
				}
			}
			if (position == marks_end) {
				next = position = marks_begin;
				c = NextChar(bytes, size, next);
			}
		}
		segment.clear();
		auto begin = position;
		if (position > safe) {
			auto start = position - 1;
			while (start > safe && irs::utf8_utils::IsContinuation(bytes[start])) {
				start--;
			}
			auto cursor = start;
			const auto starter = NextChar(bytes, position, cursor);
			if (cursor == position && starter != REPLACEMENT_CHARACTER) {
				segment.push_back(starter);
				begin = start;
			}
		}
		segment.push_back(c);
		while (next < size) {
			auto after = next;
			c = NextChar(bytes, size, after);
			if (passes(c)) {
				break;
			}
			segment.push_back(c);
			next = after;
		}
		normalized.clear();
		AppendSegment<STRIP>(data, form, segment.data(), segment.size(), normalized);
		if (!on_segment(begin, next, normalized)) {
			return false;
		}
		safe = position = next;
	}
	return true;
}

template <bool STRIP>
size_t NormalizeUtf8(NormalizationForm form, std::string_view input, char *output) {
	namespace classify = irs::analysis::classify;
	constexpr size_t BLOCK = 2 * classify::kClassifyBlock;
	const bool fold_ascii = !STRIP && form == NormalizationForm::NFKC_CF;
	const auto bytes = reinterpret_cast<const uint8_t *>(input.data());
	size_t prefix = 0;
	for (; input.size() - prefix >= BLOCK; prefix += BLOCK) {
		auto first = classify::Load(bytes + prefix);
		auto second = classify::Load(bytes + prefix + classify::kClassifyBlock);
		if (classify::MoveMask(std::bit_cast<classify::Cmp>(first | second) < 0) != 0) {
			break;
		}
		if (fold_ascii) {
			first = irs::analysis::casing::CaseConvertAscii<true>(first);
			second = irs::analysis::casing::CaseConvertAscii<true>(second);
		}
		std::memcpy(output + prefix, &first, sizeof(first));
		std::memcpy(output + prefix + classify::kClassifyBlock, &second, sizeof(second));
	}
	if (prefix != 0) {
		--prefix;
		return prefix + NormalizeUtf8<STRIP>(form, input.substr(prefix), output + prefix);
	}
	auto &data = GetData();
	size_t length = 0;
	size_t copied = 0;
	const auto flush = [&](size_t end) {
		if (fold_ascii) {
			absl::ascii_internal::AsciiStrToLower(output + length, input.data() + copied, end - copied);
		} else {
			std::memcpy(output + length, input.data() + copied, end - copied);
		}
		length += end - copied;
	};
	ScanSegments<STRIP>(data, form, input, [&](size_t begin, size_t end, const auto &normalized) {
		flush(begin);
		for (auto mapped : normalized) {
			length += irs::utf8_utils::FromChar32(mapped, output + length);
		}
		copied = end;
		return true;
	});
	flush(input.size());
	return length;
}

} // namespace

void Normalizer::Normalize(NormalizationForm form, const uint32_t *input, size_t size, std::vector<uint32_t> &output) {
	auto &data = GetData();
	output.clear();
	output.reserve(size);
	size_t starter = size;
	size_t position = 0;
	while (position < size) {
		auto c = input[position];
		if (PassesThrough(data, form, c)) {
			starter = position++;
			output.push_back(PassThroughValue(form, c));
			continue;
		}
		size_t begin = position;
		if (starter == position - 1) {
			begin = starter;
			output.pop_back();
		}
		size_t end = position + 1;
		while (end < size && !PassesThrough(data, form, input[end])) {
			end++;
		}
		AppendSegment<false>(data, form, input + begin, end - begin, output);
		position = end;
	}
}

bool Normalizer::IsNormalized(NormalizationForm form, const uint32_t *input, size_t size,
                              std::vector<uint32_t> &scratch) {
	bool ascii = form != NormalizationForm::NFKC_CF;
	for (size_t i = 0; ascii && i < size; i++) {
		ascii = input[i] < 0x80;
	}
	if (ascii) {
		return true;
	}
	Normalize(form, input, size, scratch);
	return absl::c_equal(scratch, std::span {input, size});
}

size_t Normalizer::Normalize(NormalizationForm form, std::string_view input, char *output) {
	return NormalizeUtf8<false>(form, input, output);
}

bool Normalizer::IsNormalized(NormalizationForm form, std::string_view input) {
	if (form == NormalizationForm::NFKC_CF) {
		if (absl::c_any_of(input, absl::ascii_isupper)) {
			return false;
		}
	} else if (irs::utf8_utils::IsAscii(input.data(), input.size())) {
		return true;
	}
	return ScanSegments<false>(GetData(), form, input, [&](size_t begin, size_t end, const auto &normalized) {
		uint8_t encoded[irs::utf8_utils::kMaxCharSize];
		for (auto mapped : normalized) {
			const auto length = irs::utf8_utils::FromChar32(mapped, encoded);
			if (begin + length > end || std::memcmp(input.data() + begin, encoded, length) != 0) {
				return false;
			}
			begin += length;
		}
		return begin == end;
	});
}

size_t Normalizer::StripMarks(std::string_view input, char *output) {
	return NormalizeUtf8<true>(NormalizationForm::NFC, input, output);
}

bool Normalizer::IsInert(NormalizationForm form, uint32_t c) {
	return PassesThrough(GetData(), form, c);
}

bool Normalizer::IsNonspacingMark(uint32_t c) {
	if (c < 0x10000) {
		return (GetData().bmp_nonspacing_marks[c / 64] >> (c % 64)) & 1;
	}
	return RangesContain(nonspacing_marks, nonspacing_marks_count, c);
}

void Normalizer::RemoveNonspacingMarks(std::vector<uint32_t> &text, std::span<const uint32_t> keep) {
	std::erase_if(text, [&](uint32_t c) { return IsNonspacingMark(c) && !absl::c_binary_search(keep, c); });
}

bool Normalizer::HasNfkcBoundaryBefore(uint32_t c) {
	return !RangesContain(nfkc_no_boundary_before, nfkc_no_boundary_before_count, c);
}

uint8_t Normalizer::CombiningClass(uint32_t c) {
	return GetCombiningClass(GetData(), c);
}

} // namespace text
} // namespace duckdb
