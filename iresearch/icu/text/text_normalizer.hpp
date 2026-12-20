//===----------------------------------------------------------------------===//
//                         DuckDB
//
// text_normalizer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/utf8_utils.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

namespace duckdb {
namespace text {

enum class NormalizationForm : uint8_t { NFC, NFD, NFKC, NFKD, NFKC_CF };

enum class Normality : uint8_t { CLEAN, NORMALIZED, DENORMALIZED };

class Normalizer {
public:
	static void Normalize(NormalizationForm form, const uint32_t *input, size_t size, std::vector<uint32_t> &output);
	static bool IsNormalized(NormalizationForm form, const uint32_t *input, size_t size,
	                         std::vector<uint32_t> &scratch);
	static bool IsInert(NormalizationForm form, uint32_t c);

	static constexpr size_t Utf8Bound(NormalizationForm form, size_t size) {
		return size * (form == NormalizationForm::NFC || form == NormalizationForm::NFD ? 3 : 11);
	}
	static size_t Normalize(NormalizationForm form, std::string_view input, char *output);
	IRS_FORCE_INLINE static bool IsNormalized(NormalizationForm form, std::string_view input) {
		return (form != NormalizationForm::NFKC_CF && irs::utf8_utils::IsAscii(input.data(), input.size())) ||
		       GetNormality(form, input) != Normality::DENORMALIZED;
	}
	static Normality GetNormality(NormalizationForm form, std::string_view input);

	static constexpr size_t StripMarksBound(size_t size) {
		return 2 * size;
	}
	static size_t StripMarks(std::string_view input, char *output);

	static void RemoveNonspacingMarks(std::vector<uint32_t> &text, std::span<const uint32_t> keep = {});
	static bool IsNonspacingMark(uint32_t c);

	static bool HasNfkcBoundaryBefore(uint32_t c);
	static uint8_t CombiningClass(uint32_t c);
};

} // namespace text
} // namespace duckdb
