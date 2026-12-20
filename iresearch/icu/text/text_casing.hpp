//===----------------------------------------------------------------------===//
//                         DuckDB
//
// text_casing.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/icu/text/text_locale.hpp"

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace duckdb {
namespace text {

enum class CaseFolding : uint8_t { DEFAULT, TURKIC };

enum class CaseMapping : uint8_t { NONE, LOWER, UPPER, FOLD, SIMPLE_LOWER, SIMPLE_UPPER };

class CaseMap {
public:
	static void ToLower(CaseLocale locale, const uint32_t *input, size_t size, std::vector<uint32_t> &output);
	static void ToLower(CaseLocale locale, const uint32_t *text, size_t size, size_t begin, size_t end,
	                    std::vector<uint32_t> &output);
	static void ToUpper(CaseLocale locale, const uint32_t *input, size_t size, std::vector<uint32_t> &output);
	static void Fold(CaseFolding folding, const uint32_t *input, size_t size, std::vector<uint32_t> &output);

	static constexpr size_t FOLD_BLOCK = 32;
	static constexpr size_t FoldBound(size_t size) {
		return 3 * size + FOLD_BLOCK;
	}
	static size_t Fold(std::string_view input, char *output);
	static size_t Fold(std::string_view input, char *output, bool &expanded);

	static uint32_t SimpleLower(uint32_t c);
	static uint32_t SimpleUpper(uint32_t c);

	static bool IsCaseIgnorable(uint32_t c);
	static bool IsInvariant(CaseMapping mapping, CaseLocale locale, CaseFolding folding, uint32_t c);
};

} // namespace text
} // namespace duckdb
