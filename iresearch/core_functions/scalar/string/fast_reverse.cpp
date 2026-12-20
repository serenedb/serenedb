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

#include "iresearch/core_functions/scalar/fast_reverse.hpp"

#include "iresearch/common/helper.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/utils/utf8_grapheme.hpp"

#include <cstring>

namespace duckdb {
namespace {

void ReverseBytes(const char *input, idx_t size, char *output) {
	idx_t i = 0;
	for (; i + 8 <= size; i += 8) {
		uint64_t word;
		memcpy(&word, input + i, 8);
		word = __builtin_bswap64(word);
		memcpy(output + size - i - 8, &word, 8);
	}
	for (; i < size; i++) {
		output[size - i - 1] = input[i];
	}
}

} // namespace

void FastReverse::Reverse(const char *input, idx_t size, char *output) {
	if (irs::utf8_utils::AsciiPrefix(input, size) == size) {
		ReverseBytes(input, size, output);
		return;
	}
	irs::utf8_utils::ForEachGrapheme(input, size, [&](size_t begin, size_t end) {
		if (end - begin == 1) {
			output[size - end] = input[begin];
		} else {
			memcpy(output + size - end, input + begin, end - begin);
		}
	});
}

} // namespace duckdb
