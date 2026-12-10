//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/formats/copy_encoding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/function/encoding_function.hpp"

#include <optional>
#include <string_view>

namespace duckdb {

std::optional<TextEncoding> CopyOutputEncoding(const string &name);

class CopyEncoder {
public:
	explicit CopyEncoder(TextEncoding encoding);

	void Encode(std::string_view input, string &out);

private:
	void EncodeComplete(std::string_view data, string &out) const;

	const TextEncoding encoding;
	string carry;
};

} // namespace duckdb
