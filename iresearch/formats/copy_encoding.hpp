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

std::optional<TextEncoding> CopyOutputEncoding(const std::string &name);

class CopyEncoder {
public:
	explicit CopyEncoder(TextEncoding encoding);

	void Encode(std::string_view input, std::string &out);

private:
	void EncodeComplete(std::string_view data, std::string &out) const;

	const TextEncoding encoding;
	std::string carry;
};

} // namespace duckdb
