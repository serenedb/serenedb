//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/string_map_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/utils/containers/table_hash.hpp"

#include <absl/strings/match.h>

namespace duckdb {

struct StringHash {
	std::size_t operator()(const string_t &k) const {
		return irs::containers::TableHash(k);
	}
};

struct StringEquality {
	bool operator()(const string_t &a, const string_t &b) const {
		return Equals::Operation(a, b);
	}
};

struct StringCIHash {
	std::size_t operator()(const string_t &k) const {
		return StringUtil::CIHash(k.GetData(), k.GetSize());
	}
};

struct StringCIEquality {
	bool operator()(const string_t &a, const string_t &b) const {
		return absl::EqualsIgnoreCase(a.AsView(), b.AsView());
	}
};

template <typename T>
using string_map_t = irs::containers::NodeHashMap<string_t, T, StringHash, StringEquality>;

using string_set_t = irs::containers::NodeHashSet<string_t, StringHash, StringEquality>;

template <typename T>
using case_insensitive_string_map_t = irs::containers::NodeHashMap<string_t, T, StringCIHash, StringCIEquality>;

using case_insensitive_string_set_t = irs::containers::NodeHashSet<string_t, StringCIHash, StringCIEquality>;

} // namespace duckdb
