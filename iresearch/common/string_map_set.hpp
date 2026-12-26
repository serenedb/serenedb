////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/match.h>

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct StringHash {
  std::size_t operator()(const string_t& k) const { return Hash(k); }
};

struct StringCIHash {
  std::size_t operator()(const string_t& k) const {
    return StringUtil::CIHash(k.GetData(), k.GetSize());
  }
};

struct StringCIEquality {
  bool operator()(const string_t& a, const string_t& b) const {
    return absl::EqualsIgnoreCase(a.AsView(), b.AsView());
  }
};

template<typename T>
using string_map_t = irs::containers::NodeHashMap<string_t, T, StringHash>;

using string_set_t = irs::containers::NodeHashSet<string_t, StringHash>;

template<typename T>
using case_insensitive_string_map_t =
  irs::containers::NodeHashMap<string_t, T, StringCIHash, StringCIEquality>;

using case_insensitive_string_set_t =
  irs::containers::NodeHashSet<string_t, StringCIHash, StringCIEquality>;

}  // namespace duckdb
