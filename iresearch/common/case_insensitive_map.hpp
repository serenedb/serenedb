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

#include <map>
#include <string>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct CaseInsensitiveStringHashFunction {
  using is_transparent = void;

  uint64_t operator()(std::string_view str) const {
    return StringUtil::CIHash(str);
  }
};

struct CaseInsensitiveStringEquality {
  using is_transparent = void;

  bool operator()(std::string_view a, std::string_view b) const {
    return absl::EqualsIgnoreCase(a, b);
  }
};

template<typename T>
using case_insensitive_map_t =
  irs::containers::NodeHashMap<std::string, T,
                               CaseInsensitiveStringHashFunction,
                               CaseInsensitiveStringEquality>;

using case_insensitive_set_t =
  irs::containers::NodeHashSet<std::string, CaseInsensitiveStringHashFunction,
                               CaseInsensitiveStringEquality>;

struct CaseInsensitiveStringCompare {
  using is_transparent = void;

  bool operator()(std::string_view s1, std::string_view s2) const {
    return StringUtil::CILessThan(s1, s2);
  }
};

template<typename T>
using case_insensitive_tree_t =
  std::map<std::string, T, CaseInsensitiveStringCompare>;

// For lookups over a set of STATIC string literals (compile-time arrays): a
// contiguous flat table of non-owning string_views -- no per-element allocation
// and no node indirection, so faster than the node_hash<string> variants above.
// The views must point at storage that outlives the container.
using case_insensitive_set_view_t =
  irs::containers::FlatHashSet<std::string_view,
                               CaseInsensitiveStringHashFunction,
                               CaseInsensitiveStringEquality>;

template<typename T>
using case_insensitive_map_view_t =
  irs::containers::FlatHashMap<std::string_view, T,
                               CaseInsensitiveStringHashFunction,
                               CaseInsensitiveStringEquality>;

struct CaseInsensitivePairHash {
  uint64_t operator()(
    const std::pair<std::string_view, std::string_view>& key) const {
    return CombineHash(StringUtil::CIHash(key.first),
                       StringUtil::CIHash(key.second));
  }
};

struct CaseInsensitivePairEquality {
  bool operator()(
    const std::pair<std::string_view, std::string_view>& a,
    const std::pair<std::string_view, std::string_view>& b) const {
    return absl::EqualsIgnoreCase(a.first, b.first) &&
           absl::EqualsIgnoreCase(a.second, b.second);
  }
};

}  // namespace duckdb
