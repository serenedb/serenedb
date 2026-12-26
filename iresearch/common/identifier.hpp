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

#pragma once

#include <absl/hash/hash.h>
#include <absl/strings/str_cat.h>

#include <compare>
#include <concepts>
#include <cstddef>
#include <map>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/common/constants.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

class Identifier {
 public:
  Identifier() = default;
  Identifier(const char* name) : _name{name} {}
  Identifier(std::string name) noexcept : _name{std::move(name)} {}
  Identifier(std::string_view name) : _name{name} {}

  operator std::string_view() const noexcept { return _name; }
  explicit operator const std::string&() const noexcept { return _name; }
  const std::string& GetIdentifierName() const noexcept { return _name; }

  bool empty() const noexcept { return _name.empty(); }
  void clear() noexcept { _name.clear(); }
  size_t size() const noexcept { return _name.size(); }
  const char* c_str() const noexcept { return _name.c_str(); }

  bool StartsWith(std::string_view prefix) const noexcept {
    return _name.starts_with(prefix);
  }
  bool EndsWith(std::string_view suffix) const noexcept {
    return _name.ends_with(suffix);
  }
  hash_t Hash() const { return absl::Hash<std::string_view>{}(_name); }

  friend bool operator==(const Identifier& lhs,
                         const Identifier& rhs) = default;
  friend auto operator<=>(const Identifier& lhs,
                          const Identifier& rhs) = default;
  friend bool operator==(
    const Identifier& lhs,
    const std::convertible_to<std::string_view> auto& rhs) {
    return lhs._name == std::string_view{rhs};
  }

  template<typename H>
  friend H AbslHashValue(H state, const Identifier& name) {
    return H::combine(std::move(state), name._name);
  }
  template<typename Sink>
  friend void AbslStringify(Sink& sink, const Identifier& name) {
    sink.Append(name._name);
  }

 private:
  std::string _name;
};

struct IdentifierNameFormatter {
  void operator()(std::string* out, std::string_view name) const {
    out->append(name);
  }
};

class IdentifierRef {
 public:
  IdentifierRef() = default;
  explicit IdentifierRef(std::string_view name) : _name{name} {}

  const IdentifierRef& GetIdentifierName() const noexcept { return *this; }

  operator std::string() const { return std::string{_name}; }
  operator Identifier() const { return Identifier{_name}; }
  operator std::string_view() const noexcept { return _name; }

 private:
  std::string_view _name;
};

std::string operator+(const Identifier& lhs,
                      const std::convertible_to<std::string_view> auto& rhs) {
  return absl::StrCat(lhs, std::string_view{rhs});
}
template<typename T>
  requires(std::convertible_to<T, std::string_view> &&
           !std::same_as<T, Identifier>)
std::string operator+(const T& lhs, const Identifier& rhs) {
  return absl::StrCat(std::string_view{lhs}, rhs);
}
inline std::string operator+(const Identifier& lhs, char rhs) {
  return absl::StrCat(lhs, std::string_view{&rhs, 1});
}
inline std::string operator+(char lhs, const Identifier& rhs) {
  return absl::StrCat(std::string_view{&lhs, 1}, rhs);
}

struct IdentifierHashFunction {
  using is_transparent = void;

  size_t operator()(std::string_view name) const {
    return absl::Hash<std::string_view>{}(name);
  }
};

struct IdentifierEquality {
  using is_transparent = void;

  bool operator()(std::string_view lhs, std::string_view rhs) const {
    return lhs == rhs;
  }
};

struct IdentifierCompare {
  using is_transparent = void;

  bool operator()(std::string_view lhs, std::string_view rhs) const {
    return lhs < rhs;
  }
};

template<typename T>
using identifier_map_t =
  irs::containers::FlatHashMap<Identifier, T, IdentifierHashFunction,
                               IdentifierEquality>;

using identifier_set_t =
  irs::containers::FlatHashSet<Identifier, IdentifierHashFunction,
                               IdentifierEquality>;

template<typename T>
using identifier_tree_t = std::map<Identifier, T, IdentifierCompare>;

inline std::vector<std::string> IdentifiersToStrings(
  const std::vector<Identifier>& identifiers) {
  return {identifiers.begin(), identifiers.end()};
}

inline std::vector<Identifier> StringsToIdentifiers(
  const std::vector<std::string>& strings) {
  return {strings.begin(), strings.end()};
}

}  // namespace duckdb
