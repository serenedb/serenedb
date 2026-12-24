//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/identifier.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include <string>
#include "iresearch/common/string_util.hpp"
#include <map>
#include <vector>

#include <absl/hash/hash.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <concepts>
#include <string_view>

namespace duckdb {

class Identifier {
public:
	Identifier() = default;
	Identifier(const char *str) : value(str) { // NOLINT
	}
	Identifier(std::string str) noexcept : value(std::move(str)) { // NOLINT
	}
	Identifier(std::string_view str) : value(str) { // NOLINT
	}

	operator std::string_view() const noexcept { // NOLINT
		return value;
	}
	explicit operator const std::string &() const {
		return value;
	}

	const std::string &GetIdentifierName() const {
		return value;
	}

	bool empty() const { // NOLINT: match std::string interface
		return value.empty();
	}
	void clear() { // NOLINT: match std::string interface
		value.clear();
	}
	idx_t size() const { // NOLINT: match std::string interface
		return value.size();
	}
	const char *c_str() const { // NOLINT: match std::string interface
		return value.c_str();
	}

	bool StartsWith(std::string_view prefix) const {
		return value.starts_with(prefix);
	}

	bool EndsWith(std::string_view suffix) const {
		return value.ends_with(suffix);
	}

	hash_t Hash() const {
		return absl::Hash<std::string_view>()(value);
	}

	friend bool operator==(const Identifier &a, const Identifier &b) = default;
	friend auto operator<=>(const Identifier &a, const Identifier &b) = default;
	friend bool operator==(const Identifier &a, const std::convertible_to<std::string_view> auto &b) {
		return a.value == std::string_view(b);
	}

	template <typename H>
	friend H AbslHashValue(H state, const Identifier &identifier) {
		return H::combine(std::move(state), identifier.value);
	}

private:
	std::string value;
};

struct IdentifierNameFormatter {
	void operator()(std::string *out, const Identifier &identifier) const {
		out->append(identifier.GetIdentifierName());
	}
};

class IdentifierRef {
public:
	IdentifierRef() = default;
	explicit IdentifierRef(std::string_view value_p) : value(value_p) {
	}

	const IdentifierRef &GetIdentifierName() const {
		return *this;
	}

	operator std::string() const { // NOLINT: allow implicit conversion to string
		return std::string(value);
	}

	operator Identifier() const { // NOLINT: allow implicit conversion to Identifier
		return Identifier(value);
	}

	operator std::string_view() const { // NOLINT: allow implicit conversion to std::string_view
		return value;
	}

private:
	std::string_view value;
};

//! String concatenation (std::operator+ is a template and cannot use the implicit conversion, so we provide our own)
inline std::string operator+(const Identifier &a, const std::string &b) {
	return absl::StrCat(a.GetIdentifierName(), b);
}
inline std::string operator+(const std::string &a, const Identifier &b) {
	return absl::StrCat(a, b.GetIdentifierName());
}
inline std::string operator+(const Identifier &a, const char *b) {
	return absl::StrCat(a.GetIdentifierName(), b);
}
inline std::string operator+(const char *a, const Identifier &b) {
	return absl::StrCat(a, b.GetIdentifierName());
}
inline std::string operator+(const Identifier &a, const Identifier &b) {
	return absl::StrCat(a.GetIdentifierName(), b.GetIdentifierName());
}
inline std::string operator+(const Identifier &a, char b) {
	return absl::StrCat(a.GetIdentifierName(), std::string_view(&b, 1));
}
inline std::string operator+(char a, const Identifier &b) {
	return absl::StrCat(std::string_view(&a, 1), b.GetIdentifierName());
}

//! Appending an identifier to a string appends the raw name
inline std::string &operator+=(std::string &a, const Identifier &b) {
	a += b.GetIdentifierName();
	return a;
}

struct IdentifierHashFunction {
	using is_transparent = void;

	uint64_t operator()(std::string_view name) const {
		return absl::Hash<std::string_view>()(name);
	}
};

struct IdentifierEquality {
	using is_transparent = void;

	bool operator()(std::string_view a, std::string_view b) const {
		return a == b;
	}
};

struct IdentifierCompare {
	using is_transparent = void;

	bool operator()(std::string_view a, std::string_view b) const {
		return a < b;
	}
};

template <typename T>
using identifier_map_t = irs::containers::NodeHashMap<Identifier, T, IdentifierHashFunction, IdentifierEquality>;

using identifier_set_t = irs::containers::NodeHashSet<Identifier, IdentifierHashFunction, IdentifierEquality>;

template <typename T>
using identifier_tree_t = std::map<Identifier, T, IdentifierCompare>;

//! Helper to convert a vector of identifiers to a vector of (raw) strings (for interop with string-based APIs)
inline std::vector<std::string> IdentifiersToStrings(const std::vector<Identifier> &identifiers) {
	std::vector<std::string> result;
	result.reserve(identifiers.size());
	for (auto &identifier : identifiers) {
		result.push_back(identifier.GetIdentifierName());
	}
	return result;
}

inline std::vector<Identifier> StringsToIdentifiers(const std::vector<std::string> &strings) {
	std::vector<Identifier> result;
	result.reserve(strings.size());
	for (auto &str : strings) {
		result.emplace_back(str);
	}
	return result;
}

} // namespace duckdb
