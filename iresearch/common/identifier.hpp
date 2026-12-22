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

//! An Identifier represents a SQL identifier (e.g. a column name, table name, alias, ...).
//! Internally the identifier is stored as-is (preserving the original casing), but all comparisons,
//! hashing and ordering are case-insensitive.
class Identifier {
public:
	Identifier() = default;
	//! Construction from a string literal is implicit: literals in the source are identifiers by intent.
	Identifier(const char *str) : value(str) { // NOLINT: implicit conversion from literals is intentional
	}
	//! Construction from a runtime string is explicit: an Identifier carries case-insensitive semantics, so
	//! promoting a runtime string must be a deliberate choice at the call site.
	explicit Identifier(const std::string &str) : value(str) {
	}
	explicit Identifier(std::string &&str) : value(std::move(str)) {
	}
	//! Construction from a string view is also explicit to be safe
	explicit Identifier(const std::string_view str) : value(str) {
	}

	//! Named constructors for well-known identifiers
	static Identifier DefaultSchema() {
		return Identifier(DEFAULT_SCHEMA);
	}
	static Identifier InvalidSchema() {
		return Identifier(INVALID_SCHEMA);
	}
	static Identifier InvalidCatalog() {
		return Identifier(INVALID_CATALOG);
	}
	static Identifier SystemCatalog() {
		return Identifier(SYSTEM_CATALOG);
	}
	static Identifier TempCatalog() {
		return Identifier(TEMP_CATALOG);
	}

	//! Conversion back to a string is explicit: it discards the case-insensitive semantics, so callers must opt in
	//! (use GetIdentifierName() for the raw value). Keeping this explicit is what makes the Identifier type safe.
	explicit operator const std::string &() const {
		return value;
	}

	//! The raw underlying string (preserving original casing)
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

	//! Whether the identifier starts with the given prefix (case-insensitive)
	bool StartsWith(std::string_view prefix) const {
		return absl::StartsWithIgnoreCase(value, prefix);
	}

	//! Whether the identifier ends with the given suffix (case-insensitive)
	bool EndsWith(std::string_view suffix) const {
		return absl::EndsWithIgnoreCase(value, suffix);
	}

	template <typename H>
	friend H AbslHashValue(H state, const Identifier &id) {
		return H::combine(std::move(state), StringUtil::CIHash(id.value));
	}

	//! Equality (case-insensitive)
	friend bool operator==(const Identifier &a, const Identifier &b) {
		return absl::EqualsIgnoreCase(a.value, b.value);
	}
	friend bool operator==(const Identifier &a, const std::convertible_to<std::string_view> auto &b) {
		return absl::EqualsIgnoreCase(a.value, b);
	}

	//! Ordering (case-insensitive)
	friend bool operator<(const Identifier &a, const Identifier &b) {
		return StringUtil::CILessThan(a.value, b.value);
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

//! Generate an internal name: the given prefix followed by a random UUID
Identifier GenerateInternalName(const char *prefix);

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

inline std::string_view IdentifierView(const Identifier &id) {
	return id.GetIdentifierName();
}
inline std::string_view IdentifierView(const std::convertible_to<std::string_view> auto &name) {
	return name;
}

struct IdentifierHashFunction {
	using is_transparent = void;

	IdentifierHashFunction() = default;
	explicit IdentifierHashFunction(bool case_sensitive_p) : case_sensitive(case_sensitive_p) {
	}

	uint64_t operator()(const auto &id) const {
		const auto name = IdentifierView(id);
		return case_sensitive ? absl::Hash<std::string_view>()(name) : StringUtil::CIHash(name);
	}

	bool case_sensitive = false;
};

struct IdentifierEquality {
	using is_transparent = void;

	IdentifierEquality() = default;
	explicit IdentifierEquality(bool case_sensitive_p) : case_sensitive(case_sensitive_p) {
	}

	bool operator()(const auto &a, const auto &b) const {
		return case_sensitive ? IdentifierView(a) == IdentifierView(b)
		                      : absl::EqualsIgnoreCase(IdentifierView(a), IdentifierView(b));
	}

	bool case_sensitive = false;
};

struct IdentifierCompare {
	using is_transparent = void;

	IdentifierCompare() = default;
	explicit IdentifierCompare(bool case_sensitive_p) : case_sensitive(case_sensitive_p) {
	}

	bool operator()(const auto &a, const auto &b) const {
		return case_sensitive ? IdentifierView(a) < IdentifierView(b)
		                      : StringUtil::CILessThan(IdentifierView(a), IdentifierView(b));
	}

	bool case_sensitive = false;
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

//! Helper to convert a vector of (raw) strings to a vector of identifiers (to be removed at the end of the rework)
inline std::vector<Identifier> StringsToIdentifiers(const std::vector<std::string> &strings) {
	std::vector<Identifier> result;
	result.reserve(strings.size());
	for (auto &str : strings) {
		result.emplace_back(str);
	}
	return result;
}

//! Identifier-aware overloads of the invalid-catalog/schema checks. These live here (rather than next to the
//! string versions in constants.hpp) because constants.hpp is a dependency of this header.
inline bool IsInvalidCatalog(const Identifier &catalog) {
	return catalog.empty();
}
inline bool IsInvalidSchema(const Identifier &schema) {
	return schema.empty();
}

} // namespace duckdb
