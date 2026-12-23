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
#include <array>
#include <map>
#include <span>
#include <vector>

#include <absl/container/inlined_vector.h>
#include <absl/hash/hash.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <concepts>
#include <string_view>

namespace duckdb {

enum class NameCase : uint8_t {
	Exact,
	Any,
};

inline std::span<const NameCase> NamePasses(NameCase rule) {
	static constexpr std::array kPasses {NameCase::Exact, NameCase::Any};
	return std::span(kPasses).first(rule == NameCase::Any ? 2 : 1);
}

//! An Identifier represents a SQL identifier (e.g. a column name, table name, alias, ...).
class Identifier {
public:
	Identifier() = default;
	//! Construction from a string literal is implicit: literals in the source are identifiers by intent.
	Identifier(const char *str) : value(str) { // NOLINT: implicit conversion from literals is intentional
	}
	//! Construction from a runtime string is explicit: promoting a runtime string to a name must be a deliberate
	//! choice at the call site.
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

	//! Conversion back to a string is explicit (use GetIdentifierName() for the raw value)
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

	hash_t Hash() const {
		return absl::Hash<std::string_view>()(value);
	}

	friend bool operator==(const Identifier &a, const Identifier &b) {
		return a.value == b.value;
	}
	friend bool operator==(const Identifier &a, const std::convertible_to<std::string_view> auto &b) {
		return a.value == std::string_view(b);
	}

	friend bool operator<(const Identifier &a, const Identifier &b) {
		return a.value < b.value;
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

	bool case_sensitive = true;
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

	bool case_sensitive = true;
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

	bool case_sensitive = true;
};

template <typename T>
using identifier_map_t = irs::containers::NodeHashMap<Identifier, T, IdentifierHashFunction, IdentifierEquality>;

using identifier_set_t = irs::containers::NodeHashSet<Identifier, IdentifierHashFunction, IdentifierEquality>;

template <typename T>
using identifier_tree_t = std::map<Identifier, T, IdentifierCompare>;

inline bool SameInAnyCase(const auto &a, const auto &b) {
	return absl::EqualsIgnoreCase(IdentifierView(a), IdentifierView(b));
}

inline bool SameName(const auto &a, const auto &b, NameCase rule) {
	return rule == NameCase::Exact ? IdentifierView(a) == IdentifierView(b) : SameInAnyCase(a, b);
}

struct AnyCaseNameHash {
	using is_transparent = void;

	uint64_t operator()(const auto &name) const {
		return StringUtil::CIHash(IdentifierView(name));
	}
};

struct AnyCaseNameEqual {
	using is_transparent = void;

	bool operator()(const auto &a, const auto &b) const {
		return SameInAnyCase(a, b);
	}
};

struct AnyCaseNameLess {
	using is_transparent = void;

	bool operator()(const auto &a, const auto &b) const {
		return StringUtil::CILessThan(IdentifierView(a), IdentifierView(b));
	}
};

template <typename T>
using AnyCaseNameMap = irs::containers::NodeHashMap<Identifier, T, AnyCaseNameHash, AnyCaseNameEqual>;

using AnyCaseNameSet = irs::containers::NodeHashSet<Identifier, AnyCaseNameHash, AnyCaseNameEqual>;

template <typename T>
using AnyCaseNameTree = std::map<Identifier, T, AnyCaseNameLess>;

template <typename T>
class QueryNames {
public:
	using Entry = std::pair<const Identifier, T>;

	explicit QueryNames(bool case_sensitive = false)
	    : _names(0, IdentifierHashFunction(case_sensitive), IdentifierEquality(case_sensitive)) {
	}

	bool Add(const Identifier &name, T value) {
		const auto [entry, added] = _names.try_emplace(name, std::move(value));
		return added || (entry->first != name && _other_spellings.try_emplace(name, std::move(value)).second);
	}

	void Set(const Identifier &name, T value) {
		const auto [entry, added] = _names.try_emplace(name, std::move(value));
		if (!added) {
			(entry->first == name ? entry->second : _other_spellings[name]) = std::move(value);
		}
	}

	const Entry *Find(const auto &name, NameCase rule) const {
		const auto entry = _names.find(name);
		if (entry == _names.end()) {
			return nullptr;
		}
		if (entry->first == name) {
			return &*entry;
		}
		if (const auto other = _other_spellings.find(name); other != _other_spellings.end()) {
			return &*other;
		}
		return rule == NameCase::Any ? &*entry : nullptr;
	}

private:
	identifier_map_t<T> _names;
	identifier_map_t<T> _other_spellings;
};

class NameUnion {
public:
	std::vector<idx_t> Add(std::span<const Identifier> names);

	const std::vector<Identifier> &Names() const {
		return _names;
	}

private:
	std::vector<Identifier> _names;
	AnyCaseNameMap<absl::InlinedVector<idx_t, 1>> _positions;
};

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
