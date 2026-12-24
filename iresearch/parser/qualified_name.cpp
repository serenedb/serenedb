#include "iresearch/parser/qualified_name.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/planner/binding_alias.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"

namespace duckdb {

void QualifiedName::Serialize(Serializer &serializer) const {
	serializer.WritePropertyWithDefault<std::vector<Identifier>>(100, "path", path);
}

QualifiedName QualifiedName::Deserialize(Deserializer &deserializer) {
	QualifiedName result;
	result.path = deserializer.ReadPropertyWithDefault<std::vector<Identifier>>(100, "path");
	return result;
}

std::string QualifiedName::QualificationToString(QualifiedNameToStringMode mode) const {
	std::string result;
	// render every qualification component (the path can hold a nested schema chain)
	for (idx_t i = 0; i + 1 < path.size(); i++) {
		auto &component = path[i];
		if (component.empty()) {
			continue;
		}
		if (mode == QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA && main_is_default && result.empty() &&
		    i + 2 == path.size() && component == DEFAULT_SCHEMA) {
			// the only qualification is the default schema - hide it
			continue;
		}
		absl::StrAppend(&result, SQLIdentifier::ToString(component), ".");
	}
	return result;
}

std::string QualifiedName::ToString(QualifiedNameToStringMode mode) const {
	if (path.empty()) {
		return {};
	}
	auto result = QualificationToString(mode);
	result += SQLIdentifier::ToString(Name());
	return result;
}

//! This parses a superset of the strings that the actual SQL parser accepts: it allows whitespace, most special
//! characters like ()'- and keywords without requiring double quotes. It only requires double quotes around .
//! characters and doubled double quotes (which collapse into a single double quote). It's only possible to fully
//! double quote a component or not quote it at all.
namespace {

enum class ComponentsError : uint8_t {
	None,
	UnterminatedQuote,
	EmptyQuotedIdentifier,
	CharacterAfterQuote,
	QuoteInComponent,
};

ComponentsError ParseComponentsInto(std::string_view input, IdentifierCaseMode mode, std::vector<Identifier> &result) {
	idx_t idx = 0;
	while (idx < input.size()) {
		std::string entry;
		if (input[idx] == '"') {
			if (!StringUtil::TryParseQuotedString(input, idx, entry)) {
				return ComponentsError::UnterminatedQuote;
			}
			if (entry.empty()) {
				return ComponentsError::EmptyQuotedIdentifier;
			}
			if (idx < input.size() && input[idx] != '.') {
				return ComponentsError::CharacterAfterQuote;
			}
		} else {
			for (; idx < input.size() && input[idx] != '.'; idx++) {
				if (input[idx] == '"') {
					return ComponentsError::QuoteInComponent;
				}
				entry += input[idx];
			}
			if (mode == IdentifierCaseMode::LOWERCASE) {
				entry = absl::AsciiStrToLower(entry);
			} else if (mode == IdentifierCaseMode::UPPERCASE) {
				entry = absl::AsciiStrToUpper(entry);
			}
		}
		result.emplace_back(std::move(entry));
		if (idx < input.size()) {
			idx++;
		}
	}
	return ComponentsError::None;
}

} // namespace

std::vector<Identifier> QualifiedName::ParseComponents(std::string_view input, IdentifierCaseMode mode) {
	std::vector<Identifier> result;
	switch (ParseComponentsInto(input, mode, result)) {
	case ComponentsError::None:
		break;
	case ComponentsError::UnterminatedQuote:
		throw ParserException("Unterminated quote in qualified name! (input: %s)", input);
	case ComponentsError::EmptyQuotedIdentifier:
		throw ParserException("Zero-length delimited identifier in qualified name! (input: %s)", input);
	case ComponentsError::CharacterAfterQuote:
		throw ParserException("Unexpected character after a quoted identifier in a qualified name! (input: %s)", input);
	case ComponentsError::QuoteInComponent:
		throw ParserException("Unexpected quote in the middle of a qualified name component! (input: %s)", input);
	}
	return result;
}

bool QualifiedName::TryParseComponents(std::string_view input, std::vector<Identifier> &result,
                                       IdentifierCaseMode mode) {
	return ParseComponentsInto(input, mode, result) == ComponentsError::None;
}

hash_t QualifiedName::Hash() const {
	// hash the full path - the qualification can be deeper than [catalog, schema]
	hash_t result = duckdb::Hash<idx_t>(path.size());
	for (auto &component : path) {
		result = CombineHash(result, component.Hash());
	}
	return result;
}

bool QualifiedName::operator==(const QualifiedName &rhs) const {
	// compare the full path - the qualification can be deeper than [catalog, schema]
	if (path.size() != rhs.path.size()) {
		return false;
	}
	for (idx_t i = 0; i < path.size(); i++) {
		if (path[i] != rhs.path[i]) {
			return false;
		}
	}
	return true;
}

bool QualifiedName::operator!=(const QualifiedName &rhs) const {
	return !(*this == rhs);
}

QualifiedName QualifiedName::Parse(std::string_view input, IdentifierCaseMode mode) {
	return FromPath(ParseComponents(input, mode));
}

QualifiedColumnName::QualifiedColumnName() {
}
QualifiedColumnName::QualifiedColumnName(Identifier column_p) : column(std::move(column_p)) {
}
QualifiedColumnName::QualifiedColumnName(Identifier table_p, Identifier column_p)
    : table(std::move(table_p)), column(std::move(column_p)) {
}
QualifiedColumnName::QualifiedColumnName(const BindingAlias &alias, Identifier column_p)
    : catalog(alias.GetCatalog()), schema(alias.GetSchema()), table(alias.GetAlias()), column(std::move(column_p)) {
}

std::string QualifiedColumnName::ToString() const {
	return absl::StrCat(catalog.empty() ? std::string() : SQLIdentifier::ToString(catalog), catalog.empty() ? "" : ".",
	                    schema.empty() ? std::string() : SQLIdentifier::ToString(schema), schema.empty() ? "" : ".",
	                    table.empty() ? std::string() : SQLIdentifier::ToString(table), table.empty() ? "" : ".",
	                    SQLIdentifier::ToString(column));
}

std::string QualifiedColumnName::ToDisplayString() const {
	return absl::StrCat(catalog.empty() ? std::string() : SQLQuotedIdentifier::ToString(catalog),
	                    catalog.empty() ? "" : ".", schema.empty() ? std::string() : SQLQuotedIdentifier::ToString(schema),
	                    schema.empty() ? "" : ".", table.empty() ? std::string() : SQLQuotedIdentifier::ToString(table),
	                    table.empty() ? "" : ".", SQLQuotedIdentifier::ToString(column));
}

bool QualifiedColumnName::IsQualified() const {
	return !catalog.empty() || !schema.empty() || !table.empty();
}

bool QualifiedColumnName::operator==(const QualifiedColumnName &rhs) const {
	return catalog == rhs.catalog && schema == rhs.schema && table == rhs.table && column == rhs.column;
}

} // namespace duckdb
