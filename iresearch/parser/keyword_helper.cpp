#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/identifier.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>

namespace duckdb {

namespace {

bool RequiresQuotesForPrinting(std::string_view text) {
	// After a qualification dot, an underscore followed by a digit can begin a decimal literal.
	const bool ambiguous_after_dot = text.size() > 1 && text[0] == '_' && absl::ascii_isdigit(text[1]);
	return text.empty() || ambiguous_after_dot || KeywordHelper::RequiresQuotes(text);
}

} // namespace

bool KeywordHelper::IsKeyword(std::string_view text, KeywordCategory category) {
	return DuckDBKeywordHelper::Instance().GetKeywordCategory(text) != category;
}

KeywordCategory KeywordHelper::KeywordCategoryType(std::string_view text) {
	return DuckDBKeywordHelper::Instance().GetKeywordCategory(text);
}

bool KeywordHelper::RequiresQuotes(std::string_view text) {
	for (size_t i = 0; i < text.size(); i++) {
		if (i > 0 && (text[i] >= '0' && text[i] <= '9')) {
			continue;
		}
		if (text[i] >= 'a' && text[i] <= 'z') {
			continue;
		}
		if (text[i] == '_') {
			continue;
		}
		return true;
	}
	return IsKeyword(text);
}

void KeywordHelper::AppendQuotedAndEscaped(std::string *out, std::string_view text, char quote) {
	*out += quote;
	for (auto c : text) {
		if (c == quote) {
			// character matches quote - escape by adding the quote again
			*out += quote;
		}
		*out += c;
	}
	*out += quote;
}

std::string KeywordHelper::WriteQuotedAndEscaped(std::string_view text, char quote) {
	std::string result;
	result.reserve(text.size() + 2);
	AppendQuotedAndEscaped(&result, text, quote);
	return result;
}

std::string SQLIdentifier::ToString(std::string_view identifier) {
	if (!RequiresQuotesForPrinting(identifier)) {
		return std::string(identifier);
	}
	return SQLQuotedIdentifier::ToString(identifier);
}

std::string SQLIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

std::string SQLQuotedIdentifier::ToString(std::string_view identifier) {
	return KeywordHelper::WriteQuotedAndEscaped(identifier, '"');
}

std::string SQLQuotedIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

std::string SQLBuiltinFunction::ToString(const Identifier &name) {
	auto &text = name.GetIdentifierName();
	return RequiresQuotesForPrinting(absl::AsciiStrToLower(text)) ? SQLQuotedIdentifier::ToString(text) : text;
}

std::string SQLString::ToString(std::string_view literal) {
	return KeywordHelper::WriteQuotedAndEscaped(literal, '\'');
}

void SQLIdentifierFormatter::operator()(std::string *out, std::string_view identifier) const {
	if (RequiresQuotesForPrinting(identifier)) {
		KeywordHelper::AppendQuotedAndEscaped(out, identifier, '"');
	} else {
		out->append(identifier);
	}
}

void SQLIdentifierFormatter::operator()(std::string *out, const Identifier &identifier) const {
	(*this)(out, identifier.GetIdentifierName());
}

std::string IdentifierPathToSQL(const std::vector<Identifier> &path) {
	return absl::StrJoin(path, ".", SQLIdentifierFormatter());
}

void SQLStringFormatter::operator()(std::string *out, std::string_view literal) const {
	KeywordHelper::AppendQuotedAndEscaped(out, literal, '\'');
}

void SQLStringFormatter::operator()(std::string *out, const Identifier &literal) const {
	(*this)(out, literal.GetIdentifierName());
}

} // namespace duckdb
