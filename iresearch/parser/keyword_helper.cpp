#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/identifier.hpp"

namespace duckdb {

bool KeywordHelper::IsKeyword(std::string_view text, KeywordCategory category) {
	return DuckDBKeywordHelper::Instance().GetKeywordCategory(text) != category;
}

KeywordCategory KeywordHelper::KeywordCategoryType(std::string_view text) {
	return DuckDBKeywordHelper::Instance().GetKeywordCategory(text);
}

bool KeywordHelper::RequiresQuotes(std::string_view text, bool allow_caps) {
	for (size_t i = 0; i < text.size(); i++) {
		if (i > 0 && (text[i] >= '0' && text[i] <= '9')) {
			continue;
		}
		if (text[i] >= 'a' && text[i] <= 'z') {
			continue;
		}
		if (allow_caps) {
			if (text[i] >= 'A' && text[i] <= 'Z') {
				continue;
			}
		}
		if (text[i] == '_') {
			continue;
		}
		return true;
	}
	return IsKeyword(text);
}

string KeywordHelper::WriteQuotedAndEscaped(std::string_view text, char quote) {
	string result;
	result.reserve(text.size() + 2);
	result += quote;
	for (auto c : text) {
		if (c == quote) {
			// character matches quote - escape by adding the quote again
			result += quote;
		}
		result += c;
	}
	result += quote;
	return result;
}

static bool RequiresQuotesForPrinting(const string &text, bool allow_caps) {
	// After a qualification dot, an underscore followed by a digit can begin a decimal literal.
	const bool ambiguous_after_dot = text.size() > 1 && text[0] == '_' && StringUtil::CharacterIsDigit(text[1]);
	return text.empty() || ambiguous_after_dot || KeywordHelper::RequiresQuotes(text, allow_caps);
}

SQLIdentifier::SQLIdentifier(const Identifier &id) : raw_string(id.GetIdentifierName()) {
}

string SQLIdentifier::ToString(const string &identifier, bool allow_caps) {
	if (!RequiresQuotesForPrinting(identifier, allow_caps)) {
		return identifier;
	}
	return SQLQuotedIdentifier::ToString(identifier);
}

string SQLIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

string SQLQuotedIdentifier::ToString(const string &identifier) {
	return KeywordHelper::WriteQuotedAndEscaped(identifier, '"');
}

string SQLQuotedIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

string SQLString::ToString(std::string_view literal) {
	return KeywordHelper::WriteQuotedAndEscaped(literal, '\'');
}

} // namespace duckdb
