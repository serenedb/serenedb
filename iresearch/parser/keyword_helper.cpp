#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/identifier.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

namespace {

bool RequiresQuotesForPrinting(std::string_view text, bool allow_caps) {
	// After a qualification dot, an underscore followed by a digit can begin a decimal literal.
	const bool ambiguous_after_dot = text.size() > 1 && text[0] == '_' && StringUtil::CharacterIsDigit(text[1]);
	return text.empty() || ambiguous_after_dot || KeywordHelper::RequiresQuotes(text, allow_caps);
}

} // namespace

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

void KeywordHelper::AppendQuotedAndEscaped(std::string *out, std::string_view text, char quote) {
	const auto offset = out->size();
	out->resize_and_overwrite(offset + text.size() + absl::c_count(text, quote) + 2, [&](char *buffer, size_t size) {
		auto *dst = buffer + offset;
		*dst++ = quote;
		for (const auto c : text) {
			if (c == quote) {
				*dst++ = quote;
			}
			*dst++ = c;
		}
		*dst = quote;
		return size;
	});
}

string KeywordHelper::WriteQuotedAndEscaped(std::string_view text, char quote) {
	string result;
	AppendQuotedAndEscaped(&result, text, quote);
	return result;
}

string KeywordHelper::WriteQuoted(std::string_view text, char quote) {
	// 1. Escapes all occurrences of 'quote' by doubling them (escape in SQL)
	// 2. Adds quotes around the string
	return WriteQuotedAndEscaped(text, quote);
}

string KeywordHelper::WriteOptionallyQuoted(std::string_view text, char quote, bool allow_caps) {
	if (!RequiresQuotesForPrinting(text, allow_caps)) {
		return string(text);
	}
	return WriteQuotedAndEscaped(text, quote);
}

string SQLIdentifier::ToString(std::string_view identifier) {
	if (!RequiresQuotesForPrinting(identifier, true)) {
		return string(identifier);
	}
	return SQLQuotedIdentifier::ToString(identifier);
}

string SQLIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

string SQLQuotedIdentifier::ToString(std::string_view identifier) {
	return KeywordHelper::WriteQuotedAndEscaped(identifier, '"');
}

string SQLQuotedIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

string SQLString::ToString(std::string_view literal) {
	return KeywordHelper::WriteQuotedAndEscaped(literal, '\'');
}

void SQLIdentifierFormatter::operator()(std::string *out, std::string_view identifier) const {
	if (RequiresQuotesForPrinting(identifier, true)) {
		KeywordHelper::AppendQuotedAndEscaped(out, identifier, '"');
	} else {
		out->append(identifier);
	}
}

void SQLIdentifierFormatter::operator()(std::string *out, const Identifier &identifier) const {
	(*this)(out, identifier.GetIdentifierName());
}

void SQLStringFormatter::operator()(std::string *out, std::string_view literal) const {
	KeywordHelper::AppendQuotedAndEscaped(out, literal, '\'');
}

void SQLStringFormatter::operator()(std::string *out, const Identifier &literal) const {
	(*this)(out, literal.GetIdentifierName());
}

} // namespace duckdb
