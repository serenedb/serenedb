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

#include "iresearch/common/sql_identifier.hpp"

#include <absl/strings/ascii.h>

#include "iresearch/common/identifier.hpp"

namespace duckdb {
namespace {

bool RequiresQuotesForPrinting(std::string_view text, bool allow_caps) {
	// After a qualification dot, an underscore followed by a digit can begin a decimal literal.
	const bool ambiguous_after_dot = text.size() > 1 && text[0] == '_' && absl::ascii_isdigit(text[1]);
	return text.empty() || ambiguous_after_dot || SQLIdentifier::RequiresQuotes(text, allow_caps);
}

void AppendQuoted(std::string &out, std::string_view text, char quote) {
	out += quote;
	for (const auto c : text) {
		if (c == quote) {
			out += quote;
		}
		out += c;
	}
	out += quote;
}

std::string Quoted(std::string_view text, char quote) {
	std::string result;
	result.reserve(text.size() + 2);
	AppendQuoted(result, text, quote);
	return result;
}

} // namespace

bool SQLIdentifier::RequiresQuotes(std::string_view text, bool allow_caps) {
	for (size_t i = 0; i < text.size(); i++) {
		if (i > 0 && absl::ascii_isdigit(text[i])) {
			continue;
		}
		if (absl::ascii_islower(text[i]) || (allow_caps && absl::ascii_isupper(text[i])) || text[i] == '_') {
			continue;
		}
		return true;
	}
	return is_keyword && is_keyword(text);
}

std::string SQLIdentifier::ToString(std::string_view identifier, bool allow_caps) {
	if (!RequiresQuotesForPrinting(identifier, allow_caps)) {
		return std::string(identifier);
	}
	return SQLQuotedIdentifier::ToString(identifier);
}

std::string SQLIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

std::string SQLQuotedIdentifier::ToString(std::string_view identifier) {
	return Quoted(identifier, '"');
}

std::string SQLQuotedIdentifier::ToString(const Identifier &identifier) {
	return ToString(identifier.GetIdentifierName());
}

void SQLQuotedIdentifier::Append(std::string &out, std::string_view identifier) {
	AppendQuoted(out, identifier, '"');
}

std::string SQLString::ToString(std::string_view literal) {
	return Quoted(literal, '\'');
}

void SQLIdentifierFormatter::operator()(std::string *out, std::string_view identifier) const {
	if (RequiresQuotesForPrinting(identifier, true)) {
		AppendQuoted(*out, identifier, '"');
	} else {
		out->append(identifier);
	}
}

void SQLIdentifierFormatter::operator()(std::string *out, const Identifier &identifier) const {
	(*this)(out, identifier.GetIdentifierName());
}

void SQLStringFormatter::operator()(std::string *out, std::string_view literal) const {
	AppendQuoted(*out, literal, '\'');
}

void SQLStringFormatter::operator()(std::string *out, const Identifier &literal) const {
	(*this)(out, literal.GetIdentifierName());
}

} // namespace duckdb
