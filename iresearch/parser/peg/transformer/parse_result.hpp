#pragma once
#include <absl/strings/str_cat.h>

#include "iresearch/common/arena_linked_list.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include <string>
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/peg/special_string_utils.hpp"
#include "iresearch/parser/peg/token_type.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/common/windows_undefs.hpp"

#include <span>
#include <string_view>

namespace duckdb {

inline std::string TokenTypeToString(TokenType type) {
	switch (type) {
	case TokenType::KEYWORD:
		return "KEYWORD";
	case TokenType::STRING_LITERAL:
		return "STRING_LITERAL";
	case TokenType::NUMBER_LITERAL:
		return "NUMBER_LITERAL";
	case TokenType::OPERATOR:
		return "OPERATOR";
	case TokenType::IDENTIFIER:
		return "IDENTIFIER";
	case TokenType::COMMENT:
		return "COMMENT";
	case TokenType::TERMINATOR:
		return "TERMINATOR";
	case TokenType::TOKEN_ERROR:
		return "ERROR";
	case TokenType::CATALOG_NAME:
		return "CATALOG_NAME";
	case TokenType::SCHEMA_NAME:
		return "SCHEMA_NAME";
	case TokenType::TABLE_NAME:
		return "TABLE_NAME";
	case TokenType::TYPE_NAME:
		return "TYPE_NAME";
	case TokenType::COLUMN_NAME:
		return "COLUMN_NAME";
	case TokenType::SCALAR_FUNCTION:
		return "SCALAR_FUNCTION";
	case TokenType::TABLE_FUNCTION:
		return "TABLE_FUNCTION";
	case TokenType::PRAGMA_FUNCTION:
		return "PRAGMA_FUNCTION";
	case TokenType::SETTING_NAME:
		return "SETTING_NAME";
	case TokenType::END_OF_INPUT:
		return "END_OF_INPUT";
	case TokenType::END_OF_INPUT_AUTOCOMPLETE:
		return "END_OF_INPUT_AUTOCOMPLETE";
	default:
		return "UNKNOWN";
	}
}

class PEGTransformer; // Forward declaration
struct CompiledGrammarRule;

enum class ParseResultType : uint8_t {
	LIST,
	OPTIONAL,
	REPEAT,
	CHOICE,
	EXPRESSION,
	IDENTIFIER,
	KEYWORD,
	OPERATOR,
	STATEMENT,
	EXTENSION,
	NUMBER,
	STRING,
	END_OF_INPUT,
	TOKEN,
	INVALID
};

inline const char *ParseResultToString(ParseResultType type) {
	switch (type) {
	case ParseResultType::LIST:
		return "LIST";
	case ParseResultType::OPTIONAL:
		return "OPTIONAL";
	case ParseResultType::REPEAT:
		return "REPEAT";
	case ParseResultType::CHOICE:
		return "CHOICE";
	case ParseResultType::EXPRESSION:
		return "EXPRESSION";
	case ParseResultType::IDENTIFIER:
		return "IDENTIFIER";
	case ParseResultType::KEYWORD:
		return "KEYWORD";
	case ParseResultType::OPERATOR:
		return "OPERATOR";
	case ParseResultType::STATEMENT:
		return "STATEMENT";
	case ParseResultType::EXTENSION:
		return "EXTENSION";
	case ParseResultType::NUMBER:
		return "NUMBER";
	case ParseResultType::STRING:
		return "STRING";
	case ParseResultType::END_OF_INPUT:
		return "END_OF_INPUT";
	case ParseResultType::TOKEN:
		return "TOKEN";
	case ParseResultType::INVALID:
		return "INVALID";
	}
	return "INVALID";
}

class ParseResult {
public:
	explicit ParseResult(ParseResultType type, optional_idx offset, optional_idx length = optional_idx())
	    : type(type),
	      location(offset.IsValid() ? QueryLocation(offset.GetIndex(), length.IsValid() ? length.GetIndex() : 0)
	                                : QueryLocation()) {
	}
	ParseResult(const ParseResult &) = delete;
	ParseResult &operator=(const ParseResult &) = delete;

	template <class TARGET>
	TARGET &Cast() {
		if (TARGET::TYPE != ParseResultType::INVALID && type != TARGET::TYPE) {
			ThrowCastError(TARGET::TYPE);
		}
		return reinterpret_cast<TARGET &>(*this);
	}
	[[noreturn]] DUCKDB_API void ThrowCastError(ParseResultType target) const;
	[[noreturn]] DUCKDB_API static void ThrowChildIndexError();
	[[noreturn]] DUCKDB_API static void ThrowEmptyOptionalError();

	DUCKDB_API std::string_view Name() const;

	ParseResultType type;
	//! Set when a collapsible rule handed this result out in place of its own, so the transformer runs this
	//! result's rule rather than the one the parent asked for
	bool collapsed = false;
	optional_ptr<const CompiledGrammarRule> rule;
	QueryLocation location;

	void SetRule(const CompiledGrammarRule &rule_p) {
		rule = rule_p;
	}
	optional_ptr<const CompiledGrammarRule> GetRule() const {
		return rule;
	}

	//! Returns the source location [offset, offset+length) of this parse result (length 0 when unknown)
	QueryLocation GetLocation() const {
		return location;
	}

	//! Grow this result's location so it encloses the given child's location (used to build composite
	//! locations bottom-up)
	void EncloseChild(const ParseResult &child) {
		if (!location.IsValid() || !child.location.IsValid()) {
			return;
		}
		location.length = location.Merge(child.location).length;
	}

	void EncloseChildren(std::span<std::reference_wrapper<ParseResult>> children) {
		for (idx_t i = children.size(); i > 0; i--) {
			auto &child = children[i - 1].get();
			if (child.location.IsValid()) {
				EncloseChild(child);
				return;
			}
		}
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const;

	// The public entry point
	std::string ToString() const {
		std::string result;
		irs::containers::FlatHashSet<const ParseResult *> visited;
		// The root is always the "last" element at its level
		ToStringInternal(&result, visited, "", true);
		return result;
	}

protected:
	~ParseResult() = default;

	void HeaderToString(std::string *out, std::string_view indent, bool is_last) const {
		absl::StrAppend(out, indent, is_last ? "└─" : "├─", " ", ParseResultToString(type));
		auto name = Name();
		if (!name.empty()) {
			absl::StrAppend(out, " (", name, ")");
		}
	}
};

struct IdentifierParseResult : ParseResult {
	static constexpr ParseResultType TYPE = ParseResultType::IDENTIFIER;
	IdentifierRef identifier;

	IdentifierParseResult(std::string_view identifier_p, optional_idx offset, optional_idx length = optional_idx())
	    : ParseResult(TYPE, offset, length), identifier(identifier_p) {
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		HeaderToString(out, indent, is_last);
		absl::StrAppend(out, ": ", std::string_view(identifier), "\n");
	}
};

//! A single token consumed without interpreting it; carries its text for debugging only
struct TokenParseResult : ParseResult {
	static constexpr ParseResultType TYPE = ParseResultType::TOKEN;
	std::string_view text;

	TokenParseResult(std::string_view text_p, optional_idx offset, optional_idx length)
	    : ParseResult(TYPE, offset, length), text(text_p) {
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		HeaderToString(out, indent, is_last);
		absl::StrAppend(out, ": ", text, "\n");
	}
};

struct EndOfInputParseResult : ParseResult {
	static constexpr ParseResultType TYPE = ParseResultType::END_OF_INPUT;

	EndOfInputParseResult() : ParseResult(TYPE, optional_idx()) {
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		HeaderToString(out, indent, is_last);
		*out += "\n";
	}
};

struct KeywordParseResult : ParseResult {
	static constexpr ParseResultType TYPE = ParseResultType::KEYWORD;
	std::string_view keyword;

	KeywordParseResult(std::string_view keyword_p, optional_idx offset, optional_idx length = optional_idx())
	    : ParseResult(TYPE, offset, length), keyword(keyword_p) {
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		HeaderToString(out, indent, is_last);
		absl::StrAppend(out, ": \"", keyword, "\"\n");
	}
};

struct ListParseResult : ParseResult {
	static constexpr ParseResultType TYPE = ParseResultType::LIST;

public:
	ListParseResult(std::span<std::reference_wrapper<ParseResult>> children_p, optional_idx offset)
	    : ParseResult(TYPE, offset), children(children_p) {
		EncloseChildren(children);
	}

	std::span<std::reference_wrapper<ParseResult>> GetChildren() const {
		return children;
	}

	ParseResult &GetChild(idx_t index) {
		if (index >= children.size()) {
			ThrowChildIndexError();
		}
		return children[index].get();
	}

	template <class T>
	T &Child(idx_t index) {
		return GetChild(index).Cast<T>();
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		absl::StrAppend(out, indent, is_last ? "└─" : "├─");

		auto name = Name();
		if (!visited.insert(this).second) {
			absl::StrAppend(out, " List (", name, ") [... already printed ...]\n");
			return;
		}

		absl::StrAppend(out, " ", ParseResultToString(type));
		if (!name.empty()) {
			absl::StrAppend(out, " (", name, ")");
		}
		absl::StrAppend(out, " [", children.size(), " children]\n");

		const auto child_indent = absl::StrCat(indent, is_last ? "   " : "│  ");
		for (size_t i = 0; i < children.size(); ++i) {
			children[i].get().ToStringInternal(out, visited, child_indent, i == children.size() - 1);
		}
	}

private:
	std::span<std::reference_wrapper<ParseResult>> children;
};

struct RepeatParseResult : ParseResult {
	static constexpr ParseResultType TYPE = ParseResultType::REPEAT;

	RepeatParseResult(std::span<std::reference_wrapper<ParseResult>> children_p, optional_idx offset)
	    : ParseResult(TYPE, offset), children(children_p) {
		EncloseChildren(children);
	}

	std::span<std::reference_wrapper<ParseResult>> GetChildren() const {
		return children;
	}

	template <class T>
	T &Child(idx_t index) {
		if (index >= children.size()) {
			ThrowChildIndexError();
		}
		return children[index].get().Cast<T>();
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		absl::StrAppend(out, indent, is_last ? "└─" : "├─");

		auto name = Name();
		if (!visited.insert(this).second) {
			absl::StrAppend(out, " Repeat (", name, ") [... already printed ...]\n");
			return;
		}

		absl::StrAppend(out, " ", ParseResultToString(type));
		if (!name.empty()) {
			absl::StrAppend(out, " (", name, ")");
		}
		absl::StrAppend(out, " [", children.size(), " children]\n");

		const auto child_indent = absl::StrCat(indent, is_last ? "   " : "│  ");
		for (size_t i = 0; i < children.size(); ++i) {
			children[i].get().ToStringInternal(out, visited, child_indent, i == children.size() - 1);
		}
	}

private:
	std::span<std::reference_wrapper<ParseResult>> children;
};

struct OptionalParseResult : ParseResult {
	static constexpr ParseResultType TYPE = ParseResultType::OPTIONAL;

	explicit OptionalParseResult() : ParseResult(TYPE, optional_idx()), optional_result(nullptr) {
	}
	explicit OptionalParseResult(optional_ptr<ParseResult> result_p, optional_idx offset)
	    : ParseResult(TYPE, offset), optional_result(result_p) {
		EncloseChild(*result_p);
	}

	bool HasResult() const {
		return optional_result != nullptr;
	}

	ParseResult &GetResultUnsafe() {
		D_ASSERT(optional_result);
		return *optional_result;
	}

	ParseResult &GetResult() {
		if (!optional_result) {
			ThrowEmptyOptionalError();
		}
		return *optional_result;
	}
	const ParseResult &GetResult() const {
		if (!optional_result) {
			ThrowEmptyOptionalError();
		}
		return *optional_result;
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		if (HasResult()) {
			// The optional node has a value, so we "collapse" it by just printing its child.
			// We pass the same indentation and is_last status, so it takes the place of the Optional node.
			optional_result->ToStringInternal(out, visited, indent, is_last);
		} else {
			// The optional node is empty, which is useful information, so we print it.
			absl::StrAppend(out, indent, is_last ? "└─" : "├─", " ", ParseResultToString(type), " [empty]\n");
		}
	}

private:
	optional_ptr<ParseResult> optional_result;
};

class ChoiceParseResult : public ParseResult {
public:
	static constexpr ParseResultType TYPE = ParseResultType::CHOICE;

	explicit ChoiceParseResult(ParseResult &parse_result_p, idx_t selected_idx_p, optional_idx offset)
	    : ParseResult(TYPE, offset), result(parse_result_p), selected_idx(selected_idx_p) {
		EncloseChild(parse_result_p);
	}

	ParseResult &GetResult() {
		return result;
	}
	const ParseResult &GetResult() const {
		return result;
	}

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		// The choice was resolved. We print a marker and then print the child below it.
		absl::StrAppend(out, indent, is_last ? "└─" : "├─", " [", ParseResultToString(type), " (idx: ", selected_idx,
		                ")] ->\n");

		// The child is now on a new indentation level and is the only child of our marker.
		result.ToStringInternal(out, visited, absl::StrCat(indent, is_last ? "   " : "│  "), true);
	}

private:
	ParseResult &result;
	idx_t selected_idx;
};

class NumberParseResult : public ParseResult {
public:
	static constexpr ParseResultType TYPE = ParseResultType::NUMBER;

	NumberParseResult(std::string_view number_p, optional_idx offset, optional_idx length = optional_idx())
	    : ParseResult(TYPE, offset, length), number(number_p) {
	}
	std::string_view number;

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		HeaderToString(out, indent, is_last);
		absl::StrAppend(out, ": ", number, "\n");
	}
};

class StringLiteralParseResult : public ParseResult {
public:
	static constexpr ParseResultType TYPE = ParseResultType::STRING;

	StringLiteralParseResult(std::string_view string_p, SpecialStringCharacter string_type_p, optional_idx offset,
	                         optional_idx length = optional_idx())
	    : ParseResult(TYPE, offset, length), result(string_p), string_type(string_type_p) {
	}

	std::string GetRawString() const {
		return std::string(result);
	}

	DUCKDB_API std::unique_ptr<ParsedExpression> ToExpression();
	DUCKDB_API std::string Text() const;

	std::string_view result;

	SpecialStringCharacter string_type;

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		HeaderToString(out, indent, is_last);
		std::string_view special_string;
		if (string_type == SpecialStringCharacter::ESCAPE_STRING) {
			special_string = "E";
		} else if (string_type == SpecialStringCharacter::NATIONAL_STRING) {
			special_string = "N";
		} else if (string_type == SpecialStringCharacter::HEXADECIMAL_STRING) {
			special_string = "X";
		}
		absl::StrAppend(out, ": ", special_string, "\"", result, "\"n");
	}
};

class OperatorParseResult : public ParseResult {
public:
	static constexpr ParseResultType TYPE = ParseResultType::OPERATOR;

	OperatorParseResult(std::string_view operator_p, optional_idx offset, optional_idx length = optional_idx())
	    : ParseResult(TYPE, offset, length), operator_token(operator_p) {
	}
	std::string_view operator_token;

	void ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited, std::string_view indent,
	                      bool is_last) const {
		HeaderToString(out, indent, is_last);
		absl::StrAppend(out, ": ", operator_token, "\n");
	}
};

inline void ParseResult::ToStringInternal(std::string *out, irs::containers::FlatHashSet<const ParseResult *> &visited,
                                          std::string_view indent, bool is_last) const {
	switch (type) {
	case ParseResultType::LIST:
		static_cast<const ListParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::OPTIONAL:
		static_cast<const OptionalParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::REPEAT:
		static_cast<const RepeatParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::CHOICE:
		static_cast<const ChoiceParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::IDENTIFIER:
		static_cast<const IdentifierParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::KEYWORD:
		static_cast<const KeywordParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::OPERATOR:
		static_cast<const OperatorParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::NUMBER:
		static_cast<const NumberParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::STRING:
		static_cast<const StringLiteralParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::END_OF_INPUT:
		static_cast<const EndOfInputParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	case ParseResultType::TOKEN:
		static_cast<const TokenParseResult &>(*this).ToStringInternal(out, visited, indent, is_last);
		break;
	default:
		HeaderToString(out, indent, is_last);
		break;
	}
}

} // namespace duckdb
