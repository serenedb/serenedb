#include "linenoise.hpp"

#include <absl/strings/str_cat.h>

#include "linenoise.h"
#include "highlighting.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include <span>
#include <string>
#include "server/shell/highlight.hpp"
#include "server/parser/peg/tokenizer/highlight.hpp"

namespace duckdb {

bool Highlighting::IsEnabled() {
	return duckdb_shell::ShellHighlight::IsEnabled();
}

static tokenType convertToken(TokenType token_type) {
	switch (token_type) {
	case TokenType::IDENTIFIER:
		return tokenType::TOKEN_IDENTIFIER;
	case TokenType::NUMBER_LITERAL:
		return tokenType::TOKEN_NUMERIC_CONSTANT;
	case TokenType::STRING_LITERAL:
		return tokenType::TOKEN_STRING_CONSTANT;
	case TokenType::OPERATOR:
	case TokenType::TERMINATOR: // FIXME(Dtenwolde): Should become a special token for highlighting
		return tokenType::TOKEN_OPERATOR;
	case TokenType::KEYWORD:
		return tokenType::TOKEN_KEYWORD;
	case TokenType::COMMENT:
		return tokenType::TOKEN_COMMENT;
	case TokenType::TOKEN_ERROR:
		return tokenType::TOKEN_ERROR;
	case TokenType::END_OF_INPUT:
	case TokenType::END_OF_INPUT_AUTOCOMPLETE:
		return tokenType::TOKEN_OPERATOR;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized token type"));
	}
}

static std::vector<highlightToken> GetParseTokens(char *buf, size_t len) {
	std::string sql(buf, len);
	std::vector<highlightToken> tokens;
	std::vector<MatcherToken> matcher_tokens;
	HighlightTokenizerBehavior behavior(sql, matcher_tokens);
	auto &grammar = CompiledGrammar::Base();
	auto &keyword_helper = grammar.GetKeywordHelper();
	grammar.GetTokenizer().TokenizeInput(behavior);
	tokens.reserve(matcher_tokens.size());
	for (auto &token : matcher_tokens) {
		highlightToken new_token;
		if (token.token_class == TokenClass::UNTERMINATED) {
			new_token.type = tokenType::TOKEN_ERROR;
		} else if (token.type == TokenType::IDENTIFIER && keyword_helper.IsGrammarWord(token.text)) {
			new_token.type = tokenType::TOKEN_KEYWORD;
		} else {
			new_token.type = convertToken(token.type);
		}
		new_token.start = token.offset;
		tokens.push_back(new_token);
	}

	if (!tokens.empty() && tokens[0].start > 0) {
		highlightToken new_token;
		new_token.type = tokenType::TOKEN_IDENTIFIER;
		new_token.start = 0;
		tokens.insert(tokens.begin(), new_token);
	}
	if (tokens.empty() && sql.size() > 0) {
		highlightToken new_token;
		new_token.type = tokenType::TOKEN_IDENTIFIER;
		new_token.start = 0;
		tokens.push_back(new_token);
	}
	return tokens;
}

static std::vector<highlightToken> GetDotCommandTokens(char *buf, size_t len) {
	std::vector<highlightToken> tokens;

	// identifier token for the dot command itself
	highlightToken dot_token;
	dot_token.type = tokenType::TOKEN_KEYWORD;
	dot_token.start = 0;
	tokens.push_back(dot_token);

	for (idx_t i = 0; i + 1 < len; i++) {
		if (Linenoise::IsSpace(buf[i])) {
			highlightToken argument_token;
			argument_token.type = tokenType::TOKEN_STRING_CONSTANT;
			argument_token.start = i + 1;
			tokens.push_back(argument_token);
		}
	}
	return tokens;
}

void Highlighting::AddExtraHighlighting(size_t len, std::vector<highlightToken> &tokens,
                                        ExtraHighlighting extra_highlighting) {
	if (tokens.empty() || extra_highlighting.type == ExtraHighlightingType::NONE) {
		return;
	}
	// we have a extra highlighting - insert it into the token list
	// we want to insert an extra token with start = match_start, end = match_end
	// first figure out which token type we would have at match_end (if any)
	for (size_t i = 0; i + 1 < tokens.size(); i++) {
		if (tokens[i].start <= extra_highlighting.start && tokens[i + 1].start >= extra_highlighting.start) {
			// this token begins after the search position, insert the token here
			size_t token_position = i + 1;
			auto end_type = tokens[i].type;
			if (tokens[i].start == extra_highlighting.start) {
				// exact start: only set the search match
				tokens[i].extra_highlighting = extra_highlighting.type;
			} else {
				// non-exact start: add a new token
				highlightToken search_token;
				search_token.type = tokens[i].type;
				search_token.start = extra_highlighting.start;
				search_token.extra_highlighting = extra_highlighting.type;
				tokens.insert(tokens.begin() + static_cast<int64_t>(token_position), search_token);
				token_position++;
			}

			// move forwards
			while (token_position < tokens.size() && tokens[token_position].start < extra_highlighting.end) {
				// this token is
				// mark this token as a search token
				end_type = tokens[token_position].type;
				tokens[token_position].extra_highlighting = extra_highlighting.type;
				token_position++;
			}
			if (token_position >= tokens.size() || tokens[token_position].start > extra_highlighting.end) {
				// insert the token that marks the end of the search
				highlightToken end_token;
				end_token.type = end_type;
				end_token.start = extra_highlighting.end;
				tokens.insert(tokens.begin() + static_cast<int64_t>(token_position), end_token);
				token_position++;
			}
			return;
		}
	}
	// we didn't manage to add the extra highlighting - this means the token is in the end of the buffer
	// insert a new token at the end with this extra highlighting
	if (extra_highlighting.start >= tokens.back().start) {
		highlightToken start_token;
		start_token.type = tokens.back().type;
		start_token.start = extra_highlighting.start;
		start_token.extra_highlighting = extra_highlighting.type;
		tokens.push_back(start_token);

		if (extra_highlighting.end < len) {
			// resume original rendering
			highlightToken end_token;
			end_token.type = tokens.back().type;
			end_token.start = extra_highlighting.end;
			tokens.push_back(end_token);
		}
	}
}

std::vector<highlightToken> Highlighting::Tokenize(char *buf, size_t len, bool is_dot_command) {
	std::vector<highlightToken> tokens;
	if (!is_dot_command) {
		// SQL query - use parser to obtain tokens
		tokens = GetParseTokens(buf, len);
	} else {
		// . command
		tokens = GetDotCommandTokens(buf, len);
	}
	return tokens;
}

std::string Highlighting::HighlightText(char *buf, size_t len, size_t start_pos, size_t end_pos,
                                        std::span<const highlightToken> tokens) {
	std::string result;
	size_t prev_pos = 0;
	for (size_t i = 0; i < tokens.size(); i++) {
		size_t next = i + 1 < tokens.size() ? tokens[i + 1].start : len;
		if (next < start_pos) {
			// this token is not rendered at all
			continue;
		}

		auto &token = tokens[i];
		size_t start = token.start > start_pos ? token.start : start_pos;
		size_t end = next > end_pos ? end_pos : next;
		if (end <= start) {
			continue;
		}
		if (prev_pos > start) {
#ifdef DEBUG
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("ERROR - Rendering at position ", start, " after rendering at position ", prev_pos));
#endif
			Linenoise::Log("ERROR - Rendering at position %llu after rendering at position %llu\n", start, prev_pos);
			continue;
		}
		prev_pos = start;
		const std::string_view text(buf + start, end - start);

		const auto element_type = [&]() -> duckdb_shell::HighlightElementType {
			switch (token.type) {
			case tokenType::TOKEN_KEYWORD:
				return duckdb_shell::HighlightElementType::KEYWORD;
			case tokenType::TOKEN_NUMERIC_CONSTANT:
				return duckdb_shell::HighlightElementType::NUMERIC_CONSTANT;
			case tokenType::TOKEN_STRING_CONSTANT:
				return duckdb_shell::HighlightElementType::STRING_CONSTANT;
			case tokenType::TOKEN_CONTINUATION:
				return duckdb_shell::HighlightElementType::CONTINUATION;
			case tokenType::TOKEN_CONTINUATION_SELECTED:
				return duckdb_shell::HighlightElementType::CONTINUATION_SELECTED;
			case tokenType::TOKEN_BRACKET:
				return duckdb_shell::HighlightElementType::BRACKET;
			case tokenType::TOKEN_ERROR:
				return duckdb_shell::HighlightElementType::ERROR_TOKEN;
			case tokenType::TOKEN_COMMENT:
				return duckdb_shell::HighlightElementType::COMMENT;
			default:
				return duckdb_shell::HighlightElementType::NONE;
			}
		}();
		auto &element = duckdb_shell::ShellHighlight::GetHighlightElement(element_type);
		auto color = element.color;
		auto intensity = element.intensity;
		if (token.extra_highlighting == ExtraHighlightingType::UNDERLINE) {
			// add underline
			if (intensity == duckdb_shell::PrintIntensity::BOLD) {
				intensity = duckdb_shell::PrintIntensity::BOLD_UNDERLINE;
			} else {
				intensity = duckdb_shell::PrintIntensity::UNDERLINE;
			}
		} else if (token.extra_highlighting == ExtraHighlightingType::BOLD) {
			// add bold
			if (intensity == duckdb_shell::PrintIntensity::UNDERLINE) {
				intensity = duckdb_shell::PrintIntensity::BOLD_UNDERLINE;
			} else if (intensity == duckdb_shell::PrintIntensity::BOLD) {
				// might be a weird choice - but "flip" bold fonts if we encounter them
				intensity = duckdb_shell::PrintIntensity::STANDARD;
			} else {
				intensity = duckdb_shell::PrintIntensity::BOLD;
			}
		}
		const std::string terminal_code = duckdb_shell::ShellHighlight::TerminalCode(color, intensity);
		if (terminal_code.empty()) {
			result += text;
		} else {
			absl::StrAppend(&result, terminal_code, text, duckdb_shell::ShellHighlight::ResetTerminalCode());
		}
	}
	return result;
}

} // namespace duckdb
