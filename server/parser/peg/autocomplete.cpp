////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/parser/peg/autocomplete.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/keyword_helper.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/tokenizer/tokenizer.hpp"

namespace duckdb {

std::string_view GetSuggestionType(SuggestionState type) {
  switch (type) {
    case SuggestionState::SUGGEST_KEYWORD:
      return "keyword";
    case SuggestionState::SUGGEST_CATALOG_NAME:
      return "catalog";
    case SuggestionState::SUGGEST_SCHEMA_NAME:
      return "schema";
    case SuggestionState::SUGGEST_TABLE_NAME:
      return "table";
    case SuggestionState::SUGGEST_TYPE_NAME:
      return "type";
    case SuggestionState::SUGGEST_COLUMN_NAME:
      return "column";
    case SuggestionState::SUGGEST_FILE_NAME:
      return "file_name";
    case SuggestionState::SUGGEST_DIRECTORY:
      return "directory";
    case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
      return "scalar_function";
    case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
      return "table_function";
    case SuggestionState::SUGGEST_PRAGMA_NAME:
      return "pragma_function";
    case SuggestionState::SUGGEST_SETTING_NAME:
      return "setting";
    case SuggestionState::SUGGEST_RESERVED_VARIABLE:
    case SuggestionState::SUGGEST_VARIABLE:
    default:
      return "";
  }
}

bool PreferCaseMatching(SuggestionState suggestion_state) {
  switch (suggestion_state) {
    case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
    case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
    case SuggestionState::SUGGEST_PRAGMA_NAME:
    case SuggestionState::SUGGEST_SETTING_NAME:
    case SuggestionState::SUGGEST_FILE_NAME:
      return true;
    default:
      return false;
  }
}

static std::vector<AutoCompleteSuggestion> ComputeSuggestions(
  std::vector<AutoCompleteCandidate> available_suggestions,
  const std::string& prefix, AutoCompleteParameters& parameters) {
  std::vector<std::pair<std::string, idx_t>> scores;
  scores.reserve(available_suggestions.size());

  case_insensitive_map_t<idx_t> matches;
  bool prefix_is_lower = StringUtil::IsLower(prefix);
  bool prefix_is_upper = StringUtil::IsUpper(prefix);
  for (idx_t i = 0; i < available_suggestions.size(); i++) {
    auto& suggestion = available_suggestions[i];
    const int32_t BASE_SCORE = 10;
    const int32_t SUBSTRING_PENALTY = 10;
    auto str = suggestion.candidate;
    if (suggestion.extra_char != '\0') {
      str += suggestion.extra_char;
    }
    auto bonus = suggestion.score_bonus;
    if (!matches.try_emplace(str, i).second) {
      // entry already exists
      continue;
    }

    D_ASSERT(BASE_SCORE - bonus >= 0);
    auto score = idx_t(BASE_SCORE - bonus);
    idx_t match_score =
      irs::EditDistance(irs::kLcs, irs::TextUnit::ByteToLower,
                        std::string_view{str}.substr(0, prefix.size()), prefix);
    auto type = available_suggestions[i].suggestion_type;
    if (str[0] == '.') {
      if (type == SuggestionState::SUGGEST_DIRECTORY ||
          type == SuggestionState::SUGGEST_FILE_NAME) {
        score++;
      }
    } else if (type == SuggestionState::SUGGEST_DIRECTORY && score > 0) {
      score--;
    }
    if (!absl::StrContainsIgnoreCase(str, prefix)) {
      score += SUBSTRING_PENALTY;
    } else if (PreferCaseMatching(type) && !absl::StrContains(str, prefix)) {
      // for types for which we prefer case matching - add a small penalty if we
      // are not matching case
      match_score++;
    }
    score += match_score;
    suggestion.score = match_score;
    scores.emplace_back(std::move(str), score);
  }
  idx_t fuzzy_suggestion_count = parameters.max_suggestion_count;
  if (parameters.suggestion_contains_files) {
    fuzzy_suggestion_count = parameters.max_file_suggestion_count;
  }
  idx_t suggestion_count = std::max<idx_t>(
    parameters.max_exact_suggestion_count, fuzzy_suggestion_count);

  std::vector<AutoCompleteSuggestion> results;
  auto top_strings = StringUtil::TopNStrings(scores, suggestion_count, 999);
  for (auto& result : top_strings) {
    auto entry = matches.find(result);
    if (entry == matches.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Auto-complete match not found"));
    }
    if (results.size() > fuzzy_suggestion_count) {
      // after we exceed the "fuzzy_suggestion_count" we only accept exact
      // suggestion matches
      if (!absl::StartsWithIgnoreCase(result, prefix)) {
        break;
      }
    }
    auto& suggestion = available_suggestions[entry->second];
    if (suggestion.extra_char != '\0') {
      result.pop_back();
    }
    if (suggestion.candidate_type == CandidateType::KEYWORD) {
      if (prefix_is_lower) {
        result = absl::AsciiStrToLower(result);
      } else if (prefix_is_upper) {
        result = absl::AsciiStrToUpper(result);
      }
    } else if (suggestion.candidate_type == CandidateType::IDENTIFIER) {
      result = SQLIdentifier::ToString(result);
    }
    if (suggestion.extra_char != '\0') {
      result += suggestion.extra_char;
    }
    results.emplace_back(
      std::move(result), suggestion.suggestion_pos,
      std::string{GetSuggestionType(suggestion.suggestion_type)},
      suggestion.score.GetIndex(), suggestion.extra_char);
  }
  return results;
}

class AutoCompleteTokenizerBehavior : public TokenizerBehavior {
 public:
  AutoCompleteTokenizerBehavior(std::string_view sql,
                                std::vector<MatcherToken>& tokens,
                                std::vector<MatcherSuggestion>& suggestions_p)
    : TokenizerBehavior(sql, tokens), suggestions(suggestions_p) {
    last_pos = 0;
  }

  TokenType GetTerminator() const override {
    return TokenType::END_OF_INPUT_AUTOCOMPLETE;
  }

  void OnLastToken(TokenizeState state, std::string_view last_word_p,
                   idx_t last_pos_p) override {
    if (Tokenizer::TokenizeStateToType(state) == TokenType::STRING_LITERAL) {
      suggestions.emplace_back(SuggestionState::SUGGEST_FILE_NAME);
    }
    if (absl::StartsWith(last_word_p, "'")) {
      last_word_p.remove_prefix(1);
      last_pos_p += 1;
    }
    last_word.assign(last_word_p);
    last_pos = last_pos_p;
  }

  void OnStatementEnd(idx_t pos) override { tokens.clear(); }

  std::vector<MatcherSuggestion>& suggestions;
  std::string last_word;
  idx_t last_pos;
};

std::vector<AutoCompleteSuggestion> GenerateAutoCompleteSuggestions(
  AutoCompleteCatalogProvider& provider, const std::string& sql,
  AutoCompleteParameters& parameters) {
  // tokenize the input
  auto& compiled_grammar = provider.GetCompiledGrammar();
  std::vector<MatcherToken> tokens;
  std::vector<MatcherSuggestion> suggestions;
  AutoCompleteTokenizerBehavior behavior(sql, tokens, suggestions);
  auto& tokenizer = compiled_grammar.GetTokenizer();
  if (!tokenizer.TokenizeInput(behavior)) {
    return {};
  }
  if (suggestions.empty()) {
    // no suggestions found during tokenizing
    // run the root matcher
    TokenIterator token_iterator(tokens, tokenizer.literal_table);
    RecognizeStatements(compiled_grammar.GetMatchProgram(), token_iterator,
                        Allocator::DefaultAllocator(), suggestions);
  }
  if (suggestions.empty()) {
    return {};
  }
  std::vector<AutoCompleteCandidate> available_suggestions;
  for (auto& suggestion : suggestions) {
    idx_t suggestion_pos = behavior.last_pos;
    // run the suggestions
    std::vector<AutoCompleteCandidate> new_suggestions;
    switch (suggestion.type) {
      case SuggestionState::SUGGEST_VARIABLE:
      case SuggestionState::SUGGEST_BARE_LABEL:
        // variables have no suggestions available
        break;
      case SuggestionState::SUGGEST_KEYWORD:
        new_suggestions.emplace_back(suggestion.keyword);
        break;
      case SuggestionState::SUGGEST_CATALOG_NAME:
        new_suggestions = provider.SuggestCatalogName();
        break;
      case SuggestionState::SUGGEST_SCHEMA_NAME:
        new_suggestions = provider.SuggestSchemaName();
        break;
      case SuggestionState::SUGGEST_TABLE_NAME:
        new_suggestions = provider.SuggestTableName();
        break;
      case SuggestionState::SUGGEST_COLUMN_NAME:
        new_suggestions = provider.SuggestColumnName();
        break;
      case SuggestionState::SUGGEST_TYPE_NAME:
        new_suggestions = provider.SuggestType();
        break;
      case SuggestionState::SUGGEST_FILE_NAME:
        if (parameters.max_file_suggestion_count > 0) {
          new_suggestions =
            provider.SuggestFileName(behavior.last_word, suggestion_pos);
          parameters.suggestion_contains_files = true;
        }
        break;
      case SuggestionState::SUGGEST_SCALAR_FUNCTION_NAME:
        new_suggestions = provider.SuggestScalarFunctionName();
        break;
      case SuggestionState::SUGGEST_TABLE_FUNCTION_NAME:
        new_suggestions = provider.SuggestTableFunctionName();
        break;
      case SuggestionState::SUGGEST_PRAGMA_NAME:
        new_suggestions = provider.SuggestPragmaName();
        break;
      case SuggestionState::SUGGEST_SETTING_NAME:
        new_suggestions = provider.SuggestSettingName();
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unrecognized suggestion state"));
    }
    for (auto& new_suggestion : new_suggestions) {
      if (new_suggestion.extra_char == '\0') {
        new_suggestion.extra_char = suggestion.extra_char;
      }
      new_suggestion.suggestion_pos = suggestion_pos;
      available_suggestions.push_back(std::move(new_suggestion));
    }
  }
  return ComputeSuggestions(std::move(available_suggestions),
                            behavior.last_word, parameters);
}

}  // namespace duckdb
