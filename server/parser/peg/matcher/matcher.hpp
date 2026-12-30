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

#pragma once

#include <span>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/parser/options.hpp"
#include "server/parser/peg/keywords/keywords.hpp"
#include "server/parser/peg/parsed_grammar.hpp"
#include "server/parser/peg/tokenizer/tokenizer.hpp"
#include "server/parser/peg/transformer/parse_result.hpp"
#include "server/parser/token_iterator.hpp"

namespace duckdb {

class Matcher;

enum class SuggestionState : uint8_t {
  SUGGEST_KEYWORD,
  SUGGEST_CATALOG_NAME,
  SUGGEST_SCHEMA_NAME,
  SUGGEST_TABLE_NAME,
  SUGGEST_TYPE_NAME,
  SUGGEST_COLUMN_NAME,
  SUGGEST_FILE_NAME,
  SUGGEST_DIRECTORY,
  SUGGEST_VARIABLE,
  SUGGEST_SCALAR_FUNCTION_NAME,
  SUGGEST_TABLE_FUNCTION_NAME,
  SUGGEST_PRAGMA_NAME,
  SUGGEST_SETTING_NAME,
  SUGGEST_RESERVED_VARIABLE,
  SUGGEST_BARE_LABEL,
  SUGGEST_BARE_ALIAS,
};

struct SuggestionInfo {
  std::string_view name;
  TokenType token = TokenType::IDENTIFIER;
};

constexpr SuggestionInfo InfoOf(SuggestionState state) {
  switch (state) {
    using enum SuggestionState;
    case SUGGEST_KEYWORD:
      return {"keyword"};
    case SUGGEST_CATALOG_NAME:
      return {"catalog", TokenType::CATALOG_NAME};
    case SUGGEST_SCHEMA_NAME:
      return {"schema", TokenType::SCHEMA_NAME};
    case SUGGEST_TABLE_NAME:
      return {"table", TokenType::TABLE_NAME};
    case SUGGEST_TYPE_NAME:
      return {"type", TokenType::TYPE_NAME};
    case SUGGEST_COLUMN_NAME:
      return {"column", TokenType::COLUMN_NAME};
    case SUGGEST_FILE_NAME:
      return {"file_name"};
    case SUGGEST_DIRECTORY:
      return {"directory"};
    case SUGGEST_SCALAR_FUNCTION_NAME:
      return {"scalar_function", TokenType::SCALAR_FUNCTION};
    case SUGGEST_TABLE_FUNCTION_NAME:
      return {"table_function", TokenType::TABLE_FUNCTION};
    case SUGGEST_PRAGMA_NAME:
      return {"pragma_function", TokenType::PRAGMA_FUNCTION};
    case SUGGEST_SETTING_NAME:
      return {"setting", TokenType::SETTING_NAME};
    case SUGGEST_VARIABLE:
    case SUGGEST_RESERVED_VARIABLE:
    case SUGGEST_BARE_LABEL:
    case SUGGEST_BARE_ALIAS:
      return {};
  }
}

enum class CandidateType {
  KEYWORD,
  IDENTIFIER,
  LITERAL,
};

struct AutoCompleteCandidate {
  // NOLINTNEXTLINE: allow implicit conversion from string
  AutoCompleteCandidate(
    std::string candidate_p, SuggestionState suggestion_type,
    int32_t score_bonus = 0,
    CandidateType candidate_type = CandidateType::IDENTIFIER)
    : candidate(std::move(candidate_p)),
      suggestion_type(suggestion_type),
      score_bonus(score_bonus),
      candidate_type(candidate_type) {}
  // NOLINTNEXTLINE: allow implicit conversion from const char*
  AutoCompleteCandidate(
    const char* candidate_p, SuggestionState suggestion_type,
    int32_t score_bonus = 0,
    CandidateType candidate_type = CandidateType::IDENTIFIER)
    : AutoCompleteCandidate(std::string(candidate_p), suggestion_type,
                            score_bonus, candidate_type) {}
  // NOLINTNEXTLINE: allow implicit conversion from Identifier
  AutoCompleteCandidate(
    const Identifier& candidate_p, SuggestionState suggestion_type,
    int32_t score_bonus = 0,
    CandidateType candidate_type = CandidateType::IDENTIFIER)
    : AutoCompleteCandidate(candidate_p.GetIdentifierName(), suggestion_type,
                            score_bonus, candidate_type) {}

  std::string candidate;
  //! Type being suggested
  SuggestionState suggestion_type;
  //! The higher the score bonus, the more likely this candidate will be chosen
  int32_t score_bonus;
  //! The type of candidate we are suggesting - this modifies how we handle
  //! quoting/case sensitivity
  CandidateType candidate_type;
  //! Extra char to push at the back
  char extra_char = '\0';
  //! Suggestion position
  idx_t suggestion_pos = 0;
  //! The final score
  optional_idx score;
};

struct AutoCompleteSuggestion {
  AutoCompleteSuggestion(std::string text_p, idx_t pos, std::string type_p,
                         idx_t score, char extra_char_p)
    : text(std::move(text_p)),
      pos(pos),
      type(std::move(type_p)),
      score(score),
      extra_char(extra_char_p) {}

  std::string text;
  idx_t pos;
  std::string type;
  idx_t score;
  char extra_char;
};

enum class SuggestionType {
  OPTIONAL,
  MANDATORY,
};

struct MatcherSuggestion {
  // NOLINTNEXTLINE: allow implicit conversion from auto-complete candidate
  MatcherSuggestion(AutoCompleteCandidate keyword_p)
    : keyword(std::move(keyword_p)), type(keyword.suggestion_type) {}
  // NOLINTNEXTLINE: allow implicit conversion from suggestion state
  MatcherSuggestion(SuggestionState type, char extra_char = '\0')
    : keyword("", type), type(type), extra_char(extra_char) {}

  //! Literal suggestion
  AutoCompleteCandidate keyword;
  SuggestionState type;
  char extra_char = '\0';
};

class ParseResultAllocator {
 public:
  explicit ParseResultAllocator(Allocator& memory_p) : memory(memory_p) {}
  ParseResultAllocator(const ParseResultAllocator&) = delete;
  ParseResultAllocator& operator=(const ParseResultAllocator&) = delete;

  void Reset() {
    full_chunks.clear();
    next = chunk.get();
    chunk_end = next + chunk.GetSize();
    children.clear();
    children.reserve(INITIAL_CHILDREN);
  }

  data_ptr_t Allocate(idx_t size) {
    if (size > static_cast<idx_t>(chunk_end - next)) [[unlikely]] {
      AddChunk(size);
    }
    const auto result = next;
    next += size;
    return result;
  }

  template<typename RESULT, typename... ARGS>
  RESULT* Make(ARGS&&... args) {
    static_assert(std::is_trivially_destructible_v<RESULT>,
                  "parse results are never destroyed");
    return new (Allocate(sizeof(RESULT))) RESULT(std::forward<ARGS>(args)...);
  }
  template<typename LIST>
  LIST* MakeList(idx_t child_count) {
    static_assert(std::is_trivially_destructible_v<LIST>,
                  "parse results are never destroyed");
    return new (Allocate(
      sizeof(LIST) + child_count * sizeof(std::reference_wrapper<ParseResult>)))
      LIST(child_count);
  }
  template<typename LIST>
  LIST* TakeChildren(idx_t begin) {
    auto result = MakeList<LIST>(children.size() - begin);
    std::uninitialized_copy(children.begin() + begin, children.end(),
                            result->GetChildren().data());
    children.resize(begin, EMPTY_PARSE_RESULT);
    return result;
  }

  std::string_view Lower(std::string_view text);
  std::string_view Unquote(std::string_view body, char quote);
  std::string_view UnquoteUnicode(std::string_view token);
  char* AllocateText(idx_t capacity) {
    return char_ptr_cast(Allocate(AlignValue<idx_t>(capacity)));
  }
  std::string_view FinishText(char* data, idx_t size) {
    next = data_ptr_cast(data) + AlignValue<idx_t>(size);
    return std::string_view(data, size);
  }
  static idx_t CopyUnquoted(std::string_view body, char quote, char* target);
  static idx_t CopyUnescaped(std::string_view body, char* target);
  static idx_t CopyUnicode(std::string_view token, char* target);
  static void VerifyUnescaped(std::string_view text);

  idx_t ChildCount() const { return children.size(); }
  void PushChild(ParseResult& child) { children.emplace_back(child); }

 private:
  static constexpr idx_t FIRST_CHUNK_SIZE = 32768;
  static constexpr idx_t MAX_CHUNK_GROWTH = 1 << 24;
  static constexpr idx_t INITIAL_CHILDREN = 64;

  void AddChunk(idx_t size);

  Allocator& memory;
  data_ptr_t next = nullptr;
  data_ptr_t chunk_end = nullptr;
  std::vector<std::reference_wrapper<ParseResult>> children;
  AllocatedData chunk;
  std::vector<AllocatedData> full_chunks;
};

struct GrammarSymbol {
  std::string_view text;
  LiteralInfo literal;
  uint16_t id;
  TokenClass token_class = TokenClass::OTHER;
};

struct MatchState {
  MatchState(std::span<MatcherToken> tokens_p, idx_t position_p,
             const uint64_t* start_rows_p, idx_t row_words_p)
    : tokens(tokens_p),
      start_rows(start_rows_p),
      row_words(row_words_p),
      max_token_index(position_p) {
    SetPosition(position_p);
  }

  bool AtEnd() const { return position >= tokens.size(); }
  const uint64_t* StartRow(uint16_t token_symbol) const {
    return start_rows + token_symbol * row_words;
  }
  void SetPosition(idx_t position_p) {
    position = position_p;
    symbol = AtEnd() ? TokenSymbol::PAST_THE_END : tokens[position].symbol;
    start_row = StartRow(symbol);
  }
  void ReturnTo(idx_t start) {
    if (position != start) {
      max_token_index = std::max(max_token_index, position);
      SetPosition(start);
    }
  }

  const MatcherToken& Consume() {
    auto& token = tokens[position];
    SetPosition(position + 1);
    return token;
  }
  const MatcherToken& Consume(TokenType annotation) {
    if (annotate_tokens) {
      tokens[position].type = annotation;
    }
    return Consume();
  }

  template<typename RESULT, typename... ARGS>
  ParseResult* MakeResult(ARGS&&... args) {
    if (!allocator) {
      return &EMPTY_PARSE_RESULT;
    }
    return allocator->Make<RESULT>(std::forward<ARGS>(args)...);
  }

  idx_t position = 0;
  const uint64_t* start_row = nullptr;
  std::span<MatcherToken> tokens;
  const uint64_t* start_rows;
  idx_t row_words;
  idx_t max_token_index;
  ParseResultAllocator* allocator = nullptr;
  std::vector<MatcherSuggestion>* suggestions = nullptr;
  reference_set_t<const Matcher>* added_suggestions = nullptr;
  uint16_t symbol = TokenSymbol::PAST_THE_END;
  bool annotate_tokens = false;
};

enum class MatcherType : uint8_t {
  KEYWORD,
  LIST,
  OPTIONAL,
  CHOICE,
  REPEAT,
  VARIABLE,
  STRING_LITERAL,
  NUMBER_LITERAL,
  OPERATOR,
  END_OF_INPUT,
  CUSTOM,
};

class Matcher {
 public:
  virtual ~Matcher() = default;

  SuggestionType AddSuggestion(MatchState& state) const;
  virtual SuggestionType AddSuggestionInternal(MatchState& state) const = 0;
  virtual std::string ToString() const = 0;

  MatcherType Type() const { return type; }
  idx_t Index() const { return index; }
  void SetRule(const CompiledGrammarRule& rule_p) { rule = rule_p; }
  optional_ptr<const CompiledGrammarRule> GetRule() const { return rule; }
  std::string GetName() const { return rule ? rule->name : ToString(); }
  optional_idx GetPackratSlot() const { return packrat_slot; }
  bool IsPackratMemoized() const { return packrat_slot.IsValid(); }
  //! See ParsedGrammar::SetTransform
  void SetCollapsible() { collapsible = true; }
  bool IsCollapsible() const { return collapsible; }

 public:
  template<typename T>
  bool AllowsDownCast() const {
    return type == T::TYPE;
  }

 protected:
  explicit Matcher(MatcherType type) : type(type) {}

 private:
  friend class MatcherAllocator;
  optional_ptr<const CompiledGrammarRule> rule;
  optional_idx packrat_slot;
  uint32_t index = 0;
  MatcherType type;
  bool collapsible = false;
};

class AtomicMatcher : public Matcher {
 public:
  explicit AtomicMatcher(MatcherType type) : Matcher(type) {}

  virtual bool CanStartWith(const GrammarSymbol& symbol) const = 0;
  virtual ParseResult* MatchAtomic(MatchState& state) const = 0;
};

class KeywordInfo {
 public:
  KeywordInfo() {}
  explicit KeywordInfo(int32_t score_bonus, char extra_char = ' ')
    : score_bonus(score_bonus), extra_char(extra_char) {}

 public:
  int32_t score_bonus = 0;
  char extra_char = '\0';
};

class MatcherAllocator {
 public:
  Matcher& Allocate(std::unique_ptr<Matcher> matcher);
  void SetPackratMemoized(Matcher& matcher);
  idx_t PackratSlotCount() const { return packrat_slots; }
  idx_t MatcherCount() const { return matchers.size(); }

 private:
  std::vector<std::unique_ptr<Matcher>> matchers;
  idx_t packrat_slots = 0;
};

}  // namespace duckdb
