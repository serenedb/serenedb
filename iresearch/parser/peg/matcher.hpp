//===----------------------------------------------------------------------===//
//                         DuckDB
//
// matcher.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/arena_containers/arena_ptr.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/identifier.hpp"
#include <vector>
#include "iresearch/common/reference_map.hpp"
#include "iresearch/common/enums/identifier_case_mode.hpp"
#include "iresearch/parser/parser_options.hpp"
#include "iresearch/parser/peg/keyword_helper.hpp"
#include "iresearch/parser/token_iterator.hpp"
#include "iresearch/parser/peg/parser_packrat.hpp"
#include "iresearch/parser/peg/tokenizer/tokenizer.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"
#include "iresearch/parser/peg/transformer/parse_result.hpp"
#include "iresearch/storage/arena_allocator.hpp"

namespace duckdb {
class ClientContext;
class PEGTransformerFactory;
class ListMatcher;
class ParseResultAllocator;
class Matcher;
class MatcherAllocator;
class MatchProcess;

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
	SUGGEST_BARE_LABEL
};

enum class CandidateType { KEYWORD, IDENTIFIER, LITERAL };

struct AutoCompleteCandidate {
	// NOLINTNEXTLINE: allow implicit conversion from string
	AutoCompleteCandidate(std::string candidate_p, SuggestionState suggestion_type, int32_t score_bonus = 0,
	                      CandidateType candidate_type = CandidateType::IDENTIFIER)
	    : candidate(std::move(candidate_p)), suggestion_type(suggestion_type), score_bonus(score_bonus),
	      candidate_type(candidate_type) {
	}
	// NOLINTNEXTLINE: allow implicit conversion from const char*
	AutoCompleteCandidate(const char *candidate_p, SuggestionState suggestion_type, int32_t score_bonus = 0,
	                      CandidateType candidate_type = CandidateType::IDENTIFIER)
	    : AutoCompleteCandidate(std::string(candidate_p), suggestion_type, score_bonus, candidate_type) {
	}
	// NOLINTNEXTLINE: allow implicit conversion from Identifier
	AutoCompleteCandidate(const Identifier &candidate_p, SuggestionState suggestion_type, int32_t score_bonus = 0,
	                      CandidateType candidate_type = CandidateType::IDENTIFIER)
	    : AutoCompleteCandidate(candidate_p.GetIdentifierName(), suggestion_type, score_bonus, candidate_type) {
	}

	std::string candidate;
	//! Type being suggested
	SuggestionState suggestion_type;
	//! The higher the score bonus, the more likely this candidate will be chosen
	int32_t score_bonus;
	//! The type of candidate we are suggesting - this modifies how we handle quoting/case sensitivity
	CandidateType candidate_type;
	//! Extra char to push at the back
	char extra_char = '\0';
	//! Suggestion position
	idx_t suggestion_pos = 0;
	//! The final score
	optional_idx score;
};

struct AutoCompleteSuggestion {
	AutoCompleteSuggestion(std::string text_p, idx_t pos, std::string type_p, idx_t score, char extra_char_p)
	    : text(std::move(text_p)), pos(pos), type(std::move(type_p)), score(score), extra_char(extra_char_p) {
	}

	std::string text;
	idx_t pos;
	std::string type;
	idx_t score;
	char extra_char;
};

enum class SuggestionType { OPTIONAL, MANDATORY };

enum class MatchMode : uint8_t { BUILD_PARSE_RESULT, RECOGNIZE_ONLY };

class MatcherResult {
public:
	static MatcherResult Success(optional_ptr<ParseResult> parse_result = nullptr) {
		return MatcherResult(parse_result.get());
	}

	static MatcherResult Failure() {
		return MatcherResult(FailureMarker());
	}

	bool IsSuccess() const {
		return parse_result != FailureMarker();
	}

	bool HasParseResult() const {
		return parse_result && IsSuccess();
	}

	optional_ptr<ParseResult> GetParseResult() const {
		return IsSuccess() ? parse_result : nullptr;
	}

private:
	explicit MatcherResult(ParseResult *parse_result_p) : parse_result(parse_result_p) {
	}

	static ParseResult *FailureMarker() {
		return reinterpret_cast<ParseResult *>(alignof(ParseResult));
	}

private:
	ParseResult *parse_result;
};

struct MatcherSuggestion {
	// NOLINTNEXTLINE: allow implicit conversion from auto-complete candidate
	MatcherSuggestion(AutoCompleteCandidate keyword_p) : keyword(std::move(keyword_p)), type(keyword.suggestion_type) {
	}
	// NOLINTNEXTLINE: allow implicit conversion from suggestion state
	MatcherSuggestion(SuggestionState type, char extra_char = '\0')
	    : keyword("", type), type(type), extra_char(extra_char) {
	}

	//! Literal suggestion
	AutoCompleteCandidate keyword;
	SuggestionState type;
	char extra_char = '\0';
};

class MatchProcessArena {
public:
	template <class PROCESS, class... ARGS>
	PROCESS *Make(ARGS &&... args) {
		static_assert(alignof(PROCESS) <= sizeof(idx_t), "match processes are allocated with 8-byte alignment");
		return new (Allocate(sizeof(PROCESS))) PROCESS(std::forward<ARGS>(args)...);
	}
	idx_t Mark() const {
		return chunk_index * CHUNK_SIZE + position;
	}
	void Rewind(idx_t mark) {
		chunk_index = mark / CHUNK_SIZE;
		position = mark % CHUNK_SIZE;
	}
	void FreeAll() {
		chunks.clear();
		chunk_index = 0;
		position = 0;
	}

private:
	static constexpr idx_t CHUNK_SIZE = 16384;

	data_ptr_t Allocate(idx_t size) {
		size = AlignValue(size);
		if (position + size > CHUNK_SIZE || chunk_index >= chunks.size()) {
			return AllocateInNewChunk(size);
		}
		auto result = chunks[chunk_index].get() + position;
		position += size;
		return result;
	}
	data_ptr_t AllocateInNewChunk(idx_t size);

	std::vector<AllocatedData> chunks;
	idx_t chunk_index = 0;
	idx_t position = 0;
};

struct MatchContext {
	MatchContext(std::vector<MatcherSuggestion> &suggestions_p, ParseResultAllocator &allocator_p, idx_t &max_token_index_p,
	             MatchMode mode_p = MatchMode::BUILD_PARSE_RESULT,
	             IdentifierCaseMode identifier_case_mode_p = IdentifierCaseMode::PRESERVE_CASE,
	             ParserPackratCache *packrat_cache_p = nullptr)
	    : suggestions(suggestions_p), allocator(allocator_p), max_token_index(max_token_index_p),
	      packrat_cache(packrat_cache_p), identifier_case_mode(identifier_case_mode_p), mode(mode_p) {
	}

	std::vector<MatcherSuggestion> &suggestions;
	ParseResultAllocator &allocator;
	MatchProcessArena processes;
	idx_t &max_token_index;
	ParserPackratCache *packrat_cache;
	IdentifierCaseMode identifier_case_mode;
	MatchMode mode;
	bool annotate_tokens = false;
	std::vector<std::unique_ptr<reference_set_t<const Matcher>>> suggestion_scopes;
};

struct MatchState {
	MatchState(TokenIterator &token_iterator_p, MatchContext &context_p)
	    : token_iterator(token_iterator_p), context(context_p) {
	}
	MatchState(const MatchState &state)
	    : token_iterator(state.token_iterator), context(state.context), rule(state.rule) {
	}

	TokenIterator token_iterator;
	MatchContext &context;
	optional_ptr<reference_set_t<const Matcher>> added_suggestions;
	optional_ptr<const CompiledGrammarRule> rule;

	bool BuildParseResult() const {
		return context.mode == MatchMode::BUILD_PARSE_RESULT;
	}

	template <class RESULT, class... ARGS>
	MatcherResult AllocateParseResult(ARGS &&... args);

	template <class PROCESS, class... ARGS>
	arena_ptr<MatchProcess> Make(ARGS &&... args);

	void UpdateMaxTokenIndex() {
		if (token_iterator.Position() > context.max_token_index) {
			context.max_token_index = token_iterator.Position();
		}
	}

	idx_t GetMaxTokenIndex() const {
		return context.max_token_index;
	}

	void AnnotatePreviousToken(TokenType type) {
		if (context.annotate_tokens) {
			token_iterator.SetPreviousTokenType(type);
		}
	}

	std::string_view FoldIdentifier(std::string_view text) const;

	void AddSuggestion(MatcherSuggestion suggestion);
};

//! Input to start a Matcher execution
struct MatchInput {
	const Matcher &matcher;
	MatchState &state;
};

//! Essentially a std::variant<MatchInput, MatcherResult>
//! Produced by a MatchProcess::Resume call, controlling the next step in the execution
class MatchStep {
public:
	static MatchStep Child(MatchInput input) {
		return MatchStep(input.matcher, input.state);
	}
	static MatchStep Complete(MatcherResult result) {
		return MatchStep(result);
	}

	bool HasChild() const {
		return matcher;
	}
	MatchInput GetChild() const {
		return MatchInput {*matcher, *state};
	}
	MatcherResult GetResult() const {
		return result;
	}

private:
	MatchStep(const Matcher &matcher_p, MatchState &state_p) : matcher(&matcher_p), state(&state_p) {
	}
	explicit MatchStep(MatcherResult result_p) : matcher(nullptr), result(result_p) {
	}

private:
	const Matcher *matcher;
	union {
		MatchState *state;
		MatcherResult result;
	};
};

class MatchProcess {
public:
	virtual ~MatchProcess() = default;

	//! Resume matching, optionally with the result of the previously requested child.
	virtual MatchStep Resume(const std::optional<MatcherResult> &child_result) = 0;
};

struct MatcherFirstSet {
	bool nullable = true;
	bool any_token = true;
	uint8_t token_classes = 0;
	keyword_categories_t word_categories;
	std::vector<uint64_t> literals;

	void AddLiteral(idx_t literal_id) {
		auto word = literal_id / 64;
		if (word >= literals.size()) {
			literals.resize(word + 1, 0);
		}
		literals[word] |= uint64_t(1) << (literal_id % 64);
	}
	bool HasLiteral(idx_t literal_id) const {
		auto word = literal_id / 64;
		return word < literals.size() && (literals[word] >> (literal_id % 64)) & 1;
	}
	bool MergeChanged(const MatcherFirstSet &other) {
		bool changed = false;
		if (other.any_token && !any_token) {
			any_token = true;
			changed = true;
		}
		if ((token_classes | other.token_classes) != token_classes) {
			token_classes |= other.token_classes;
			changed = true;
		}
		if ((word_categories | other.word_categories) != word_categories) {
			word_categories |= other.word_categories;
			changed = true;
		}
		if (other.literals.size() > literals.size()) {
			literals.resize(other.literals.size(), 0);
		}
		for (idx_t i = 0; i < other.literals.size(); i++) {
			auto merged = literals[i] | other.literals[i];
			if (merged != literals[i]) {
				literals[i] = merged;
				changed = true;
			}
		}
		return changed;
	}
};

struct ChainEdgeSet {
	MatcherFirstSet first {false, false};
	bool empty = true;
	bool words_check_follow = true;
	optional_ptr<const GrammarLiteralTable> table;

	[[gnu::always_inline]] bool NoneCanStartAt(MatchState &state) const {
		if (empty) {
			return true;
		}
		if (first.any_token) {
			return false;
		}
		auto token = state.token_iterator.Current();
		if (!token || token->type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
			return false;
		}
		auto info = state.token_iterator.CurrentLiteralInfo(*table);
		if (first.HasLiteral(info.LiteralId())) {
			return false;
		}
		if (token->token_classes & first.token_classes) {
			return token->token_classes == MatcherTokenClass::WORD && words_check_follow && info.IsKeyword() &&
			       !info.HasAnyFlags(first.word_categories);
		}
		return true;
	}
};

struct ChainEdges {
	ChainEdgeSet prefixes;
	ChainEdgeSet suffixes;
	std::vector<std::reference_wrapper<const ListMatcher>> levels;
};

enum class MatcherType {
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
	CUSTOM
};

class Matcher {
public:
	explicit Matcher(MatcherType type = MatcherType::CUSTOM) : type(type) {
	}
	virtual ~Matcher() = default;

	//! Match and construct the parse result
	MatcherResult MatchParseResult(MatchState &state) const;
	//! Create matcher-local state with state.Make<PROCESS>() for either execution driver.
	virtual arena_ptr<MatchProcess> StartMatch(MatchState &state) const = 0;
	bool IsAtomic() const {
		return atomic;
	}
	[[gnu::always_inline]] bool CanStartAt(MatchState &state) const {
		if (!first_set_table) {
			return true;
		}
		auto token = state.token_iterator.Current();
		if (!token || token->type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
			return true;
		}
		if (token->token_classes & first_set.token_classes) {
			return !checks_after_word || token->token_classes != MatcherTokenClass::WORD || CanFollowWord(state);
		}
		return first_set.HasLiteral(state.token_iterator.CurrentLiteralInfo(*first_set_table).LiteralId());
	}
	SuggestionType AddSuggestion(MatchState &state) const;
	virtual SuggestionType AddSuggestionInternal(MatchState &state) const = 0;
	virtual std::string ToString() const = 0;

	MatcherType Type() const {
		return type;
	}
	void SetName(std::string name_p) {
		name = std::move(name_p);
	}
	void SetRule(const CompiledGrammarRule &rule_p) {
		rule = rule_p;
		name = rule_p.name;
	}
	optional_ptr<const CompiledGrammarRule> GetRule() const {
		return rule;
	}
	bool HasName() const {
		return !name.empty();
	}
	std::string GetName() const;
	optional_idx GetPackratSlot() const {
		return packrat_slot;
	}
	bool IsPackratMemoized() const {
		return packrat_slot.IsValid();
	}
	//! See ParsedGrammar::SetTransformProcess
	void SetCollapsible() {
		collapsible = true;
	}
	bool IsCollapsible() const {
		return collapsible;
	}
	void SetBuiltInMatch() {
		built_in_match = true;
	}
	bool HasBuiltInMatch() const {
		return built_in_match;
	}

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast matcher to type - matcher type mismatch");
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast matcher to type - matcher type mismatch");
		}
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	Matcher(MatcherType type, bool atomic_p) : type(type), atomic(atomic_p) {
	}

protected:
	friend class MatcherAllocator;
	std::string name;
	optional_idx packrat_slot;
	optional_ptr<const CompiledGrammarRule> rule;
	MatcherType type;
	bool atomic = false;
	bool collapsible = false;
	bool built_in_match = false;
	bool checks_after_word = false;
	MatcherFirstSet first_set;
	optional_ptr<const GrammarLiteralTable> first_set_table;
	MatcherFirstSet after_word_set;
	uint32_t allocation_index = 0;
	bool can_end_after_word = false;

private:
	DUCKDB_API bool CanFollowWord(MatchState &state) const;
};

class AtomicMatcher : public Matcher {
public:
	explicit AtomicMatcher(MatcherType type) : Matcher(type, true) {
	}

	DUCKDB_API arena_ptr<MatchProcess> StartMatch(MatchState &state) const final;
	virtual MatcherResult MatchAtomic(MatchState &state) const = 0;
	virtual uint8_t FirstTokenClasses() const {
		return 0;
	}
	virtual keyword_categories_t FirstWordCategories() const {
		return keyword_categories_t();
	}
};

class KeywordInfo {
public:
	KeywordInfo() {
	}
	explicit KeywordInfo(int32_t score_bonus, char extra_char = ' ')
	    : score_bonus(score_bonus), extra_char(extra_char) {
	}

public:
	int32_t score_bonus = 0;
	char extra_char = '\0';
};

class MatcherAllocator {
public:
	Matcher &Allocate(std::unique_ptr<Matcher> matcher);
	void SetPackratMemoized(Matcher &matcher);
	void ComputeFirstSets(const GrammarLiteralTable &table);
	idx_t PackratSlotCount() const {
		return packrat_slots;
	}

private:
	void ComputeAfterWordSets(const std::vector<idx_t> &parent_begin, const std::vector<idx_t> &parents);
	static optional_ptr<ListMatcher> NestedChainLevel(Matcher &core, ChainEdgeSet &other_alternatives);
	optional_ptr<const ChainEdges> ComputeChainEdges(ListMatcher &list, const GrammarLiteralTable &table);

private:
	std::vector<std::unique_ptr<Matcher>> matchers;
	std::vector<std::unique_ptr<ChainEdges>> chain_edges;
	idx_t packrat_slots = 0;
};

class ParseResultAllocator {
public:
	static constexpr idx_t INITIAL_ARENA_CAPACITY = 16384;

	ParseResultAllocator();

	ParseResultAllocator(const ParseResultAllocator &) = delete;
	ParseResultAllocator &operator=(const ParseResultAllocator &) = delete;

	ArenaAllocator &GetArena() {
		return arena;
	}
	void Reset() {
		arena.Reset();
		children.clear();
	}

	template <class RESULT, class... ARGS>
	RESULT &Make(ARGS &&... args) {
		static_assert(std::is_trivially_destructible_v<RESULT>, "parse results are never destroyed");
		return *arena.Make<RESULT>(std::forward<ARGS>(args)...);
	}

	std::string_view Lower(std::string_view text);
	std::string_view Upper(std::string_view text);
	std::string_view Unquote(std::string_view body, char quote);
	std::string_view Unescape(std::string_view body);
	char *AllocateText(idx_t capacity) {
		return char_ptr_cast(arena.Allocate(capacity));
	}
	std::string_view FinishText(char *data, idx_t capacity, idx_t size) {
		arena.ShrinkHead(capacity - size);
		return std::string_view(data, size);
	}
	static idx_t CopyUnquoted(std::string_view body, char quote, char *target);

	idx_t ChildCount() const {
		return children.size();
	}
	void PushChild(ParseResult &child) {
		children.push_back(child);
	}
	std::span<const std::reference_wrapper<ParseResult>> PendingChildren(idx_t begin) const {
		return std::span<const std::reference_wrapper<ParseResult>>(children).subspan(begin);
	}
	void DiscardChildren(idx_t begin) {
		children.erase(children.begin() + NumericCast<int64_t>(begin), children.end());
	}
	std::span<std::reference_wrapper<ParseResult>> TakeChildren(idx_t begin);

private:
	ArenaAllocator arena;
	std::vector<std::reference_wrapper<ParseResult>> children;
};

inline std::string_view MatchState::FoldIdentifier(std::string_view text) const {
	switch (context.identifier_case_mode) {
	case IdentifierCaseMode::LOWERCASE:
		return context.allocator.Lower(text);
	case IdentifierCaseMode::UPPERCASE:
		return context.allocator.Upper(text);
	default:
		return text;
	}
}

template <class PROCESS, class... ARGS>
arena_ptr<MatchProcess> MatchState::Make(ARGS &&... args) {
	static_assert(std::is_base_of<MatchProcess, PROCESS>::value, "Expected a matcher process");
	return arena_ptr<MatchProcess>(context.processes.Make<PROCESS>(std::forward<ARGS>(args)...));
}

template <class RESULT, class... ARGS>
MatcherResult MatchState::AllocateParseResult(ARGS &&... args) {
	if (!BuildParseResult()) {
		return MatcherResult::Success();
	}
	auto &result = context.allocator.Make<RESULT>(std::forward<ARGS>(args)...);
	result.rule = rule;
	return MatcherResult::Success(result);
}

} // namespace duckdb
