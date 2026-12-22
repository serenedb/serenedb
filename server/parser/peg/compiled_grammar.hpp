#pragma once

#include "iresearch/parser/peg/matcher.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"

namespace duckdb {

class ClientContext;

using compiled_rules_map_t = case_insensitive_map_t<std::unique_ptr<CompiledGrammarRule>>;

struct CompiledGrammar {
public:
	CompiledGrammar(MatcherAllocator &&allocator, std::unique_ptr<PEGKeywordHelper> &&keyword_helper,
	                std::unique_ptr<Tokenizer> &&tokenizer, compiled_rules_map_t &&rules, const Matcher &program_matcher,
	                const Matcher &top_level_statement_matcher);

public:
	const Matcher &ProgramMatcher() const {
		return program_matcher;
	}
	const Matcher &TopLevelStatementMatcher() const {
		return top_level_statement_matcher;
	}
	const PEGKeywordHelper &GetKeywordHelper() const {
		return *keyword_helper;
	}
	const Tokenizer &GetTokenizer() const {
		return *tokenizer;
	}
	idx_t PackratSlotCount() const {
		return allocator.PackratSlotCount();
	}

public:
	static const CompiledGrammar &Get(const ClientContext &context);
	static const CompiledGrammar &Base();
	static const CompiledGrammar &Passthrough();
	static CompiledGrammar Create();
	static CompiledGrammar Compile(ParsedGrammar &grammar);

private:
	MatcherAllocator allocator;
	std::unique_ptr<PEGKeywordHelper> keyword_helper;
	std::unique_ptr<Tokenizer> tokenizer;
	case_insensitive_map_t<std::unique_ptr<CompiledGrammarRule>> rules;
	const Matcher &program_matcher;
	const Matcher &top_level_statement_matcher;
};

} // namespace duckdb
