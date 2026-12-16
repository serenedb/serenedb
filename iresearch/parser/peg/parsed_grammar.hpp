//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/peg/parsed_grammar.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/types/string_heap.hpp"
#include "iresearch/parser/peg/peg_parser.hpp"
#include "iresearch/parser/peg/transformer/transform_result.hpp"
#include "iresearch/utils/arena_allocator.hpp"

#include <functional>

namespace duckdb {

class ParseResult;
class PEGTransformer;
class PEGKeywordHelper;
class Matcher;
class TransformProcess;

using grammar_transform_process_function_t =
    std::function<irs::ArenaUniquePtr<TransformProcess>(PEGTransformer &, ParseResult &)>;
using terminal_rule_overrides_t = case_insensitive_map_t<std::unique_ptr<Matcher>>;
using terminal_rule_matcher_factory_t = std::function<std::unique_ptr<Matcher>(const PEGKeywordHelper &)>;
using terminal_rule_override_callback_t = std::function<void(const PEGKeywordHelper &, terminal_rule_overrides_t &)>;

struct ParsedGrammarRule {
	ParsedGrammarRule(std::string name_p, PEGRule recipe_p) : name(std::move(name_p)), recipe(std::move(recipe_p)) {
	}

	std::string name;
	PEGRule recipe;
	grammar_transform_process_function_t transform_process;
	//! See ParsedGrammar::SetTransformProcess
	bool collapsible = false;
	optional_idx generated_transform;
};

//! Mutable, owning representation of a PEG grammar before matcher compilation.
class ParsedGrammar {
public:
	ParsedGrammar() = default;
	DUCKDB_API ParsedGrammar(ParsedGrammar &&other) noexcept;
	ParsedGrammar(const ParsedGrammar &) = delete;
	ParsedGrammar &operator=(const ParsedGrammar &) = delete;

	DUCKDB_API static ParsedGrammar Parse(const char *grammar);
	DUCKDB_API static ParsedGrammar CreateDefault();

	DUCKDB_API optional_ptr<const ParsedGrammarRule> GetRule(std::string_view rule_name) const;
	DUCKDB_API void AddRule(const std::string &rule_definition,
	                        grammar_transform_process_function_t transform_process = nullptr);
	DUCKDB_API void ReplaceRule(const std::string &rule_definition,
	                            grammar_transform_process_function_t transform_process = nullptr);
	//! A collapsible transform promises to return its only child's result unchanged whenever the rule matched no
	//! other child with a result, such as a level of the operator precedence hierarchy that matched no tail. The
	//! matcher then skips building a result for the rule and the child is transformed as itself. Setting a new
	//! transform clears that promise unless the caller repeats it, since it is a property of the transform.
	DUCKDB_API void SetTransformProcess(std::string_view rule_name,
	                                    grammar_transform_process_function_t transform_process,
	                                    bool collapsible = false, optional_idx generated_transform = optional_idx());
	DUCKDB_API void AddTerminalRuleOverride(const std::string &rule_name, terminal_rule_matcher_factory_t matcher_factory);

private:
	friend class MatcherFactory;
	friend class GrammarLiteralTable;
	friend struct CompiledGrammar;
	friend class PEGTransformerFactory;

	void AddParsedRule(ParsedGrammarRule rule);
	void RegisterStrings(PEGRule &rule);
	ParsedGrammarRule &GetMutableRule(std::string_view rule_name);
	static ParsedGrammarRule ParseSingleRule(const std::string &rule_definition);
	static void AddTerminalRuleOverride(terminal_rule_overrides_t &overrides, const std::string &rule_name,
	                                    std::unique_ptr<Matcher> matcher);
	terminal_rule_overrides_t BuildTerminalRuleOverrides(const PEGKeywordHelper &keyword_helper) const;

	StringHeap string_heap;
	case_insensitive_map_t<std::unique_ptr<ParsedGrammarRule>> rules;
	std::vector<terminal_rule_override_callback_t> terminal_rule_override_callbacks;
};

//! Immutable semantic data referenced directly by matchers and parse results.
struct CompiledGrammarRule {
	CompiledGrammarRule(std::string name_p, grammar_transform_process_function_t transform_process_p,
	                    bool collapsible_p = false, optional_idx generated_transform_p = optional_idx())
	    : name(std::move(name_p)), transform_process(std::move(transform_process_p)), collapsible(collapsible_p),
	      generated_transform(generated_transform_p) {
	}

	irs::ArenaUniquePtr<TransformProcess> StartTransform(PEGTransformer &transformer, ParseResult &parse_result) const;

	std::string name;
	grammar_transform_process_function_t transform_process;
	//! See ParsedGrammar::SetTransformProcess
	bool collapsible;
	optional_idx generated_transform;
};

} // namespace duckdb
