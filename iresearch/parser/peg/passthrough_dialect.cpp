#include "iresearch/parser/peg/passthrough_dialect.hpp"

#include "iresearch/parser/peg/parsed_grammar.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/passthrough_statement.hpp"

namespace duckdb {

namespace {

//! Yields the statement without looking at its tokens - the text is filled in from the parse result's extent
std::unique_ptr<SQLStatement> TransformPassthroughStatement(PEGTransformer &, ParseResult &) {
	return std::make_unique<PassthroughStatement>();
}

} // namespace

void ApplyPassthroughDialect(ParsedGrammar &grammar) {
	// the body is a placeholder: the terminal override below is what matches a token
	grammar.AddRule("PassthroughToken <- Identifier");
	grammar.AddTerminalRuleOverride("PassthroughToken", [](const PEGKeywordHelper &) -> std::unique_ptr<Matcher> {
		return std::make_unique<PassthroughTokenMatcher>();
	});
	grammar.AddRule("PassthroughStatement <- PassthroughToken+", RuleTransform::Create(TransformPassthroughStatement));
	grammar.ReplaceRule("Statement <- DisconnectStatement / PassthroughStatement",
	                    RuleTransform::Create(TransformChoice<std::unique_ptr<SQLStatement>>));
}

} // namespace duckdb
