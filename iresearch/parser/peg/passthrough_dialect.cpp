#include "iresearch/parser/peg/passthrough_dialect.hpp"

#include "iresearch/parser/peg/parsed_grammar.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/passthrough_statement.hpp"

namespace duckdb {

namespace {

//! Yields the statement without looking at its tokens - the text is filled in from the parse result's extent
class PassthroughTransformProcess final : public TransformProcess {
public:
	explicit PassthroughTransformProcess(PEGTransformer &transformer_p) : transformer(transformer_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		D_ASSERT(!child_result);
		std::unique_ptr<SQLStatement> statement = std::make_unique<PassthroughStatement>();
		return TransformStep::Complete(transformer.MakeResult(std::move(statement)));
	}

private:
	PEGTransformer &transformer;
};

arena_ptr<TransformProcess> StartPassthroughTransform(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeProcess<PassthroughTransformProcess>(transformer);
}

} // namespace

void ApplyPassthroughDialect(ParsedGrammar &grammar) {
	// the body is a placeholder: the terminal override below is what matches a token
	grammar.AddRule("PassthroughToken <- Identifier");
	grammar.AddTerminalRuleOverride("PassthroughToken", [](const PEGKeywordHelper &) -> std::unique_ptr<Matcher> {
		return std::make_unique<PassthroughTokenMatcher>();
	});
	grammar.AddRule("PassthroughStatement <- PassthroughToken+", StartPassthroughTransform);
	// keep Statement's dispatch transform - it forwards to whichever alternative matched
	auto statement_rule = grammar.GetRule("Statement");
	if (!statement_rule) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("The passthrough dialect requires a Statement rule"));
	}
	grammar.ReplaceRule("Statement <- DisconnectStatement / PassthroughStatement", statement_rule->transform_process);
}

} // namespace duckdb
