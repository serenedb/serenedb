#include "iresearch/parser/peg/keyword_helper/parsed_grammar_keyword_helper.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

static void PopulateKeywordMap(const ParsedGrammar &grammar, const std::string &root_rule_name, const std::string &rule_name,
                               case_insensitive_set_t &keyword_map, case_insensitive_set_t &active_rules);

static void ExpressionToKeyword(const ParsedGrammar &grammar, const std::string &root_rule_name, const std::string &rule_name,
                                const PEGExpression &expression, case_insensitive_set_t &keyword_map,
                                case_insensitive_set_t &active_rules) {
	if (expression.type == PEGExpression::Type::LITERAL) {
		keyword_map.insert(absl::AsciiStrToLower(expression.text.AsView()));
	} else if (expression.type == PEGExpression::Type::REFERENCE) {
		PopulateKeywordMap(grammar, root_rule_name, expression.text.GetString(), keyword_map, active_rules);
	} else if (expression.type == PEGExpression::Type::CHOICE) {
		for (auto &child : expression.children) {
			ExpressionToKeyword(grammar, root_rule_name, rule_name, child, keyword_map, active_rules);
		}
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Keyword grammar rule '", root_rule_name, "' contains unsupported token '",
		                        expression.text.AsView(), "' in rule '", rule_name, "'"));
	}
}

static void PopulateKeywordMap(const ParsedGrammar &grammar, const std::string &root_rule_name, const std::string &rule_name,
                               case_insensitive_set_t &keyword_map, case_insensitive_set_t &active_rules) {
	if (!active_rules.insert(rule_name).second) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Keyword grammar rule '", root_rule_name, "' contains a recursive reference to rule '",
		                        rule_name, "'"));
	}
	auto rule_p = grammar.GetRule(rule_name);
	if (!rule_p) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No registered data exists for keyword rule '", rule_name, "'"));
	}
	auto &rule = *rule_p;
	if (!rule.recipe.parameters.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Keyword grammar rule '", root_rule_name, "' references parameterized rule '",
		                        rule_name, "'"));
	}

	ExpressionToKeyword(grammar, root_rule_name, rule_name, rule.recipe.expression, keyword_map, active_rules);
	active_rules.erase(rule_name);
}

static DefaultKeywordMaps BuildKeywordMaps(const ParsedGrammar &grammar) {
	DefaultKeywordMaps keyword_maps;
	irs::containers::NodeHashMap<std::string, std::reference_wrapper<case_insensitive_set_t>> mapping {
	    {"ReservedKeyword", keyword_maps.reserved_keyword_map},
	    {"UnreservedKeyword", keyword_maps.unreserved_keyword_map},
	    {"ColumnNameKeyword", keyword_maps.colname_keyword_map},
	    {"TypeFuncKeyword", keyword_maps.typefunc_keyword_map},
	    {"TypeNameKeyword", keyword_maps.typename_keyword_map},
	};
	for (auto &entry : mapping) {
		case_insensitive_set_t active_rules;
		PopulateKeywordMap(grammar, entry.first, entry.first, entry.second.get(), active_rules);
	}
	return keyword_maps;
}

ParsedGrammarKeywordHelper::ParsedGrammarKeywordHelper(const ParsedGrammar &grammar)
    : keyword_maps(BuildKeywordMaps(grammar)), literal_table(grammar, keyword_maps.ToLiteralMap()) {
}

keyword_categories_t ParsedGrammarKeywordHelper::GetIdentifierMask(SuggestionState type) const {
	return DefaultKeywordMaps::GetIdentifierMask(type);
}

std::vector<ParserKeyword> ParsedGrammarKeywordHelper::KeywordList() const {
	return keyword_maps.ToList();
}

} // namespace duckdb
