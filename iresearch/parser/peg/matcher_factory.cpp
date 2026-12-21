#include "iresearch/parser/peg/matcher_factory.hpp"
#include "iresearch/parser/peg/peg_parser.hpp"
#include "iresearch/parser/peg/matcher/list.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/peg/matcher/literal_choice_matcher.hpp"

namespace duckdb {

class CompiledKeywordMatcher final : public KeywordMatcher {
public:
	CompiledKeywordMatcher(const std::string &keyword, const KeywordInfo &info, const PEGKeywordHelper &helper)
	    : KeywordMatcher(keyword, info, helper) {
	}

	optional_idx GetDispatchLiteral(const GrammarLiteralTable &table) const override {
		if (literal_table.get() != &table || !literal_info.LiteralId()) {
			return optional_idx();
		}
		return optional_idx(literal_info.LiteralId());
	}
};

void MatcherFactory::MatcherConstructionState::Register(string_t rule_name) {
	unconstructed.insert(rule_name);
}

void MatcherFactory::MatcherConstructionState::Schedule(string_t rule_name) {
	if (unconstructed.count(rule_name) && scheduled.insert(rule_name).second) {
		pending.push(rule_name);
	}
}

bool MatcherFactory::MatcherConstructionState::Begin(string_t rule_name) {
	return unconstructed.erase(rule_name);
}

bool MatcherFactory::MatcherConstructionState::HasScheduled() const {
	return !pending.empty();
}

string_t MatcherFactory::MatcherConstructionState::TakeNext() {
	auto rule_name = pending.front();
	pending.pop();
	scheduled.erase(rule_name);
	return rule_name;
}

Matcher &MatcherFactory::CreateMatcher(const PEGExpression &expression, const string_map_t<idx_t> &parameter_map,
                                       std::vector<std::reference_wrapper<Matcher>> &parameters) {
	switch (expression.type) {
	case PEGExpression::Type::LITERAL:
		return Keyword(expression.text.AsView());
	case PEGExpression::Type::REFERENCE: {
		auto parameter = parameter_map.find(expression.text);
		if (parameter != parameter_map.end()) {
			return parameters[parameter->second].get();
		}
		auto matcher = matchers.find(expression.text);
		if (matcher != matchers.end()) {
			construction_state.Schedule(expression.text);
			return matcher->second.get();
		}
		return CreateMatcher(expression.text);
	}
	case PEGExpression::Type::FUNCTION_CALL: {
		if (expression.children.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Function call '", expression.text.AsView(), "' expected a single argument"));
		}
		std::vector<std::reference_wrapper<Matcher>> function_parameters;
		function_parameters.push_back(CreateMatcher(expression.children[0], parameter_map, parameters));
		return CreateMatcher(expression.text, function_parameters);
	}
	case PEGExpression::Type::SEQUENCE: {
		std::vector<std::reference_wrapper<Matcher>> children;
		for (auto &child : expression.children) {
			children.push_back(CreateMatcher(child, parameter_map, parameters));
		}
		return List(std::move(children));
	}
	case PEGExpression::Type::CHOICE: {
		std::vector<std::reference_wrapper<Matcher>> children;
		for (auto &child : expression.children) {
			children.push_back(CreateMatcher(child, parameter_map, parameters));
		}
		return Choice(std::move(children));
	}
	case PEGExpression::Type::OPTIONAL:
	case PEGExpression::Type::REPEAT:
	case PEGExpression::Type::OPTIONAL_REPEAT: {
		if (expression.children.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("PEG postfix expression expected a single child"));
		}
		auto &child = CreateMatcher(expression.children[0], parameter_map, parameters);
		if (expression.type == PEGExpression::Type::OPTIONAL) {
			return Optional(child);
		}
		auto &repeat = Repeat(child);
		if (expression.type == PEGExpression::Type::OPTIONAL_REPEAT) {
			return Optional(repeat);
		}
		return repeat;
	}
	case PEGExpression::Type::REGEX:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("REGEX operator not supported in PEG grammar"));
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized PEG expression type"));
	}
}

optional_ptr<const CompiledGrammarRule> MatcherFactory::GetRule(std::string_view rule_name) const {
	auto entry = rules.find(rule_name);
	if (entry == rules.end()) {
		return nullptr;
	}
	return *entry->second;
}

static optional_idx FindChainCore(const ListMatcher &matcher) {
	optional_idx core;
	for (idx_t i = 0; i < matcher.matchers.size(); i++) {
		auto &child = matcher.matchers[i].get();
		if (child.Type() == MatcherType::OPTIONAL && child.HasBuiltInMatch()) {
			continue;
		}
		if (core.IsValid()) {
			return optional_idx();
		}
		core = optional_idx(i);
	}
	return core;
}

Matcher &MatcherFactory::CreateMatcher(string_t rule_name, std::vector<std::reference_wrapper<Matcher>> &parameters) {
	bool is_function_call = !parameters.empty();
	auto matcher_entry = matchers.find(rule_name);
	if (!is_function_call) {
		if (matcher_entry == matchers.end()) {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Recipe references rule ", rule_name.AsView(), ", which doesn't exist in the grammar"));
		}
		if (!construction_state.Begin(rule_name)) {
			//! Already constructed, return the cached matcher
			return matcher_entry->second.get();
		}
	} else {
		matcher_entry = matchers.end();
	}
	// Named matchers are registered before any bodies are constructed so recursive references can resolve immediately.
	auto &matcher = is_function_call ? List() : matcher_entry->second.get().Cast<ListMatcher>();

	// fill the matcher from the given set of rules
	// look up the rule
	auto entry = grammar.rules.find(rule_name.AsView());
	if (entry == grammar.rules.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Failed to create matcher for rule ", rule_name.AsView(), " - rule is missing"));
	}
	auto &rule = entry->second->recipe;
	if (rule.parameters.size() > 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Only functions with a single parameter are supported"));
	}
	if (parameters.size() != rule.parameters.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Parameter count mismatch (rule ", rule_name.AsView(), " expected ",
		                        rule.parameters.size(), " parameters but got ", parameters.size(), ")"));
	}
	auto &expression_matcher = CreateMatcher(rule.expression, rule.parameters, parameters);
	if (rule.expression.type == PEGExpression::Type::SEQUENCE) {
		matcher.matchers = std::move(expression_matcher.Cast<ListMatcher>().matchers);
	} else {
		matcher.matchers.push_back(expression_matcher);
	}

	auto rule_p = GetRule(rule_name.AsView());
	if (!rule_p) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INTERNAL_ERROR),
		    ERR_MSG("Failed to compile rule '", rule_name.AsView(), "', no registered data exists for it"));
	}
	auto &compiled_rule = *rule_p;

	matcher.SetRule(compiled_rule);
	if (packrat_memoized_rules.count(rule_name)) {
		allocator.SetPackratMemoized(matcher);
	}
	if (compiled_rule.collapsible) {
		matcher.SetCollapsible();
		if (rule.expression.type == PEGExpression::Type::CHOICE) {
			expression_matcher.SetCollapsible();
		}
		matcher.chain_core = FindChainCore(matcher);
	}
	if (no_suggestion_rules.count(rule_name)) {
		matcher.Cast<ListMatcher>().suppress_suggestions = true;
	}
	return matcher;
}

void MatcherFactory::AddKeywordOverride(const char *name, KeywordInfo info) {
	keyword_overrides.insert(std::make_pair(name, info));
}

void MatcherFactory::AddRuleOverride(const char *name, std::unique_ptr<Matcher> &&matcher_p) {
	auto &matcher = allocator.Allocate(std::move(matcher_p));
	if (packrat_memoized_rules.count(name)) {
		allocator.SetPackratMemoized(matcher);
	}
	if (grammar.GetRule(name)) {
		auto rule_p = GetRule(name);
		if (!rule_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No registered data exists for rule '", name, "', failed to set RuleOverride"));
		}
		auto &rule = *rule_p;
		matcher.SetRule(rule);
	}
	matchers.emplace(name, std::reference_wrapper<Matcher>(matcher));
}

void MatcherFactory::AddPackratMemoizedRule(const char *name) {
	packrat_memoized_rules.insert(name);
}

void MatcherFactory::SuppressSuggestions(const char *name) {
	no_suggestion_rules.insert(name);
}

MatcherFactory::MatcherFactory(MatcherAllocator &allocator, const ParsedGrammar &grammar_p,
                               const compiled_rules_map_t &rules, const PEGKeywordHelper &keyword_helper_p,
                               terminal_rule_overrides_t terminal_rule_overrides_p)
    : allocator(allocator), grammar(grammar_p), rules(rules), keyword_helper(keyword_helper_p),
      terminal_rule_overrides(std::move(terminal_rule_overrides_p)) {
}

Matcher &MatcherFactory::CreateRootMatcher(const std::string &root_rule) {
	// keyword overrides
	AddKeywordOverride("TABLE", KeywordInfo(1, ' '));
	AddKeywordOverride(".", KeywordInfo(0, '\0'));
	AddKeywordOverride("(", KeywordInfo(0, '\0'));
	// packrat memoized rules
#include "iresearch/parser/peg/matcher_factory_packrat.gen.inc"

	for (auto &entry : terminal_rule_overrides) {
		AddRuleOverride(entry.first.c_str(), std::move(entry.second));
	}

	// suppress suggestions for catch-all rules that would pollute statement-level autocomplete
	SuppressSuggestions("ExpressionStatement");

	// Register all named rules before constructing any children. Grammar changes can introduce cycles through
	// parameterized rules, so registering only the current recursive path is insufficient.
	for (auto &entry : grammar.rules) {
		if (!entry.second->recipe.parameters.empty()) {
			//! Parameterized rule, can't cache
			continue;
		}
		if (matchers.count(entry.first)) {
			//! Pre-made rule, doesn't get built by the matcher factory
			continue;
		}
		auto &matcher = List();
		auto rule_name = string_t(entry.second->name);
		matchers.emplace(rule_name, std::reference_wrapper<Matcher>(matcher));
		construction_state.Register(rule_name);
	}

	// Populate the reachable rules without recursively constructing referenced bodies. The queue grows as references
	// are encountered and therefore also handles cycles that pass through parameterized rules.
	CreateMatcher(root_rule);
	while (construction_state.HasScheduled()) {
		CreateMatcher(construction_state.TakeNext());
	}
	return GetMatcher(root_rule);
}

std::unique_ptr<KeywordMatcher> MatcherFactory::CreateKeyword(const std::string &keyword, const KeywordInfo &info) const {
	return std::make_unique<CompiledKeywordMatcher>(keyword, info, keyword_helper);
}

std::unique_ptr<ListMatcher> MatcherFactory::CreateList() const {
	auto result = std::make_unique<ListMatcher>();
	result->SetBuiltInMatch();
	return result;
}

static std::unique_ptr<ChoiceMatcher> CreateChoiceMatcher(std::vector<std::reference_wrapper<Matcher>> &&matchers,
                                                     const GrammarLiteralTable &table) {
	if (matchers.size() > 1) {
		irs::containers::NodeHashMap<uint32_t, idx_t> literal_children;
		for (idx_t i = 0; i < matchers.size(); i++) {
			auto &matcher = matchers[i].get();
			if (matcher.Type() != MatcherType::KEYWORD) {
				return std::make_unique<ChoiceMatcher>(std::move(matchers));
			}
			auto literal = matcher.Cast<KeywordMatcher>().GetDispatchLiteral(table);
			if (!literal.IsValid()) {
				return std::make_unique<ChoiceMatcher>(std::move(matchers));
			}
			// Preserve the first alternative when spellings share an ID.
			literal_children.emplace(static_cast<uint32_t>(literal.GetIndex()), i);
		}
		return std::make_unique<LiteralChoiceMatcher>(std::move(matchers), table, std::move(literal_children));
	}
	return std::make_unique<ChoiceMatcher>(std::move(matchers));
}

std::unique_ptr<ChoiceMatcher> MatcherFactory::CreateChoice(std::vector<std::reference_wrapper<Matcher>> &&matchers) const {
	auto result = CreateChoiceMatcher(std::move(matchers), keyword_helper.GetLiteralTable());
	result->SetBuiltInMatch();
	return result;
}

std::unique_ptr<OptionalMatcher> MatcherFactory::CreateOptional(Matcher &matcher) const {
	auto result = std::make_unique<OptionalMatcher>(matcher);
	result->SetBuiltInMatch();
	return result;
}

std::unique_ptr<RepeatMatcher> MatcherFactory::CreateRepeat(Matcher &matcher) const {
	auto result = std::make_unique<RepeatMatcher>(matcher);
	result->SetBuiltInMatch();
	return result;
}

KeywordMatcher &MatcherFactory::Keyword(std::string_view keyword) const {
	auto it = keywords.find(keyword);
	if (it != keywords.end()) {
		return it->second;
	}

	std::optional<KeywordInfo> info;
	auto entry = keyword_overrides.find(keyword);
	if (entry != keyword_overrides.end()) {
		info.emplace(entry->second);
	} else {
		info.emplace(0, ' ');
	}
	auto &result = allocator.Allocate(CreateKeyword(std::string(keyword), *info)).Cast<KeywordMatcher>();
	keywords.emplace(keyword, result);
	return result;
}

ListMatcher &MatcherFactory::List() const {
	return allocator.Allocate(CreateList()).Cast<ListMatcher>();
}

ListMatcher &MatcherFactory::List(std::vector<std::reference_wrapper<Matcher>> matchers) const {
	auto result = CreateList();
	result->matchers = std::move(matchers);
	return allocator.Allocate(std::move(result)).Cast<ListMatcher>();
}

ChoiceMatcher &MatcherFactory::Choice(std::vector<std::reference_wrapper<Matcher>> &&matchers) const {
	return allocator.Allocate(CreateChoice(std::move(matchers))).Cast<ChoiceMatcher>();
}

OptionalMatcher &MatcherFactory::Optional(Matcher &matcher) const {
	return allocator.Allocate(CreateOptional(matcher)).Cast<OptionalMatcher>();
}

RepeatMatcher &MatcherFactory::Repeat(Matcher &matcher) const {
	return allocator.Allocate(CreateRepeat(matcher)).Cast<RepeatMatcher>();
}

Matcher &MatcherFactory::GetMatcher(const std::string &rule_name) {
	auto entry = matchers.find(rule_name);
	if (entry == matchers.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Matcher for rule '", rule_name, "' has not been built"));
	}
	return entry->second.get();
}

Matcher &MatcherFactory::CreateMatcher(string_t rule_name) {
	std::vector<std::reference_wrapper<Matcher>> parameters;
	return CreateMatcher(rule_name, parameters);
}

} // namespace duckdb
