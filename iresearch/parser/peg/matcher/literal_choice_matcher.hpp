#pragma once

#include "iresearch/parser/peg/matcher/choice_matcher.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class LiteralChoiceMatcher final : public ChoiceMatcher {
public:
	LiteralChoiceMatcher(std::vector<std::reference_wrapper<Matcher>> &&matchers, const GrammarLiteralTable &table_p,
	                     irs::containers::FlatHashMap<uint32_t, idx_t> &&literal_children_p)
	    : ChoiceMatcher(std::move(matchers)), table(table_p), literal_children(std::move(literal_children_p)) {
		dispatch_on_literal = true;
	}

	arena_ptr<MatchProcess> StartMatch(MatchState &state) const override;

	idx_t SelectChild(TokenIterator &tokens) const {
		auto entry = literal_children.find(tokens.CurrentLiteralInfo(table).LiteralId());
		return entry == literal_children.end() ? matchers.size() : entry->second;
	}

private:
	const GrammarLiteralTable &table;
	irs::containers::FlatHashMap<uint32_t, idx_t> literal_children;
};

} // namespace duckdb
