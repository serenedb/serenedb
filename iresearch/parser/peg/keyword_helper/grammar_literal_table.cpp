#include "iresearch/parser/peg/grammar_literal_table.hpp"

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/parser/peg/matcher_token.hpp"
#include "iresearch/parser/peg/parsed_grammar.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

static uint32_t NextLiteralTableId() {
	static std::atomic<uint32_t> next_id {1};
	auto result = next_id.fetch_add(1, std::memory_order_relaxed);
	D_ASSERT(result != 0);
	return result;
}

GrammarLiteralTable::GrammarLiteralTable(const ParsedGrammar &grammar,
                                         const case_insensitive_map_t<LiteralInfo> &keywords)
    : cache_id(NextLiteralTableId()) {
	std::vector<std::reference_wrapper<const PEGExpression>> pending;
	for (auto &entry : grammar.rules) {
		pending.push_back(entry.second->recipe.expression);
	}
	while (!pending.empty()) {
		auto &expression = pending.back().get();
		pending.pop_back();
		if (expression.type == PEGExpression::Type::LITERAL) {
			Register(expression.text.AsView());
		}
		for (auto &child : expression.children) {
			pending.push_back(child);
		}
	}
	for (auto &entry : keywords) {
		Register(entry.first, entry.second.CategoryFlags());
	}
}

void GrammarLiteralTable::Register(std::string_view text, keyword_categories_t categories) {
	auto entry = literals.find(text);
	if (entry == literals.end()) {
		if (literals.size() >= LiteralInfo::MAX_LITERAL_ID) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Grammar has too many distinct literals"));
		}
		auto id = static_cast<uint16_t>(literals.size() + 1);
		entry = literals.emplace(text, LiteralInfo(id)).first;
	}
	entry->second.AddCategories(categories);
	if (text.size() == 1 && static_cast<uint8_t>(text[0]) < SINGLE_BYTE_LITERALS) {
		single_byte_literals[static_cast<uint8_t>(absl::ascii_tolower(text[0]))] = entry->second;
	}
}

void MatcherToken::CacheLiteralInfo(const GrammarLiteralTable &table) {
	literal_info = table.Lookup(text);
	literal_table_id = table.CacheId();
}

} // namespace duckdb
