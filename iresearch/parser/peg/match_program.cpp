////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/parser/peg/match_program.hpp"

#include <array>
#include <bit>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/peg/parser_packrat.hpp"

namespace duckdb {
namespace {

uint64_t LowBits(idx_t count) {
  return count < 64 ? (uint64_t(1) << count) - 1 : ~uint64_t(0);
}

class SuggestionScope {
 public:
  explicit SuggestionScope(MatchState& state_p)
    : state(state_p), outer(state_p.added_suggestions) {
    state.added_suggestions = &added;
  }
  ~SuggestionScope() { state.added_suggestions = outer; }

 private:
  MatchState& state;
  reference_set_t<const Matcher>* outer;
  reference_set_t<const Matcher> added;
};

template<bool BUILD>
class MatchDriver {
 public:
  MatchDriver(const MatchProgram& program_p, TokenIterator& token_iterator,
              ParseResultAllocator& allocator)
    : state(token_iterator.TokensFor(program_p.literals),
            token_iterator.Position(), program_p.start_rows.data(),
            program_p.row_words),
      nodes(program_p.nodes.data()),
      rules(program_p.rules.data()),
      first_unchecked_slot(program_p.first_unchecked_slot),
      name_separator(program_p.name_separator),
      program(program_p),
      packrat(allocator, token_iterator.Position(), program_p.packrat_slots) {}

  ParseResult* MatchRoot() {
    if constexpr (!BUILD) {
      if (state.symbol == TokenSymbol::AUTOCOMPLETE_CURSOR) {
        SuggestionScope scope(state);
        program.node_matchers[MatchProgram::ROOT]->AddSuggestion(state);
        return nullptr;
      }
    }
    return MatchIfStarts(nodes[MatchProgram::ROOT]);
  }

  MatchState state;

 private:
  using MatchFunction = ParseResult* (*)(MatchDriver&, const MatchNode&);

  template<ParseResult* (MatchDriver::*MATCH)(const MatchNode&)>
  static ParseResult* Run(MatchDriver& driver, const MatchNode& node) {
    return (driver.*MATCH)(node);
  }

  [[gnu::always_inline]] ParseResult* Match(const MatchNode& node) {
    static constexpr std::array<MatchFunction, 8> FUNCTIONS{
      &Run<&MatchDriver::MatchKeyword>,   &Run<&MatchDriver::MatchChoice>,
      &Run<&MatchDriver::MatchAtomic>,    &Run<&MatchDriver::MatchList>,
      &Run<&MatchDriver::MatchCommaList>, &Run<&MatchDriver::MatchChain>,
      &Run<&MatchDriver::MatchRepeat>,    &Run<&MatchDriver::MatchMemoized>};
    static_assert(static_cast<idx_t>(MatchOp::MEMOIZED) + 1 ==
                  FUNCTIONS.size());
    return FUNCTIONS[static_cast<idx_t>(node.op)](*this, node);
  }

  [[gnu::always_inline]] uint64_t Candidates(uint32_t slot, uint64_t mask) {
    const auto word = slot / StartBlock::SLOTS;
    const auto shift = slot % StartBlock::SLOTS;
    const auto starting = (state.start_row[word] >> shift) & mask;
    if (slot >= first_unchecked_slot) {
      return starting;
    }
    const auto weak =
      (state.start_row[word + StartBlock::WEAK] >> shift) & starting;
    if (!weak) {
      return starting;
    }
    const auto next = state.position + 1;
    const auto next_symbol = state.tokens[next].symbol;
    const auto follow =
      state.StartRow(next_symbol)[word + StartBlock::FOLLOW] >> shift;
    auto rejected = weak & ~follow;
    if (rejected) {
      state.max_token_index = std::max(state.max_token_index, next);
    }
    if (next_symbol == name_separator && rejected != weak) {
      rejected |= RejectedAfterName(word, shift, weak & ~rejected);
    }
    return starting & ~rejected;
  }

  [[gnu::noinline]] uint64_t RejectedAfterName(idx_t word, idx_t shift,
                                               uint64_t weak) {
    const auto name = state.position + 2;
    const auto name_word = program.name_slot / StartBlock::SLOTS;
    const auto both_words =
      state.start_row[name_word] &
      state.StartRow(state.tokens[name].symbol)[name_word];
    if (!(both_words >> (program.name_slot % StartBlock::SLOTS) & 1)) {
      return 0;
    }
    const auto after_name =
      state.StartRow(
        state.tokens[name + 1].symbol)[word + StartBlock::AFTER_NAME] >>
      shift;
    const auto rejected = weak & ~after_name;
    if (rejected) {
      state.max_token_index = std::max(state.max_token_index, name + 1);
    }
    return rejected;
  }

  [[gnu::always_inline]] ParseResult* MatchIfStarts(const MatchNode& node) {
    if (node.op == MatchOp::KEYWORD) {
      return state.symbol == node.symbol ? MatchKeyword(node) : nullptr;
    }
    if (node.op == MatchOp::CHOICE) {
      return MatchChoice(node);
    }
    return Candidates(node.start_slot, 1) ? Match(node) : nullptr;
  }

  [[gnu::always_inline]] ParseResult* MatchChild(const MatchNode& child) {
    if (!(child.flags & MatchNode::OPTIONAL)) {
      return MatchIfStarts(child);
    }
    const auto start = state.position;
    auto result = InOwnScope([&] { return MatchIfStarts(child); });
    if (!result) {
      state.ReturnTo(start);
      return &EMPTY_PARSE_RESULT;
    }
    if constexpr (BUILD) {
      result =
        SetTokens(state.allocator->Make<OptionalParseResult>(*result), start);
    }
    return result;
  }

  template<typename MATCH>
  [[gnu::always_inline]] ParseResult* InOwnScope(MATCH&& match) {
    if constexpr (BUILD) {
      return match();
    } else {
      SuggestionScope scope(state);
      return match();
    }
  }

  ParseResult* SetTokens(ParseResult* result, idx_t start) const {
    result->tokens = {static_cast<uint32_t>(start),
                      static_cast<uint32_t>(state.position)};
    return result;
  }
  ParseResult* Finish(ParseResult* result, uint32_t rule, idx_t start) const {
    result->rule = rules[rule];
    return SetTokens(result, start);
  }

  ParseResult* MatchKeyword(const MatchNode&) {
    const auto start = state.position;
    auto& token = state.Consume();
    if constexpr (BUILD) {
      return SetTokens(state.allocator->Make<KeywordParseResult>(token.text),
                       start);
    } else {
      return &EMPTY_PARSE_RESULT;
    }
  }

  ParseResult* MatchAtomic(const MatchNode& node) {
    const auto start = state.position;
    auto result = program.atomics[node.atomic].get().MatchAtomic(state);
    if constexpr (BUILD) {
      return result ? Finish(result, node.rule, start) : nullptr;
    } else {
      return result;
    }
  }

  [[gnu::noinline]] ParseResult* MatchChoice(const MatchNode& choice) {
    const auto start = state.position;
    const auto alternatives = nodes + choice.first_child;
    auto slot = choice.start_slot;
    for (idx_t block = 0; block < choice.child_count;
         block += StartBlock::SLOTS) {
      if (block) {
        state.ReturnTo(start);
        slot += StartBlock::SLOTS *
                (slot < first_unchecked_slot ? StartBlock::CHECKED_WORDS : 1);
      }
      auto candidates = Candidates(slot, LowBits(choice.child_count - block));
      while (candidates) {
        state.ReturnTo(start);
        const auto index = block + std::countr_zero(candidates);
        auto result = InOwnScope([&] { return Match(alternatives[index]); });
        if (result) {
          return ChoiceResult(choice, *result, index, start);
        }
        candidates &= candidates - 1;
      }
    }
    return nullptr;
  }

  ParseResult* ChoiceResult(const MatchNode& choice, ParseResult& alternative,
                            idx_t index, idx_t start) {
    if constexpr (!BUILD) {
      return &alternative;
    } else {
      if ((choice.flags & MatchNode::COLLAPSIBLE) && alternative.GetRule()) {
        return &alternative;
      }
      auto result = SetTokens(
        state.allocator->Make<ChoiceParseResult>(alternative, index), start);
      if (!choice.rule) {
        return result;
      }
      auto list = state.allocator->MakeList<ListParseResult>(1);
      list->SetChild(0, *result);
      return Finish(list, choice.rule, start);
    }
  }

  ParseResult* MatchRepeat(const MatchNode& repeat)
    requires(BUILD)
  {
    const auto start = state.position;
    const auto& element = nodes[repeat.first_child];
    auto result = Match(element);
    if (!result) {
      return nullptr;
    }
    const auto children_begin = state.allocator->ChildCount();
    idx_t end;
    do {
      state.allocator->PushChild(*result);
      end = state.position;
      result = Candidates(repeat.start_slot, 1) ? Match(element) : nullptr;
    } while (result);
    state.ReturnTo(end);
    return Finish(
      state.allocator->TakeChildren<RepeatParseResult>(children_begin),
      repeat.rule, start);
  }

  ParseResult* MatchRepeat(const MatchNode& repeat)
    requires(!BUILD)
  {
    const auto& element = nodes[repeat.first_child];
    if (!Match(element)) {
      return nullptr;
    }
    while (state.symbol != TokenSymbol::AUTOCOMPLETE_CURSOR) {
      const auto end = state.position;
      if (!Candidates(repeat.start_slot, 1) || !Match(element)) {
        state.ReturnTo(end);
        return &EMPTY_PARSE_RESULT;
      }
    }
    program.node_matchers[repeat.first_child]->AddSuggestion(state);
    return &EMPTY_PARSE_RESULT;
  }

  ParseResult* MatchList(const MatchNode& list)
    requires(BUILD)
  {
    StackDepth::Check();
    const auto start = state.position;
    const auto children = nodes + list.first_child;
    auto result = children->flags & MatchNode::OPTIONAL ? MatchChild(*children)
                                                        : Match(*children);
    if (!result) {
      return nullptr;
    }
    auto results = state.allocator->MakeList<ListParseResult>(list.child_count);
    results->SetChild(0, *result);
    for (idx_t i = 1; i < list.child_count; i++) {
      result = MatchChild(children[i]);
      if (!result) {
        return nullptr;
      }
      results->SetChild(i, *result);
    }
    return Finish(results, list.rule, start);
  }

  ParseResult* MatchList(const MatchNode& list)
    requires(!BUILD)
  {
    return RecognizeList(list.first_child, list.child_count,
                         !(list.flags & MatchNode::NO_SUGGESTIONS));
  }

  ParseResult* MatchCommaList(const MatchNode& list)
    requires(BUILD)
  {
    StackDepth::Check();
    const auto start = state.position;
    const auto& element = nodes[list.first_child];
    const auto separator =
      nodes[list.first_child + list.child_count - 1].symbol;
    auto result = Match(element);
    if (!result) {
      return nullptr;
    }
    const auto children_begin = state.allocator->ChildCount();
    state.allocator->PushChild(*result);
    while (state.symbol == separator) {
      const auto after_separator = state.position + 1;
      state.SetPosition(after_separator);
      result = MatchIfStarts(element);
      if (!result) {
        state.ReturnTo(after_separator);
        break;
      }
      state.allocator->PushChild(*result);
    }
    return Finish(
      state.allocator->TakeChildren<ListParseResult>(children_begin), list.rule,
      start);
  }

  ParseResult* MatchCommaList(const MatchNode& list)
    requires(!BUILD)
  {
    return MatchList(list);
  }

  ParseResult* MatchChain(const MatchNode& node)
    requires(BUILD)
  {
    StackDepth::Check();
    const auto start = state.position;
    const auto& chain = program.chains[node.chain];
    const auto levels = program.chain_levels.data() + chain.first_level;
    auto open = LowBits(node.chain_level + 1);
    ParseResult* result;
    if (const auto prefixes = Candidates(chain.prefix_slot, open)) {
      const auto level = std::bit_width(prefixes) - 1;
      result = MatchLevel(levels[level], nullptr, start);
      open &= ~LowBits(level + 1);
    } else {
      result = MatchIfStarts(nodes[levels->first_child + levels->core]);
      if (result && !result->GetRule()) {
        result = MatchLevel(*levels, result, start);
        open &= ~LowBits(1);
      }
    }
    while (result) {
      const auto suffixes = Candidates(chain.suffix_slot, open);
      if (!suffixes) {
        break;
      }
      const auto level = std::countr_zero(suffixes);
      result = MatchLevel(levels[level], result, start);
      open &= ~LowBits(level + 1);
    }
    return result;
  }

  ParseResult* MatchChain(const MatchNode& node)
    requires(!BUILD)
  {
    auto& level = program.chain_levels[program.chains[node.chain].first_level +
                                       node.chain_level];
    return RecognizeList(level.first_child, level.child_count, true);
  }

  [[gnu::noinline]] ParseResult* MatchLevel(const ChainLevel& level,
                                            ParseResult* core, idx_t start) {
    const auto children = nodes + level.first_child;
    auto results =
      state.allocator->MakeList<ListParseResult>(level.child_count);
    bool only_core = true;
    auto match_optionals = [&](idx_t begin, idx_t end) {
      for (idx_t i = begin; i < end; i++) {
        auto result = MatchChild(children[i]);
        only_core = only_core && result == &EMPTY_PARSE_RESULT;
        results->SetChild(i, *result);
      }
    };
    if (core) {
      for (idx_t i = 0; i < level.core; i++) {
        results->SetChild(i, EMPTY_PARSE_RESULT);
      }
    } else {
      match_optionals(0, level.core);
      core = MatchIfStarts(children[level.core]);
      if (!core) {
        return nullptr;
      }
    }
    results->SetChild(level.core, *core);
    match_optionals(level.core + 1, level.child_count);
    if (only_core && core->GetRule()) {
      return core;
    }
    return Finish(results, level.rule, start);
  }

  ParseResult* MatchMemoized(const MatchNode& node) {
    const auto start = state.position;
    auto& entry = packrat.Entry(node.packrat_slot, start);
    if (entry.token_index_after == ParserPackratEntry::NOT_ATTEMPTED) {
      entry.result = Match(nodes[node.first_child]);
      entry.token_index_after = entry.result
                                  ? static_cast<uint32_t>(state.position)
                                  : ParserPackratEntry::NO_MATCH;
      RecordAnnotations(entry, start);
    } else if (entry.result) {
      state.SetPosition(entry.token_index_after);
      RestoreAnnotations(entry, start);
    }
    return entry.result;
  }

  void RecordAnnotations(ParserPackratEntry& entry, idx_t start) {
    if constexpr (!BUILD) {
      if (state.annotate_tokens && entry.result) {
        entry.annotations = static_cast<uint32_t>(annotations.size());
        for (auto& token :
             state.tokens.subspan(start, state.position - start)) {
          annotations.push_back(token.type);
        }
      }
    }
  }

  void RestoreAnnotations(const ParserPackratEntry& entry, idx_t start) {
    if constexpr (!BUILD) {
      if (state.annotate_tokens) {
        auto annotation = annotations.begin() + entry.annotations;
        for (auto& token :
             state.tokens.subspan(start, state.position - start)) {
          token.type = *annotation++;
        }
      }
    }
  }

  ParseResult* RecognizeList(uint32_t first_child, idx_t child_count,
                             bool suggests) {
    StackDepth::Check();
    SuggestionScope scope(state);
    auto& suggestions = *state.suggestions;
    const auto suggestion_count = suggestions.size();
    bool matched = true;
    for (idx_t child = first_child;
         matched && child < first_child + child_count; child++) {
      if (state.symbol != TokenSymbol::AUTOCOMPLETE_CURSOR) {
        matched = MatchChild(nodes[child]);
      } else {
        matched = suggests && program.node_matchers[child]->AddSuggestion(
                                state) == SuggestionType::OPTIONAL;
      }
    }
    if (!suggests) {
      suggestions.erase(suggestions.begin() + suggestion_count,
                        suggestions.end());
      packrat.Clear();
    }
    return matched ? &EMPTY_PARSE_RESULT : nullptr;
  }

  const MatchNode* nodes;
  const CompiledGrammarRule* const* rules;
  const uint32_t first_unchecked_slot;
  const uint16_t name_separator;
  const MatchProgram& program;
  ParserPackratCache packrat;
  std::vector<TokenType> annotations;
};

}  // namespace

ParseResult* MatchStatement(const MatchProgram& program,
                            TokenIterator& token_iterator,
                            ParseResultAllocator& allocator,
                            idx_t& max_token_index) {
  MatchDriver<true> driver(program, token_iterator, allocator);
  driver.state.allocator = &allocator;
  auto result = driver.MatchRoot();
  if (result) {
    token_iterator.SetPosition(driver.state.position);
  }
  max_token_index =
    std::max(driver.state.max_token_index, driver.state.position);
  return result;
}

void RecognizeStatements(const MatchProgram& program,
                         TokenIterator& token_iterator, Allocator& memory,
                         std::vector<MatcherSuggestion>& suggestions,
                         bool annotate_tokens) {
  ParseResultAllocator allocator(memory);
  while (true) {
    MatchDriver<false> driver(program, token_iterator, allocator);
    driver.state.suggestions = &suggestions;
    driver.state.annotate_tokens = annotate_tokens;
    if (!driver.MatchRoot()) {
      return;
    }
    token_iterator.SetPosition(driver.state.position);
    allocator.Reset();
  }
}

}  // namespace duckdb
