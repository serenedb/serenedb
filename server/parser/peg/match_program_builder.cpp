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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <array>
#include <bit>
#include <functional>
#include <span>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/peg/match_program.hpp"
#include "server/parser/peg/matcher/choice.hpp"
#include "server/parser/peg/matcher/keyword.hpp"
#include "server/parser/peg/matcher/list_matcher.hpp"
#include "server/parser/peg/matcher/optional.hpp"
#include "server/parser/peg/matcher/repeat.hpp"

namespace duckdb {
namespace {

constexpr idx_t WORD_BITS = 64;
constexpr uint32_t NONE = std::numeric_limits<uint32_t>::max();

struct SetBit {
  static constexpr idx_t PLAIN_WORD = static_cast<idx_t>(TokenClass::WORD);
  static constexpr idx_t ANYTHING = TokenSymbol::PAST_THE_END;
  static constexpr idx_t FIRST_CATEGORY = TokenSymbol::PAST_THE_END + 1;
  static constexpr idx_t ANY_OPERATOR =
    FIRST_CATEGORY + keyword_categories_t::MAX_CATEGORY_ID;
  static constexpr idx_t FIRST_LITERAL = ANY_OPERATOR + 1;

  static idx_t FromSymbol(uint16_t symbol) {
    return symbol < FIRST_CATEGORY ? symbol
                                   : symbol + (FIRST_LITERAL - FIRST_CATEGORY);
  }
  static uint16_t ToSymbol(idx_t bit) {
    return static_cast<uint16_t>(
      bit < FIRST_LITERAL ? bit : bit - (FIRST_LITERAL - FIRST_CATEGORY));
  }
};

constexpr uint64_t WordBits(keyword_categories_t categories) {
  if (categories == keyword_categories_t()) {
    return uint64_t(1) << SetBit::PLAIN_WORD;
  }
  return uint64_t(static_cast<uint8_t>(categories)) << SetBit::FIRST_CATEGORY;
}

constexpr uint64_t ALL_WORDS =
  WordBits(keyword_categories_t()) | WordBits(~keyword_categories_t());
constexpr uint64_t ALL_OPERATORS = uint64_t(1) << SetBit::ANY_OPERATOR;
constexpr uint64_t ALL_CLASSES = ALL_WORDS | ALL_OPERATORS;

TokenClass LiteralClass(std::string_view text) {
  if (absl::ascii_isdigit(text.front())) {
    return TokenClass::NUMBER;
  }
  if (Tokenizer::CharacterIsKeyword(text.front())) {
    return TokenClass::WORD;
  }
  return Tokenizer::GetTokenClass(TokenType::OPERATOR, text);
}

template<typename Visit>
void VisitChildren(const Matcher& matcher, Visit&& visit) {
  switch (matcher.Type()) {
    case MatcherType::LIST:
      for (auto& child : downCast<ListMatcher>(matcher).matchers) {
        visit(child.get());
      }
      break;
    case MatcherType::CHOICE:
      for (auto& child : downCast<ChoiceMatcher>(matcher).matchers) {
        visit(child.get());
      }
      break;
    case MatcherType::OPTIONAL:
      visit(downCast<OptionalMatcher>(matcher).GetChildMatcher());
      break;
    case MatcherType::REPEAT:
      visit(downCast<RepeatMatcher>(matcher).GetChildMatcher());
      break;
    default:
      break;
  }
}

idx_t CoreIndex(const ListMatcher& level) {
  idx_t core = 0;
  while (level.matchers[core].get().Type() == MatcherType::OPTIONAL) {
    core++;
  }
  return core;
}

bool IsChainLevel(const Matcher& matcher) {
  if (matcher.Type() != MatcherType::LIST || !matcher.IsCollapsible()) {
    return false;
  }
  auto& list = downCast<ListMatcher>(matcher);
  idx_t mandatory = 0;
  for (auto& child : list.matchers) {
    mandatory += child.get().Type() != MatcherType::OPTIONAL;
  }
  return mandatory == 1 && !list.suppress_suggestions;
}

bool IsChoiceRule(const Matcher& matcher) {
  auto& list = downCast<ListMatcher>(matcher);
  if (!matcher.GetRule() || list.matchers.size() != 1 ||
      list.suppress_suggestions) {
    return false;
  }
  auto& child = list.matchers.front().get();
  return child.Type() == MatcherType::CHOICE &&
         child.IsCollapsible() == matcher.IsCollapsible();
}

bool HasCommaListShape(const ListMatcher& list) {
  auto& children = list.matchers;
  if (children.size() != 3 ||
      children[1].get().Type() != MatcherType::OPTIONAL ||
      children[2].get().Type() != MatcherType::OPTIONAL) {
    return false;
  }
  auto& tail = downCast<OptionalMatcher>(children[1].get()).GetChildMatcher();
  auto& separator =
    downCast<OptionalMatcher>(children[2].get()).GetChildMatcher();
  if (tail.Type() != MatcherType::REPEAT ||
      separator.Type() != MatcherType::KEYWORD) {
    return false;
  }
  auto& item = downCast<RepeatMatcher>(tail).GetChildMatcher();
  if (item.Type() != MatcherType::LIST) {
    return false;
  }
  auto& parts = downCast<ListMatcher>(item).matchers;
  return parts.size() == 2 && &parts[0].get() == &separator &&
         &parts[1].get() == &children[0].get();
}

class MatchProgramBuilder {
 public:
  MatchProgramBuilder(const MatcherAllocator& matchers,
                      const GrammarLiteralTable& literals)
    : program(literals),
      set_words(
        (SetBit::FIRST_LITERAL + literals.Literals().size()) / WORD_BITS + 1),
      class_bits(set_words * WORD_BITS),
      category_words(set_words * keyword_categories_t::MAX_CATEGORY_ID),
      operators(set_words),
      numbers(matchers.MatcherCount(), NONE) {
    program.packrat_slots = matchers.PackratSlotCount();
    if (const auto dot = literals.Lookup(".").LiteralId()) {
      program.name_separator = TokenSymbol::FromLiteral(dot);
    }
    entries.reserve(matchers.MatcherCount());
    for (uint16_t id = 0; id <= TokenSymbol::END_OF_INPUT; id++) {
      const auto token_class = id == TokenSymbol::END_OF_INPUT
                                 ? TokenClass::OTHER
                                 : static_cast<TokenClass>(id);
      AddProbe(
        {.text = {}, .literal = {}, .id = id, .token_class = token_class}, id);
    }
    constexpr auto WORD = static_cast<uint16_t>(TokenClass::WORD);
    class_bits[WORD] = WordBits(keyword_categories_t());
    for (idx_t i = 0; i < keyword_categories_t::MAX_CATEGORY_ID; i++) {
      const LiteralInfo keyword(0, keyword_categories_t::CreateCategory(i));
      AddProbe({.text = {},
                .literal = keyword,
                .id = WORD,
                .token_class = TokenClass::WORD},
               SetBit::FIRST_CATEGORY + i);
    }
    for (auto& literal : literals.Literals()) {
      const auto id = TokenSymbol::FromLiteral(literal.info.LiteralId());
      const auto token_class = LiteralClass(literal.text);
      if (token_class != TokenClass::WORD) {
        AddProbe({.text = literal.text,
                  .literal = literal.info,
                  .id = id,
                  .token_class = token_class},
                 SetBit::FromSymbol(id));
        continue;
      }
      class_bits[id] = WordBits(literal.info.CategoryFlags());
      const uint64_t categories =
        static_cast<uint8_t>(literal.info.CategoryFlags());
      used_categories |= categories;
      for (auto bits = categories; bits; bits &= bits - 1) {
        AddBit(category_words.data() + std::countr_zero(bits) * set_words,
               SetBit::FromSymbol(id));
      }
    }
  }

  MatchProgram Build(const Matcher& root) {
    Reach(root);
    for (idx_t i = 0; i < entries.size(); i++) {
      VisitChildren(entries[i].matcher,
                    [&](const Matcher& child) { Reach(child); });
    }
    ComputeFilters();
    PlaceNodes();
    PlaceChains();
    SetNode(MatchProgram::ROOT, root, true);
    for (auto& entry : entries) {
      SetNodes(entry);
    }
    ResolveSlots();
    FillStartRows();
    return std::move(program);
  }

 private:
  struct Entry {
    explicit Entry(const Matcher& matcher_p) : matcher(matcher_p) {}

    std::reference_wrapper<const Matcher> matcher;
    uint32_t first_node = NONE;
    uint32_t memoized_node = NONE;
    uint32_t slot = NONE;
    uint32_t rule = 0;
    uint32_t chain = NONE;
    uint32_t nested_level = NONE;
    uint16_t chain_level = 0;
    bool visited = false;
    bool computed = false;
    bool nullable = false;
    bool ends_after_word = false;
  };

  struct Probe {
    GrammarSymbol symbol;
    idx_t bit;
  };

  struct StartFilter {
    uint64_t* start;
    uint64_t* follow;
    uint64_t* after_name;
    uint64_t* weak;
  };

  void AddProbe(const GrammarSymbol& symbol, idx_t bit) {
    probes.push_back({symbol, bit});
    if (symbol.token_class == TokenClass::OPERATOR) {
      AddBit(operators.data(), bit);
      class_bits[symbol.id] = ALL_OPERATORS;
    }
  }

  void Reach(const Matcher& matcher) {
    auto& number = numbers[matcher.Index()];
    if (number != NONE) {
      return;
    }
    number = static_cast<uint32_t>(entries.size());
    entries.emplace_back(matcher);
  }

  uint32_t Number(const Matcher& matcher) const {
    return numbers[matcher.Index()];
  }
  Entry& GetEntry(const Matcher& matcher) { return entries[Number(matcher)]; }

  uint32_t AddFilters(idx_t count) {
    const auto first = filters.size() / FilterSize();
    filters.resize(filters.size() + count * FilterSize());
    return static_cast<uint32_t>(first);
  }
  idx_t FilterSize() const { return 3 * set_words + 1; }
  StartFilter Filter(uint32_t number) {
    const auto start = filters.data() + number * FilterSize();
    return {start, start + set_words, start + 2 * set_words,
            start + 3 * set_words};
  }
  void Merge(uint64_t* target, const uint64_t* source) const {
    for (idx_t i = 0; i < set_words; i++) {
      target[i] |= source[i];
    }
  }
  static void AddBit(uint64_t* set, idx_t bit) {
    set[bit / WORD_BITS] |= uint64_t(1) << (bit % WORD_BITS);
  }
  static bool Contains(const uint64_t* set, idx_t bit) {
    return set[bit / WORD_BITS] >> (bit % WORD_BITS) & 1;
  }

  void ComputeFilters() {
    AddFilters(entries.size());
    children_first.reserve(entries.size());
    for (auto& entry : entries) {
      ComputeStart(entry);
    }
    for (auto number : children_first) {
      ComputeFollow(entries[number], Filter(number));
    }
    name_matches.resize(entries.size() * NAME_TOKENS, NONE);
    for (uint32_t number = 0; number < entries.size(); number++) {
      ComputeAfterName(entries[number], Filter(number));
    }
    for (uint32_t number = 0; number < entries.size(); number++) {
      FinishFilter(entries[number], Filter(number));
    }
    const auto names = AddFilters(1);
    *Filter(names).start = name_words;
    program.name_slot = Place(1, [&](idx_t) { return names; });
  }

  void ComputeStart(Entry& entry) {
    if (entry.computed) {
      return;
    }
    auto& matcher = entry.matcher.get();
    if (entry.visited) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Grammar rule '", matcher.GetName(),
                              "' refers to itself before it matches a token"));
    }
    entry.visited = true;
    const auto number = Number(matcher);
    const auto filter = Filter(number);
    auto add_child = [&](const Matcher& child) {
      auto& child_entry = GetEntry(child);
      if (!child_entry.computed) {
        ComputeStart(child_entry);
      }
      const auto child_filter = Filter(Number(child));
      Merge(filter.start, child_filter.start);
      *filter.weak |= *child_filter.weak;
      return child_entry.nullable;
    };
    switch (matcher.Type()) {
      case MatcherType::KEYWORD:
        AddBit(filter.start,
               SetBit::FromSymbol(downCast<KeywordMatcher>(matcher).Symbol()));
        break;
      case MatcherType::LIST:
        entry.nullable =
          absl::c_all_of(downCast<ListMatcher>(matcher).matchers, add_child);
        break;
      case MatcherType::CHOICE:
        for (auto& child : downCast<ChoiceMatcher>(matcher).matchers) {
          entry.nullable |= add_child(child);
        }
        FoldCategories(filter.start);
        break;
      case MatcherType::OPTIONAL:
        add_child(downCast<OptionalMatcher>(matcher).GetChildMatcher());
        entry.nullable = true;
        break;
      case MatcherType::REPEAT: {
        auto& item = downCast<RepeatMatcher>(matcher).GetChildMatcher();
        if (add_child(item)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Grammar repeats '", item.GetName(),
                                  "', which can match nothing"));
        }
        break;
      }
      default:
        for (auto& probe : probes) {
          if (static_cast<const AtomicMatcher&>(matcher).CanStartWith(
                probe.symbol)) {
            AddBit(probe.symbol.token_class == TokenClass::WORD ? filter.weak
                                                                : filter.start,
                   probe.bit);
          }
        }
        FoldOperators(filter);
        break;
    }
    entry.computed = true;
    children_first.push_back(number);
  }

  void FoldOperators(StartFilter filter) const {
    for (idx_t i = 0; i < set_words; i++) {
      if (operators[i] & ~filter.start[i]) {
        return;
      }
    }
    for (idx_t i = 0; i < set_words; i++) {
      filter.start[i] &= ~operators[i];
    }
    *filter.weak |= ALL_OPERATORS;
  }

  const uint64_t* CategoryWords(idx_t category) const {
    return category_words.data() + category * set_words;
  }

  void FoldCategories(uint64_t* set) const {
    uint64_t complete = 0;
    for (auto bits = used_categories; bits; bits &= bits - 1) {
      const auto words = CategoryWords(std::countr_zero(bits));
      idx_t i = 0;
      while (i < set_words && !(words[i] & ~set[i])) {
        i++;
      }
      complete |= i == set_words ? bits & -bits : 0;
    }
    for (auto bits = complete; bits; bits &= bits - 1) {
      const auto words = CategoryWords(std::countr_zero(bits));
      for (idx_t i = 0; i < set_words; i++) {
        set[i] &= ~words[i];
      }
    }
    set[0] |= complete << SetBit::FIRST_CATEGORY;
  }

  void ComputeFollow(Entry& entry, StartFilter filter) {
    if (!*filter.weak) {
      return;
    }
    auto& matcher = entry.matcher.get();
    auto add_start = [&](const Matcher& child) {
      const auto child_filter = Filter(Number(child));
      Merge(filter.follow, child_filter.start);
      *filter.follow |= *child_filter.weak;
    };
    switch (matcher.Type()) {
      case MatcherType::LIST: {
        bool prefix_nullable = true;
        bool prefix_one_word = false;
        for (auto& child : downCast<ListMatcher>(matcher).matchers) {
          auto& child_entry = GetEntry(child);
          if (prefix_nullable) {
            Merge(filter.follow, Filter(Number(child)).follow);
          }
          if (prefix_one_word) {
            add_start(child);
          }
          prefix_one_word = (prefix_nullable && child_entry.ends_after_word) ||
                            (prefix_one_word && child_entry.nullable);
          prefix_nullable = prefix_nullable && child_entry.nullable;
        }
        entry.ends_after_word = prefix_one_word;
        break;
      }
      case MatcherType::CHOICE:
      case MatcherType::OPTIONAL:
      case MatcherType::REPEAT:
        VisitChildren(matcher, [&](const Matcher& child) {
          Merge(filter.follow, Filter(Number(child)).follow);
          entry.ends_after_word |= GetEntry(child).ends_after_word;
          if (matcher.Type() == MatcherType::REPEAT && entry.ends_after_word) {
            add_start(child);
          }
        });
        break;
      default:
        entry.ends_after_word = true;
        break;
    }
  }

  void ComputeAfterName(const Entry& entry, StartFilter filter) {
    if (entry.nullable || entry.ends_after_word ||
        !(*filter.weak & ALL_WORDS) ||
        !Contains(filter.follow, SetBit::FromSymbol(program.name_separator))) {
      return;
    }
    const auto match = MatchName(entry.matcher, 0);
    Merge(filter.after_name, NameSet(match));
    if (name_ends[match] ||
        !Contains(filter.after_name, TokenSymbol::AUTOCOMPLETE_CURSOR)) {
      AddBit(filter.after_name, SetBit::ANYTHING);
    }
  }

  uint64_t* NameSet(uint32_t match) {
    return name_sets.data() + match * set_words;
  }

  uint32_t MatchName(const Matcher& matcher, idx_t matched_tokens) {
    auto& known = name_matches[Number(matcher) * NAME_TOKENS + matched_tokens];
    if (known != NONE) {
      return known;
    }
    const auto match = static_cast<uint32_t>(name_ends.size());
    known = match;
    name_ends.push_back(0);
    name_sets.resize(name_sets.size() + set_words);
    const uint8_t begin = 1 << matched_tokens;
    uint8_t ends = 0;
    switch (matcher.Type()) {
      case MatcherType::KEYWORD: {
        const auto symbol = downCast<KeywordMatcher>(matcher).Symbol();
        const bool takes_token =
          matched_tokens == 1
            ? symbol == program.name_separator
            : matched_tokens == 2 && class_bits[symbol] & ALL_WORDS;
        ends = takes_token ? begin << 1 : 0;
        break;
      }
      case MatcherType::LIST:
        ends = begin;
        for (auto& child : downCast<ListMatcher>(matcher).matchers) {
          ends = ContinueName(child, ends, match);
        }
        break;
      case MatcherType::CHOICE:
        for (auto& child : downCast<ChoiceMatcher>(matcher).matchers) {
          ends |= ContinueName(child, begin, match);
        }
        break;
      case MatcherType::OPTIONAL:
        ends = begin | ContinueName(
                         downCast<OptionalMatcher>(matcher).GetChildMatcher(),
                         begin, match);
        break;
      case MatcherType::REPEAT: {
        uint8_t repeated = 0;
        for (uint8_t next = begin; next; next = ends & ~repeated) {
          repeated |= next;
          ends |= ContinueName(
            downCast<RepeatMatcher>(matcher).GetChildMatcher(), next, match);
        }
        break;
      }
      default: {
        const auto filter = Filter(Number(matcher));
        if (matched_tokens == 1) {
          ends =
            Contains(filter.start, SetBit::FromSymbol(program.name_separator))
              ? begin << 1
              : 0;
        } else if (const auto words = *filter.weak & ALL_WORDS) {
          ends = begin << 1;
          name_words &= words;
          if (matched_tokens == 2) {
            AddBit(NameSet(match), TokenSymbol::AUTOCOMPLETE_CURSOR);
          }
        }
        break;
      }
    }
    name_ends[match] = ends;
    return match;
  }

  uint8_t ContinueName(const Matcher& matcher, uint8_t begins, uint32_t match) {
    uint8_t ends = 0;
    for (idx_t matched_tokens = 0; matched_tokens < NAME_TOKENS;
         matched_tokens++) {
      if (begins >> matched_tokens & 1) {
        const auto child_match = MatchName(matcher, matched_tokens);
        Merge(NameSet(match), NameSet(child_match));
        ends |= name_ends[child_match];
      }
    }
    if (begins >> NAME_TOKENS & 1) {
      const auto filter = Filter(Number(matcher));
      Merge(NameSet(match), filter.start);
      *NameSet(match) |= *filter.weak;
      ends |= GetEntry(matcher).nullable ? 1 << NAME_TOKENS : 0;
    }
    return ends;
  }

  void FinishFilter(const Entry& entry, StartFilter filter) {
    if (entry.nullable) {
      std::fill_n(filter.start, set_words, ~uint64_t(0));
    } else if (*filter.weak && !entry.ends_after_word) {
      AddBit(filter.follow, TokenSymbol::AUTOCOMPLETE_CURSOR);
      return;
    }
    *filter.start |= *filter.weak;
    *filter.weak = 0;
    std::fill_n(filter.follow, set_words, 0);
  }

  void PlaceNodes() {
    uint32_t node_count = MatchProgram::ROOT + 1;
    program.rules.reserve(entries.size());
    program.rules.push_back(nullptr);
    for (auto& entry : entries) {
      auto& matcher = entry.matcher.get();
      if (auto rule = matcher.GetRule()) {
        entry.rule = static_cast<uint32_t>(program.rules.size());
        program.rules.push_back(rule.get());
      }
      switch (matcher.Type()) {
        case MatcherType::LIST:
        case MatcherType::CHOICE:
        case MatcherType::REPEAT:
          entry.first_node = node_count;
          VisitChildren(matcher, [&](const Matcher&) { node_count++; });
          break;
        case MatcherType::OPTIONAL:
        case MatcherType::KEYWORD:
          break;
        default:
          entry.first_node = static_cast<uint32_t>(program.atomics.size());
          program.atomics.emplace_back(
            static_cast<const AtomicMatcher&>(matcher));
          break;
      }
      if (matcher.IsPackratMemoized()) {
        entry.memoized_node = node_count++;
      }
    }
    program.nodes.resize(node_count);
    program.node_matchers.resize(node_count);
  }

  uint32_t NestedLevel(const ListMatcher& level) {
    auto& core = level.matchers[CoreIndex(level)].get();
    auto nested = &core;
    if (core.Type() == MatcherType::CHOICE) {
      if (!core.IsCollapsible()) {
        return NONE;
      }
      int most_symbols = 0;
      for (auto& alternative : downCast<ChoiceMatcher>(core).matchers) {
        const auto filter = Filter(Number(alternative));
        int symbol_count = std::popcount(*filter.weak);
        for (idx_t i = 0; i < set_words; i++) {
          symbol_count += std::popcount(filter.start[i]);
        }
        if (symbol_count > most_symbols) {
          most_symbols = symbol_count;
          nested = &alternative.get();
        }
      }
    }
    return IsChainLevel(*nested) && !nested->IsPackratMemoized()
             ? Number(*nested)
             : NONE;
  }

  void PlaceChains() {
    std::vector<uint32_t> levels;
    std::vector<bool> is_nested(entries.size());
    for (uint32_t number = 0; number < entries.size(); number++) {
      auto& entry = entries[number];
      if (!IsChainLevel(entry.matcher)) {
        continue;
      }
      levels.push_back(number);
      entry.nested_level =
        NestedLevel(downCast<ListMatcher>(entry.matcher.get()));
      if (entry.nested_level != NONE) {
        is_nested[entry.nested_level] = true;
      }
    }
    std::vector<uint32_t> outermost_first;
    for (auto top : levels) {
      if (is_nested[top] || IsInnermostChoice(entries[top])) {
        continue;
      }
      outermost_first.clear();
      for (auto level = top; level != NONE;
           level = entries[level].nested_level) {
        outermost_first.push_back(level);
      }
      AddChain(outermost_first);
    }
  }

  static bool IsInnermostChoice(const Entry& entry) {
    return entry.nested_level == NONE && IsChoiceRule(entry.matcher);
  }

  void AddChain(std::span<const uint32_t> outermost_first) {
    D_ASSERT(outermost_first.size() <= StartBlock::SLOTS);
    const auto height = outermost_first.size();
    const auto prefix_filters = AddFilters(2 * height);
    const auto suffix_filters = prefix_filters + static_cast<uint32_t>(height);
    const auto chain = static_cast<uint32_t>(program.chains.size());
    const auto first_level = static_cast<uint32_t>(program.chain_levels.size());
    auto add_start = [&](uint32_t target, const Matcher& matcher) {
      const auto filter = Filter(target);
      const auto source = Filter(Number(matcher));
      Merge(filter.start, source.start);
      Merge(filter.follow, source.follow);
      Merge(filter.after_name, source.after_name);
      *filter.start |= *source.weak & ALL_OPERATORS;
      *filter.weak |= *source.weak & ALL_WORDS;
    };
    for (uint16_t i = 0; i < height; i++) {
      auto& entry = entries[outermost_first[height - 1 - i]];
      auto& children = downCast<ListMatcher>(entry.matcher.get()).matchers;
      const auto core = CoreIndex(downCast<ListMatcher>(entry.matcher.get()));
      if (entry.chain == NONE) {
        entry.chain = chain;
        entry.chain_level = i;
      }
      program.chain_levels.push_back(
        {.first_child = entry.first_node,
         .rule = entry.rule,
         .child_count = static_cast<uint16_t>(children.size()),
         .core = static_cast<uint16_t>(core)});
      for (idx_t child = 0; child < children.size(); child++) {
        if (child != core) {
          add_start(
            (child < core ? prefix_filters : suffix_filters) + i,
            downCast<OptionalMatcher>(children[child].get()).GetChildMatcher());
        }
      }
      auto& core_matcher = children[core].get();
      if (entry.nested_level == NONE ||
          core_matcher.Type() != MatcherType::CHOICE) {
        continue;
      }
      for (auto& alternative : downCast<ChoiceMatcher>(core_matcher).matchers) {
        if (Number(alternative) != entry.nested_level) {
          add_start(prefix_filters + i, alternative);
        }
      }
    }
    const auto place = [&](uint32_t first) {
      return Place(height,
                   [&](idx_t i) { return first + static_cast<uint32_t>(i); });
    };
    program.chains.push_back({.first_level = first_level,
                              .prefix_slot = place(prefix_filters),
                              .suffix_slot = place(suffix_filters)});
  }

  template<typename GetFilter>
  uint32_t Place(idx_t count, GetFilter&& get_filter) {
    bool checks_follow = false;
    for (idx_t i = 0; i < count; i++) {
      checks_follow = checks_follow || *Filter(get_filter(i)).weak;
    }
    auto& slots = slot_filters[checks_follow];
    const auto used = slots.size() % StartBlock::SLOTS;
    if (used && used + count > StartBlock::SLOTS) {
      slots.resize(slots.size() + StartBlock::SLOTS - used, NONE);
    }
    const auto first = slots.size();
    for (idx_t i = 0; i < count; i++) {
      slots.push_back(get_filter(i));
    }
    return static_cast<uint32_t>(first * 2 + checks_follow);
  }

  uint32_t SingleSlot(const Matcher& matcher) {
    auto& entry = GetEntry(matcher);
    if (entry.slot == NONE) {
      entry.slot = Place(1, [&](idx_t) { return Number(matcher); });
    }
    return entry.slot;
  }

  void SetNodes(const Entry& entry) {
    auto& matcher = entry.matcher.get();
    if (matcher.Type() == MatcherType::OPTIONAL) {
      return;
    }
    auto node = entry.first_node;
    VisitChildren(matcher, [&](const Matcher& child) {
      SetNode(node++, child, matcher.Type() == MatcherType::LIST);
    });
    if (matcher.IsPackratMemoized()) {
      program.nodes[entry.memoized_node] = MakeNode(matcher);
      program.node_matchers[entry.memoized_node] = &matcher;
    }
  }

  void SetNode(uint32_t index, const Matcher& matcher, bool is_probed) {
    auto& node = program.nodes[index];
    auto& target = matcher.Type() == MatcherType::OPTIONAL
                     ? downCast<OptionalMatcher>(matcher).GetChildMatcher()
                     : matcher;
    if (target.Type() == MatcherType::OPTIONAL ||
        (&target != &matcher && !is_probed)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Grammar uses the optional '", matcher.GetName(),
                              "' outside of a sequence"));
    }
    if (target.IsPackratMemoized()) {
      node.op = MatchOp::MEMOIZED;
      node.packrat_slot =
        static_cast<uint16_t>(target.GetPackratSlot().GetIndex());
      node.first_child = GetEntry(target).memoized_node;
    } else {
      node = MakeNode(target);
    }
    if (&target != &matcher) {
      node.flags |= MatchNode::OPTIONAL;
    }
    if (is_probed && node.op != MatchOp::KEYWORD &&
        node.op != MatchOp::CHOICE) {
      node.start_slot = SingleSlot(target);
    }
    program.node_matchers[index] = &matcher;
  }

  MatchNode MakeNode(const Matcher& matcher) {
    auto& entry = GetEntry(matcher);
    MatchNode node;
    node.rule = entry.rule;
    node.first_child = entry.first_node;
    switch (matcher.Type()) {
      case MatcherType::KEYWORD:
        node.symbol = downCast<KeywordMatcher>(matcher).Symbol();
        break;
      case MatcherType::LIST: {
        auto& list = downCast<ListMatcher>(matcher);
        if (IsInnermostChoice(entry)) {
          node = MakeNode(list.matchers.front());
          node.rule = entry.rule;
          break;
        }
        if (entry.chain != NONE) {
          node.op = MatchOp::CHAIN;
          node.chain = entry.chain;
          node.chain_level = entry.chain_level;
          break;
        }
        if (list.comma_list && !HasCommaListShape(list)) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Grammar rule '", matcher.GetName(),
                                  "' has to be written as D (',' D)* ','?"));
        }
        node.op = list.comma_list ? MatchOp::COMMA_LIST : MatchOp::LIST;
        node.flags = list.suppress_suggestions ? MatchNode::NO_SUGGESTIONS : 0;
        node.child_count = NumericCast<uint16_t>(list.matchers.size());
        break;
      }
      case MatcherType::CHOICE: {
        auto& alternatives = downCast<ChoiceMatcher>(matcher).matchers;
        node.op = MatchOp::CHOICE;
        node.flags = matcher.IsCollapsible() ? MatchNode::COLLAPSIBLE : 0;
        node.child_count = NumericCast<uint16_t>(alternatives.size());
        if (entry.slot == NONE) {
          entry.slot = Place(alternatives.size(),
                             [&](idx_t i) { return Number(alternatives[i]); });
        }
        node.start_slot = entry.slot;
        break;
      }
      case MatcherType::REPEAT:
        node.op = MatchOp::REPEAT;
        node.start_slot = SingleSlot(matcher);
        break;
      default:
        node.op = MatchOp::ATOMIC;
        break;
    }
    return node;
  }

  void ResolveSlots() {
    for (auto& slots : slot_filters) {
      slots.resize(AlignValue<idx_t, StartBlock::SLOTS>(slots.size()), NONE);
    }
    program.first_unchecked_slot = static_cast<uint32_t>(
      slot_filters[true].size() * StartBlock::CHECKED_WORDS);
    program.row_words =
      (program.first_unchecked_slot + slot_filters[false].size()) /
      StartBlock::SLOTS;
    auto resolve = [&](uint32_t& slot) {
      slot = SlotAddress(slot / 2, slot % 2);
    };
    for (auto& node : program.nodes) {
      resolve(node.start_slot);
    }
    for (auto& chain : program.chains) {
      resolve(chain.prefix_slot);
      resolve(chain.suffix_slot);
    }
    resolve(program.name_slot);
  }

  uint32_t SlotAddress(idx_t slot, bool checks_follow) const {
    if (!checks_follow) {
      return static_cast<uint32_t>(program.first_unchecked_slot + slot);
    }
    const auto bit = slot % StartBlock::SLOTS;
    return static_cast<uint32_t>((slot - bit) * StartBlock::CHECKED_WORDS +
                                 bit);
  }

  uint64_t* Row(uint16_t symbol) {
    return program.start_rows.data() + symbol * program.row_words;
  }

  void FillStartRows() {
    program.start_rows.resize(set_words * WORD_BITS * program.row_words);
    FillClassRows();
    std::vector<uint64_t> anything_after_name(program.first_unchecked_slot /
                                              StartBlock::SLOTS);
    VisitSlots([&](StartFilter filter, uint32_t slot) {
      const auto word = slot / StartBlock::SLOTS;
      const auto bit = uint64_t(1) << (slot % StartBlock::SLOTS);
      const bool checks_follow = *filter.weak;
      VisitSymbols(filter.start, [&](uint16_t symbol) {
        const auto row = Row(symbol) + word;
        row[0] |= bit;
        if (checks_follow) {
          row[StartBlock::WEAK] &= ~bit;
        }
      });
      if (!checks_follow) {
        return;
      }
      VisitSymbols(filter.follow, [&](uint16_t symbol) {
        Row(symbol)[word + StartBlock::FOLLOW] |= bit;
      });
      if (Contains(filter.after_name, SetBit::ANYTHING)) {
        anything_after_name[word + StartBlock::AFTER_NAME] |= bit;
        return;
      }
      VisitSymbols(filter.after_name, [&](uint16_t symbol) {
        Row(symbol)[word + StartBlock::AFTER_NAME] |= bit;
      });
    });
    for (uint16_t symbol = 0; symbol < class_bits.size(); symbol++) {
      const auto row = Row(symbol);
      for (idx_t word = StartBlock::AFTER_NAME;
           word < anything_after_name.size();
           word += StartBlock::CHECKED_WORDS) {
        row[word] |= anything_after_name[word];
      }
    }
  }

  void FillClassRows() {
    std::vector<std::pair<StartFilter, uint32_t>> class_slots;
    VisitSlots([&](StartFilter filter, uint32_t slot) {
      if ((*filter.start | *filter.weak | *filter.follow | *filter.after_name) &
          ALL_CLASSES) {
        class_slots.emplace_back(filter, slot);
      }
    });
    std::vector<uint16_t> distinct;
    for (uint16_t symbol = 0; symbol < class_bits.size(); symbol++) {
      const auto bits = class_bits[symbol];
      if (!bits) {
        continue;
      }
      const auto row = Row(symbol);
      const auto same = absl::c_find_if(
        distinct, [&](uint16_t other) { return class_bits[other] == bits; });
      if (same != distinct.end()) {
        std::copy_n(Row(*same), program.row_words, row);
        continue;
      }
      distinct.push_back(symbol);
      for (auto& [filter, slot] : class_slots) {
        const auto words = row + slot / StartBlock::SLOTS;
        const auto bit = uint64_t(1) << (slot % StartBlock::SLOTS);
        const bool strong = *filter.start & bits;
        const bool weak = *filter.weak & bits;
        if (strong || weak) {
          words[0] |= bit;
        }
        if (weak && !strong) {
          words[StartBlock::WEAK] |= bit;
        }
        if (*filter.follow & bits) {
          words[StartBlock::FOLLOW] |= bit;
        }
        if (*filter.after_name & bits) {
          words[StartBlock::AFTER_NAME] |= bit;
        }
      }
    }
  }

  template<typename Visit>
  void VisitSlots(Visit&& visit) {
    for (const bool checks_follow : {false, true}) {
      auto& slots = slot_filters[checks_follow];
      for (idx_t slot = 0; slot < slots.size(); slot++) {
        if (slots[slot] != NONE) {
          visit(Filter(slots[slot]), SlotAddress(slot, checks_follow));
        }
      }
    }
  }

  template<typename Visit>
  void VisitSymbols(const uint64_t* set, Visit&& visit) const {
    for (idx_t i = 0; i < set_words; i++) {
      for (auto bits = i ? set[i] : set[i] & ~ALL_CLASSES; bits;
           bits &= bits - 1) {
        visit(SetBit::ToSymbol(i * WORD_BITS + std::countr_zero(bits)));
      }
    }
  }

  static constexpr idx_t NAME_TOKENS = 3;

  MatchProgram program;
  const idx_t set_words;
  std::vector<Probe> probes;
  std::vector<uint64_t> class_bits;
  std::vector<uint64_t> category_words;
  std::vector<uint64_t> operators;
  uint64_t used_categories = 0;
  std::vector<uint32_t> numbers;
  std::vector<Entry> entries;
  std::vector<uint32_t> children_first;
  std::vector<uint64_t> filters;
  std::vector<uint32_t> name_matches;
  std::vector<uint8_t> name_ends;
  std::vector<uint64_t> name_sets;
  uint64_t name_words = ALL_WORDS;
  std::array<std::vector<uint32_t>, 2> slot_filters;
};

}  // namespace

MatchProgram BuildMatchProgram(const MatcherAllocator& matchers,
                               const GrammarLiteralTable& literals,
                               const Matcher& root) {
  return MatchProgramBuilder(matchers, literals).Build(root);
}

}  // namespace duckdb
