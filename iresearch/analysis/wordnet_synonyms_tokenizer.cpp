////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "wordnet_synonyms_tokenizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {
namespace {

constexpr size_t kWordnetMinCountParams = 4;
constexpr size_t kWordnetMaxCountParams = 6;

bool RegexWordnet(const std::string_view input, std::string_view* result) {
  if (!input.starts_with("s(") || !input.ends_with(").")) {
    return false;
  }
  const auto params = input.substr(2, input.size() - 4);
  if (params.find(')') != std::string_view::npos) {
    return false;
  }
  *result = params;
  return true;
}

std::vector<std::string_view> ParseParams(const std::string_view line,
                                          const size_t line_number) {
  std::string_view params;

  if (!RegexWordnet(line, &params)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "expand_wordnet_synonyms: failed to parse synonyms: Failed parse line ",
        line_number));
  }

  std::vector<std::string_view> outputs = absl::StrSplit(params, ',');
  if (outputs.size() < kWordnetMinCountParams ||
      outputs.size() > kWordnetMaxCountParams) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "expand_wordnet_synonyms: failed to parse synonyms: Failed parse line ",
        line_number));
  }
  return outputs;
}

template<typename Visit>
void ForEachEntry(std::span<char> input, Visit&& visit) {
  size_t line_number{};

  for (std::string_view line :
       absl::StrSplit(std::string_view{input.data(), input.size()}, '\n')) {
    line_number++;
    if (line.ends_with('\r')) {
      line.remove_suffix(1);
    }
    if (line.empty()) {
      continue;
    }

    std::vector<std::string_view> params = ParseParams(line, line_number);

    const std::string_view syn_set_id = params[0];
    const std::string_view raw_synonym = params[2];

    if (raw_synonym.size() < 3 || raw_synonym.front() != '\'' ||
        raw_synonym.back() != '\'') {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "expand_wordnet_synonyms: failed to parse synonyms: Failed parse "
          "line ",
          line_number));
    }

    std::string_view synonym = raw_synonym.substr(1, raw_synonym.size() - 2);
    if (size_t quote = synonym.find("''"); quote != std::string_view::npos) {
      char* dst = input.data() + (synonym.data() - input.data());
      size_t size = quote + 1;
      std::string_view tail = synonym.substr(quote + 2);
      for (quote = tail.find("''"); quote != std::string_view::npos;
           quote = tail.find("''")) {
        std::memmove(dst + size, tail.data(), quote + 1);
        size += quote + 1;
        tail = tail.substr(quote + 2);
      }
      std::memmove(dst + size, tail.data(), tail.size());
      size += tail.size();
      synonym = {dst, size};
    }

    visit(synonym, syn_set_id);
  }
}

struct Entry {
  uint32_t key;
  uint32_t id_begin;
  uint32_t id_size;
};

}  // namespace

WordnetSynonymsTokenizer::WordnetSynonymsTokenizer(
  duckdb::shared_ptr<const State> state) noexcept
  : TypedTokenizer{kTraits}, _state(std::move(state)) {
  SDB_ASSERT(_state);
}

duckdb::unique_ptr<WordnetSynonymsTokenizer::State>
WordnetSynonymsTokenizer::MakeState(std::string_view text) {
  if (text.size() > std::numeric_limits<uint32_t>::max()) [[unlikely]] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("expand_wordnet_synonyms: the synonyms text "
                            "exceeds the limit of ",
                            std::numeric_limits<uint32_t>::max(), " bytes"));
  }
  auto state = duckdb::make_uniq<State>();
  if (text.empty()) {
    return state;
  }
  const TrackedAllocator<> alloc{state->budget};
  state->text.Overwrite(alloc, text.size(), [&](char* p) {
    std::memcpy(p, text.data(), text.size());
    return text.size();
  });
  char* const base = state->text.data();

  uint32_t synonyms = 0;
  TrackedVector<Entry> entries{alloc};
  entries.reserve(absl::c_count(text, '\n') + 1);
  ForEachEntry({base, text.size()},
               [&](std::string_view synonym, std::string_view id) {
                 auto& group = state->mapping[synonym];
                 if (group.size == 0) {
                   group = {.begin = synonyms++, .size = 1};
                 }
                 entries.push_back({
                   .key = group.begin,
                   .id_begin = static_cast<uint32_t>(id.data() - base),
                   .id_size = static_cast<uint32_t>(id.size()),
                 });
               });
  if (entries.empty()) {
    return state;
  }

  const auto id_of = [&](const Entry& entry) {
    return std::string_view{base + entry.id_begin, entry.id_size};
  };
  absl::c_sort(entries, [&](const Entry& lhs, const Entry& rhs) {
    return lhs.key != rhs.key ? lhs.key < rhs.key : id_of(lhs) < id_of(rhs);
  });
  entries.erase(std::ranges::unique(entries,
                                    [&](const Entry& lhs, const Entry& rhs) {
                                      return lhs.key == rhs.key &&
                                             id_of(lhs) == id_of(rhs);
                                    })
                  .begin(),
                entries.end());

  TrackedVector<uint32_t> starts{alloc};
  starts.reserve(synonyms + 1);
  state->ids.Overwrite(alloc, entries.size(), [&](std::string_view* ids) {
    for (size_t i = 0; i != entries.size(); ++i) {
      if (i == 0 || entries[i].key != entries[i - 1].key) {
        starts.push_back(static_cast<uint32_t>(i));
      }
      ids[i] = id_of(entries[i]);
    }
    return entries.size();
  });
  starts.push_back(static_cast<uint32_t>(entries.size()));
  state->mapping.ForEachMapped([&](Group& group) {
    group = {
      .begin = starts[group.begin],
      .size = starts[group.begin + 1] - starts[group.begin],
    };
  });

  return state;
}

Tokenizer::ptr WordnetSynonymsTokenizer::Make(const Options& opts,
                                              const MakeContext& ctx) {
  return MakeSynonyms<WordnetSynonymsTokenizer>(opts, ctx);
}

template<TokenLayout Layout, typename Sink>
bool WordnetSynonymsTokenizer::DoFill(const duckdb::string_t& raw, Sink& sink) {
  if (const auto* group = _state->mapping.Find(raw)) {
    for (const std::string_view id : _state->Ids(*group)) {
      sink.template Emit<Layout>(MakeTermView(id), 1);
    }
  } else {
    sink.template Emit<Layout>(raw, 1);
  }
  return true;
}

template class TypedTokenizer<WordnetSynonymsTokenizer>;
template struct TypedTokenExpander<WordnetSynonymsTokenizer>;

}  // namespace irs::analysis
