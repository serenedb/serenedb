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
#include <array>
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

[[noreturn]] void ThrowBadLine(size_t line_number) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG(
      "expand_wordnet_synonyms: failed to parse synonyms: Failed parse line ",
      line_number));
}

using Params = std::array<std::string_view, kWordnetMaxCountParams>;

void ParseParams(std::string_view line, size_t line_number, Params& out) {
  std::string_view params;
  if (!RegexWordnet(line, &params)) {
    ThrowBadLine(line_number);
  }
  size_t count = 0;
  for (const std::string_view param : absl::StrSplit(params, ',')) {
    if (count == out.size()) {
      ThrowBadLine(line_number);
    }
    out[count++] = param;
  }
  if (count < kWordnetMinCountParams) {
    ThrowBadLine(line_number);
  }
}

class WordnetEntries {
 public:
  explicit WordnetEntries(std::span<char> input) noexcept
    : _input{input}, _rest{input.data(), input.size()} {}

  bool Next() {
    while (!_done) {
      const auto end = _rest.find('\n');
      auto line = _rest.substr(0, end);
      if (end == std::string_view::npos) {
        _done = true;
      } else {
        _rest.remove_prefix(end + 1);
      }
      ++_line_number;
      if (line.ends_with('\r')) {
        line.remove_suffix(1);
      }
      if (line.empty()) {
        continue;
      }
      Parse(line);
      return true;
    }
    return false;
  }

  std::string_view Synonym() const noexcept { return _synonym; }
  std::string_view Id() const noexcept { return _id; }

 private:
  void Parse(std::string_view line) {
    Params params;
    ParseParams(line, _line_number, params);

    _id = params[0];
    const std::string_view raw_synonym = params[2];

    if (raw_synonym.size() < 3 || raw_synonym.front() != '\'' ||
        raw_synonym.back() != '\'') {
      ThrowBadLine(_line_number);
    }

    _synonym = raw_synonym.substr(1, raw_synonym.size() - 2);
    if (size_t quote = _synonym.find("''"); quote != std::string_view::npos) {
      char* dst = _input.data() + (_synonym.data() - _input.data());
      size_t size = quote + 1;
      std::string_view tail = _synonym.substr(quote + 2);
      for (quote = tail.find("''"); quote != std::string_view::npos;
           quote = tail.find("''")) {
        std::memmove(dst + size, tail.data(), quote + 1);
        size += quote + 1;
        tail = tail.substr(quote + 2);
      }
      std::memmove(dst + size, tail.data(), tail.size());
      size += tail.size();
      _synonym = {dst, size};
    }
  }

  std::span<char> _input;
  std::string_view _rest;
  std::string_view _synonym;
  std::string_view _id;
  size_t _line_number = 0;
  bool _done = false;
};

struct Entry {
  uint32_t key;
  uint32_t id_begin;
  uint32_t id_size;
};

}  // namespace

WordnetSynonymsTokenizer::WordnetSynonymsTokenizer(
  TrackedAllocator<> alloc, duckdb::shared_ptr<const State> state) noexcept
  : TypedTokenizer{alloc, kTraits}, _state(std::move(state)) {
  SDB_ASSERT(_state);
}

duckdb::unique_ptr<WordnetSynonymsTokenizer::State>
WordnetSynonymsTokenizer::MakeState(TrackedAllocator<> account,
                                    std::string_view text) {
  if (text.size() > std::numeric_limits<uint32_t>::max()) [[unlikely]] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("expand_wordnet_synonyms: the synonyms text "
                            "exceeds the limit of ",
                            std::numeric_limits<uint32_t>::max(), " bytes"));
  }
  duckdb::unique_ptr<State> state{new (account) State{account}};
  if (text.empty()) {
    return state;
  }
  const TrackedAllocator<> alloc{state->budget};
  state->text = MakeTrackedUniqueForOverwrite<char[]>(alloc, text.size());
  auto* const base = state->text.get();
  std::memcpy(base, text.data(), text.size());

  TrackedVector<Entry> entries{alloc};
  entries.reserve(absl::c_count(text, '\n') + 1);
  TrackedVector<uint32_t> bounds{alloc};
  for (WordnetEntries lines{{base, text.size()}}; lines.Next();) {
    auto& group = state->mapping[lines.Synonym()];
    if (group.size == 0) {
      group.begin = static_cast<uint32_t>(bounds.size());
      bounds.push_back(0);
    }
    ++group.size;
    ++bounds[group.begin];
    const auto id = lines.Id();
    entries.push_back({
      .key = group.begin,
      .id_begin = static_cast<uint32_t>(id.data() - base),
      .id_size = static_cast<uint32_t>(id.size()),
    });
  }
  if (entries.empty()) {
    return state;
  }

  uint32_t total = 0;
  for (auto& bound : bounds) {
    total += std::exchange(bound, total);
  }
  bounds.push_back(total);
  state->ids =
    MakeTrackedUniqueForOverwrite<std::string_view[]>(alloc, entries.size());
  auto* const ids = state->ids.get();
  for (const auto& entry : entries) {
    ids[bounds[entry.key]++] = {base + entry.id_begin, entry.id_size};
  }
  entries = TrackedVector<Entry>{alloc};

  uint32_t begin = 0;
  uint32_t out = 0;
  for (size_t key = 0; key + 1 < bounds.size(); ++key) {
    const std::span range{ids + begin, ids + bounds[key]};
    absl::c_sort(range);
    const auto unique = range.first(
      static_cast<size_t>(std::ranges::unique(range).begin() - range.begin()));
    if (out != begin) {
      absl::c_move(unique, ids + out);
    }
    begin = bounds[key];
    bounds[key] = out;
    out += static_cast<uint32_t>(unique.size());
  }
  bounds.back() = out;
  state->mapping.ForEachMapped([&](Group& group) {
    group = {
      .begin = bounds[group.begin],
      .size = bounds[group.begin + 1] - bounds[group.begin],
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
