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

#include "solr_synonyms_tokenizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <cstring>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {
namespace {

void SplitLine(std::string_view line, size_t line_number,
               TrackedVector<std::string_view>& parts) {
  parts.clear();
  for (std::string_view part : absl::StrSplit(line, ',')) {
    part = absl::StripAsciiWhitespace(part);
    if (part.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "expand_solr_synonyms: failed to parse synonyms: Failed parse line ",
          line_number));
    }
    parts.push_back(part);
  }

  absl::c_sort(parts);
  parts.erase(std::unique(parts.begin(), parts.end()), parts.end());
}

class SynonymsLines {
 public:
  SynonymsLines(std::string_view input, TrackedAllocator<> alloc) noexcept
    : _rest{input}, _in{alloc}, _out{alloc} {}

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
      if (line.empty() || line[0] == '#') {
        continue;
      }
      Parse(line);
      return true;
    }
    return false;
  }

  std::span<const std::string_view> Keys() const noexcept {
    return _in.empty() ? _out : _in;
  }

  std::span<const std::string_view> Out() const noexcept { return _out; }

 private:
  void Parse(std::string_view line) {
    constexpr std::string_view kArrow = "=>";
    const auto arrow = line.find(kArrow);
    if (arrow == std::string_view::npos) {
      _in.clear();
      SplitLine(line, _line_number, _out);
      return;
    }
    const auto rhs = line.substr(arrow + kArrow.size());
    if (rhs.find(kArrow) != std::string_view::npos) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("expand_solr_synonyms: failed to parse synonyms: More than one "
                "explicit mapping specified on the line ",
                _line_number));
    }
    SplitLine(line.substr(0, arrow), _line_number, _in);
    SplitLine(rhs, _line_number, _out);
  }

  std::string_view _rest;
  size_t _line_number = 0;
  bool _done = false;
  TrackedVector<std::string_view> _in;
  TrackedVector<std::string_view> _out;
};

}  // namespace

SolrSynonymsTokenizer::SolrSynonymsTokenizer(
  TrackedAllocator<> alloc, duckdb::shared_ptr<const State> state) noexcept
  : TypedTokenizer{alloc, kTraits}, _state(std::move(state)) {
  SDB_ASSERT(_state);
}

duckdb::unique_ptr<SolrSynonymsTokenizer::State>
SolrSynonymsTokenizer::MakeState(TrackedAllocator<> account,
                                 std::string_view text) {
  duckdb::unique_ptr<State> state{new (account) State{account}};
  const TrackedAllocator<> alloc{state->budget};

  std::string_view input;
  if (!text.empty()) {
    state->text = MakeTrackedUniqueForOverwrite<char[]>(alloc, text.size());
    std::memcpy(state->text.get(), text.data(), text.size());
    input = {state->text.get(), text.size()};
  }

  size_t keys = 0;
  size_t words = 0;
  for (SynonymsLines lines{input, alloc}; lines.Next();) {
    keys += lines.Keys().size();
    words += lines.Out().size();
  }
  if (words != 0) {
    state->words =
      MakeTrackedUniqueForOverwrite<std::string_view[]>(alloc, words);
  }
  state->synonyms.Reserve(keys);

  auto* next = state->words.get();
  for (SynonymsLines lines{input, alloc}; lines.Next();) {
    const dict::TermList list{{next, lines.Out().size()}};
    next = absl::c_copy(lines.Out(), next);
    for (const std::string_view synonym : lines.Keys()) {
      state->synonyms[synonym] = list;
    }
  }

  return state;
}

Tokenizer::ptr SolrSynonymsTokenizer::Make(const Options& opts,
                                           const MakeContext& ctx) {
  return MakeSynonyms<SolrSynonymsTokenizer>(opts, ctx);
}

template<TokenLayout Layout, typename Sink>
bool SolrSynonymsTokenizer::DoFill(const duckdb::string_t& raw, Sink& sink) {
  if (const auto* list = _state->synonyms.Find(raw)) {
    for (const std::string_view synonym : *list) {
      sink.template Emit<Layout>(MakeTermView(synonym), 1);
    }
  } else {
    sink.template Emit<Layout>(raw, 1);
  }
  return true;
}

template class TypedTokenizer<SolrSynonymsTokenizer>;
template struct TypedTokenExpander<SolrSynonymsTokenizer>;

}  // namespace irs::analysis
