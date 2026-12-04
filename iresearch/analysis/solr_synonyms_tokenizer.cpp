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
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <cstring>
#include <duckdb/common/crypto/md5.hpp>
#include <string_view>
#include <utility>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {
namespace {

SolrSynonymsTokenizer::SynonymsList SplitLine(const std::string_view line,
                                              const size_t line_number) {
  std::vector<std::string_view> outputs(absl::StrSplit(line, ','));

  for (auto& s : outputs) {
    s = absl::StripAsciiWhitespace(s);
    if (s.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "expand_solr_synonyms: failed to parse synonyms: Failed parse line ",
          line_number));
    }
  }

  absl::c_sort(outputs);
  outputs.erase(std::unique(outputs.begin(), outputs.end()), outputs.end());

  return outputs;
}

template<typename Visit>
void ForEachLine(std::string_view input, Visit&& visit) {
  size_t line_number{};
  for (std::string_view line : absl::StrSplit(input, '\n')) {
    line_number++;
    if (line.ends_with('\r')) {
      line.remove_suffix(1);
    }
    if (line.empty() || line[0] == '#') {
      continue;
    }
    std::vector<std::string_view> sides = absl::StrSplit(line, "=>");

    SolrSynonymsTokenizer::SynonymsLine synonyms_line;

    if (sides.size() > 1) {
      if (sides.size() != 2) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "expand_solr_synonyms: failed to parse synonyms: More than one "
            "explicit mapping specified on the line ",
            line_number));
      }

      synonyms_line.in = SplitLine(sides[0], line_number);
      synonyms_line.out = SplitLine(sides[1], line_number);
    } else {
      synonyms_line.out = SplitLine(sides[0], line_number);
    }

    visit(std::move(synonyms_line));
  }
}

const SolrSynonymsTokenizer::SynonymsList& KeysOf(
  const SolrSynonymsTokenizer::SynonymsLine& line) noexcept {
  return line.in.empty() ? line.out : line.in;
}

}  // namespace

SolrSynonymsTokenizer::SynonymsLines SolrSynonymsTokenizer::ParseSynonymsLines(
  std::string_view input) {
  SynonymsLines synonyms_lines;
  ForEachLine(input, [&](SynonymsLine line) {
    synonyms_lines.push_back(std::move(line));
  });
  return synonyms_lines;
}

SolrSynonymsTokenizer::SolrSynonymsTokenizer(
  duckdb::shared_ptr<const State> state) noexcept
  : _state(std::move(state)) {
  SDB_ASSERT(_state);
}

duckdb::unique_ptr<SolrSynonymsTokenizer::State>
SolrSynonymsTokenizer::MakeState(std::string_view text) {
  auto state = duckdb::make_uniq<State>();
  const TrackedAllocator<> alloc{state->budget};

  std::string_view input;
  if (!text.empty()) {
    state->text = MakeTrackedUniqueForOverwrite<char[]>(alloc, text.size());
    std::memcpy(state->text.get(), text.data(), text.size());
    input = {state->text.get(), text.size()};
  }

  size_t keys = 0;
  size_t words = 0;
  ForEachLine(input, [&](const SynonymsLine& line) {
    keys += KeysOf(line).size();
    words += line.out.size();
  });
  if (words != 0) {
    state->words =
      MakeTrackedUniqueForOverwrite<std::string_view[]>(alloc, words);
  }
  state->synonyms.Reserve(keys);

  auto* next = state->words.get();
  ForEachLine(input, [&](const SynonymsLine& line) {
    const dict::TermList list{{next, line.out.size()}};
    next = absl::c_copy(line.out, next);
    for (const std::string_view synonym : KeysOf(line)) {
      state->synonyms[synonym] = list;
    }
  });

  return state;
}

Tokenizer::ptr SolrSynonymsTokenizer::Make(Options opts,
                                           duckdb::SharedObjectCache& cache) {
  duckdb::MD5Context digest;
  digest.Add(opts.synonyms_text);
  char hex[duckdb::MD5Context::MD5_HASH_LENGTH_TEXT];
  digest.FinishHex(hex);
  const auto key =
    absl::StrCat(State::ObjectType(), ":", std::string_view{hex, sizeof(hex)});
  auto state =
    cache.GetOrBuild<State>(key, [&] { return MakeState(opts.synonyms_text); });
  return std::make_unique<SolrSynonymsTokenizer>(std::move(state));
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
