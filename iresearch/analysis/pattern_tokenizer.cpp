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

#include "pattern_tokenizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <re2/re2.h>
#include <re2/regexp.h>

#include <algorithm>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/analysis/text/delim/pattern.hpp"
#include "iresearch/analysis/text/delim/split.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace irs::analysis {

class PatternRegexTokenizer;

}  // namespace irs::analysis
namespace irs {

template<>
struct Type<analysis::PatternRegexTokenizer>
  : Type<analysis::PatternTokenizer> {};

}  // namespace irs
namespace irs::analysis {

class PatternRegexTokenizer final
  : public TypedTokenizer<PatternRegexTokenizer> {
 public:
  PatternRegexTokenizer(TrackedAllocator<> alloc,
                        TrackedUniquePtr<re2::RE2>&& pattern, int group)
    : TypedTokenizer{alloc, PatternTokenizer::kTraits},
      _pattern{std::move(pattern)},
      _group{group},
      _matches(static_cast<size_t>(std::max(group, 0)) + 1, Scratch()) {}

  template<TokenLayout Layout>
  bool DoFill(duckdb::string_t value, TokenSink& sink) {
    const char* const data_base = value.GetData();
    const size_t data_len = value.GetSize();
    if (data_len == 0) {
      return true;
    }
    const re2::StringPiece text(data_base, data_len);

    const auto emit = [&](size_t start, size_t end) {
      sink.EmitSlice<Layout>(
        data_base, data_base + data_len,
        Offs{static_cast<uint32_t>(start), static_cast<uint32_t>(end)});
    };

    size_t tok_begin = 0;
    size_t pos = 0;
    while (pos <= data_len &&
           _pattern->Match(text, pos, data_len, re2::RE2::UNANCHORED,
                           _matches.data(), _matches.size())) {
      const auto& match = _matches[0];
      const size_t match_start = static_cast<size_t>(match.data() - data_base);
      const size_t match_end = match_start + match.size();

      if (_group >= 0) {
        if (const auto& g = _matches[_group]; !g.empty()) {
          const size_t start = static_cast<size_t>(g.data() - data_base);
          emit(start, start + g.size());
        }
      } else if (match_start > tok_begin) {
        emit(tok_begin, match_start);
      }
      tok_begin = match_end;
      if (!match.empty()) {
        pos = match_end;
        continue;
      }
      pos = match_start + (match_start < data_len
                             ? utf8_utils::LengthFromChar8<1>(
                                 static_cast<byte_type>(data_base[match_start]))
                             : 1);
    }
    if (_group < 0 && tok_begin < data_len) {
      emit(tok_begin, data_len);
    }
    return true;
  }

 private:
  TrackedUniquePtr<re2::RE2> _pattern;
  int _group;
  TrackedVector<re2::StringPiece> _matches;
};

namespace {

bool MatchesAnyByte(re2::Regexp& re) {
  if (re.op() == re2::kRegexpAnyByte) {
    return true;
  }
  return absl::c_any_of(std::span{re.sub(), static_cast<size_t>(re.nsub())},
                        [](re2::Regexp* sub) { return MatchesAnyByte(*sub); });
}

}  // namespace

duckdb::LogicalTypeId PatternTokenizer::ResolveTermType(
  const Options& options, const duckdb::LogicalType& input) {
  const auto type = TextOrBytes(type_name(), input);
  if (!absl::StrContains(options.pattern, "\\C")) {
    return type;
  }
  re2::RegexpStatus status;
  auto* regexp =
    re2::Regexp::Parse(options.pattern,
                       static_cast<re2::Regexp::ParseFlags>(
                         delim::RegexOptions(options.group).ParseFlags()),
                       &status);
  if (!regexp) {
    return type;
  }
  absl::Cleanup release = [regexp] { regexp->Decref(); };
  return MatchesAnyByte(*regexp) ? duckdb::LogicalTypeId::BLOB : type;
}

Tokenizer::ptr PatternTokenizer::Make(const Options& opts,
                                      const MakeContext& ctx) {
  if (opts.pattern.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("split_by_pattern: empty pattern"));
  }
  auto regex = MakeTrackedUnique<re2::RE2>(
    ctx.alloc, opts.pattern, delim::RegexOptions(opts.group, ctx.alloc));
  if (!regex->ok()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_REGULAR_EXPRESSION),
                    ERR_MSG("split_by_pattern: invalid regular expression: ",
                            regex->error()));
  }
  const int num_groups = regex->NumberOfCapturingGroups();
  if (opts.group < -1 || opts.group > num_groups) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("split_by_pattern: group ", opts.group,
              " out of range, pattern has ", num_groups, " capturing groups"));
  }
  if (auto split = delim::Make<PatternTokenizer>(
        delim::FinderFor(*regex, opts.group, ctx.alloc), ctx.alloc)) {
    return split;
  }
  return MakeTrackedObject<PatternRegexTokenizer>(ctx.alloc, std::move(regex),
                                                  opts.group);
}

}  // namespace irs::analysis
