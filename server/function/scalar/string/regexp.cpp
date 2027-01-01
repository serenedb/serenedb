////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar/string/regexp.hpp"

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "re2/stringpiece.h"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "util/utf.h"

namespace duckdb {

using regexp_util::CheckAtLeast;
using regexp_util::CreateStringPiece;
using regexp_util::MATCHES_PER_INTERRUPT_CHECK;
using regexp_util::NextMatch;
using regexp_util::ParseRegexOptions;
using regexp_util::SearchStart;
using regexp_util::TryParseConstantPattern;
using regexp_util::VerifyUTF8Result;

namespace {

IRS_FORCE_INLINE string_t ExtractCaptureGroup(const RE2& re,
                                              const string_t& input,
                                              const re2::StringPiece* group,
                                              bool no_match_returns_input) {
  if (group) {
    VerifyUTF8Result(re, group->data(), group->size());
    return string_t(group->data(), UnsafeNumericCast<uint32_t>(group->size()));
  }
  return no_match_returns_input ? input : string_t(nullptr, 0);
}

template<typename FUNC>
void WithFirstMatch(RegexLocalState& constant, int group_count, FUNC&& func) {
  if (group_count == 1 && constant.literal) {
    constant.literal->WithSearch([&](const auto& next_match) {
      func([&](const re2::StringPiece& text, re2::StringPiece* groups)
             IRS_FORCE_INLINE {
               idx_t position = 0;
               return next_match(text, position, groups[0]);
             });
    });
    return;
  }
  auto& matcher = constant.Matcher(group_count);
  func([&](const re2::StringPiece& text, re2::StringPiece* groups)
         IRS_FORCE_INLINE { return matcher.Match(text, groups); });
}

template<typename GROUP, typename ANSWER>
void SearchTexts(DataChunk& args, ExpressionState& state, Vector& result,
                 GROUP&& group_of, ANSWER&& answer) {
  const auto& strings = args.data[0];
  // Result strings are zero-copy slices of the input vector (or the input
  // itself when no_match_returns_input is set), so register the heap reference
  // once per chunk regardless of per-row outcomes.
  StringVector::AddHeapReference(result, strings);
  re2::StringPiece groups[10];
  RegexRowPattern patterns{state};
  if (auto* const constant = patterns.Constant()) {
    const auto& re = constant->constant_pattern;
    const int group = group_of(re);
    if (group < 0) {
      UnaryExecutor::Execute<string_t, string_t>(
        strings, result,
        [&](const string_t& input) { return answer(re, input, nullptr); });
      return;
    }
    WithFirstMatch(*constant, group + 1, [&](const auto& match) {
      UnaryExecutor::Execute<string_t, string_t>(
        strings, result, [&](const string_t& input) {
          const bool matched = match(CreateStringPiece(input), groups);
          return answer(re, input, matched ? groups + group : nullptr);
        });
    });
    return;
  }
  auto& cache = patterns.Cache();
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    strings, args.data[1], result,
    [&](const string_t& input, const string_t& pattern) {
      const auto& re = cache.Get(CreateStringPiece(pattern));
      const int group = group_of(re);
      const bool matched =
        group >= 0 && re.Match(CreateStringPiece(input), 0, input.GetSize(),
                               re2::RE2::UNANCHORED, groups, group + 1);
      return answer(re, input, matched ? groups + group : nullptr);
    });
}

}  // namespace

static bool RegexOptionsEquals(const re2::RE2::Options& opt_a,
                               const re2::RE2::Options& opt_b) {
  return opt_a.case_sensitive() == opt_b.case_sensitive();
}

bool RegexpBaseBindData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<RegexpBaseBindData>(other_p);
  return constant_pattern == other.constant_pattern &&
         constant_string == other.constant_string &&
         RegexOptionsEquals(options, other.options);
}

std::unique_ptr<FunctionLocalState> RegexInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  auto& info = downCast<RegexpBaseBindData>(*bind_data);
  if (info.constant_pattern) {
    return std::make_unique<RegexLocalState>(info);
  }
  return std::make_unique<RegexPatternCacheState>(info);
}

//===--------------------------------------------------------------------===//
// Regexp Matches
//===--------------------------------------------------------------------===//
RegexpMatchesBindData::RegexpMatchesBindData(re2::RE2::Options options,
                                             std::string constant_string_p,
                                             bool constant_pattern)
  : RegexpBaseBindData(options, std::move(constant_string_p),
                       constant_pattern) {
  if (constant_pattern) {
    auto pattern = std::make_unique<RE2>(constant_string, options);
    if (!pattern->ok()) {
      regexp_util::ThrowPatternError(*pattern);
    }

    range_success = pattern->PossibleMatchRange(&range_min, &range_max, 1000);
  } else {
    range_success = false;
  }
}

std::unique_ptr<FunctionData> RegexpMatchesBindData::Copy() const {
  return std::make_unique<RegexpMatchesBindData>(options, constant_string,
                                                 constant_pattern, range_min,
                                                 range_max, range_success);
}

std::unique_ptr<FunctionData> RegexpMatchesBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  // pattern is the second argument. If its constant, we can already prepare the
  // pattern and store it for later.
  D_ASSERT(arguments.size() == 2 || arguments.size() == 3);
  auto options = regexp_util::MakeOptions();
  if (arguments.size() == 3) {
    ParseRegexOptions(input.GetConstant(2), options);
  }

  std::string constant_string;
  bool constant_pattern;
  constant_pattern =
    TryParseConstantPattern(input.TryGetConstant(1), constant_string);
  auto bind_data = std::make_unique<RegexpMatchesBindData>(
    options, std::move(constant_string), constant_pattern);
  if (constant_pattern) {
    input.GetBoundFunction().SetErrorMode(FunctionErrors::CANNOT_ERROR);
  }
  return bind_data;
}

struct RegexPartialMatch {
  static bool Operation(const re2::StringPiece& input, re2::RE2& re) {
    return re2::RE2::PartialMatch(input, re);
  }
};

struct RegexFullMatch {
  static bool Operation(const re2::StringPiece& input, re2::RE2& re) {
    return re2::RE2::FullMatch(input, re);
  }
};

template<typename OP>
static void RegexpMatchesFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  RegexRowPattern patterns{state};
  if (auto* const constant = patterns.Constant()) {
    UnaryExecutor::Execute<string_t, bool>(
      args.data[0], result, [&](const string_t& input) {
        return OP::Operation(CreateStringPiece(input),
                             constant->constant_pattern);
      });
  } else {
    auto& cache = patterns.Cache();
    BinaryExecutor::Execute<string_t, string_t, bool>(
      args.data[0], args.data[1], result,
      [&](const string_t& input, const string_t& pattern) {
        return OP::Operation(CreateStringPiece(input),
                             cache.Get(CreateStringPiece(pattern)));
      });
  }
}

//===--------------------------------------------------------------------===//
// Regexp Replace
//===--------------------------------------------------------------------===//

std::unique_ptr<FunctionData> RegexpReplaceBindData::Copy() const {
  return std::make_unique<RegexpReplaceBindData>(
    options, constant_string, constant_pattern, global_replace);
}

bool RegexpReplaceBindData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<RegexpReplaceBindData>(other_p);
  return RegexpBaseBindData::Equals(other) &&
         global_replace == other.global_replace;
}

static void ReplacementToRewrite(const string_t& replace, int groups,
                                 std::string& rewrite) {
  rewrite.clear();
  const auto data = replace.GetData();
  const auto size = replace.GetSize();
  for (idx_t i = 0; i < size; i++) {
    if (data[i] != '\\') {
      rewrite += data[i];
      continue;
    }
    if (i + 1 == size) {
      rewrite += "\\\\";
      break;
    }
    const auto next = data[++i];
    if (next >= '1' && next <= '9') {
      if (next - '0' <= groups) {
        rewrite += '\\';
        rewrite += next;
      }
    } else if (next == '&') {
      rewrite += "\\0";
    } else if (next == '\\') {
      rewrite += "\\\\";
    } else {
      rewrite += "\\\\";
      rewrite += next;
    }
  }
}

static std::unique_ptr<FunctionData> RegexReplaceBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto data = std::make_unique<RegexpReplaceBindData>();
  data->options = regexp_util::MakeOptions();
  data->constant_pattern =
    TryParseConstantPattern(input.TryGetConstant(1), data->constant_string);
  if (arguments.size() > 3 &&
      input.GetBoundFunction().GetArguments().back() == LogicalType::VARCHAR) {
    ParseRegexOptions(input.GetConstant(arguments.size() - 1), data->options,
                      &data->global_replace);
  }
  return std::move(data);
}

static void ReplaceMatch(const re2::StringPiece& str, const RE2& re,
                         const re2::StringPiece& rewrite,
                         const re2::StringPiece* vec, int nvec,
                         std::string& out) {
  out.assign(str.data(), NumericCast<size_t>(vec[0].data() - str.data()));
  re.Rewrite(&out, rewrite, vec, nvec);
  const auto match_end = vec[0].data() + vec[0].size();
  out.append(match_end,
             NumericCast<size_t>(str.data() + str.size() - match_end));
}

static bool RegexpReplaceNth(ExpressionState& state, re2::StringPiece str,
                             idx_t position, int64_t n, const RE2& re,
                             re2::StringPiece rewrite, std::string& out) {
  re2::StringPiece vec[10];
  const int nvec = 1 + RE2::MaxSubmatch(rewrite);
  for (int64_t found = 0; found != n;) {
    if (!NextMatch(re, str, position, vec, nvec)) {
      return false;
    }
    if (++found % MATCHES_PER_INTERRUPT_CHECK == 0) {
      state.InterruptCheck();
    }
  }
  ReplaceMatch(str, re, rewrite, vec, nvec, out);
  return true;
}

template<typename MATCH>
static bool RegexpGlobalReplace(ExpressionState& state, re2::StringPiece str,
                                idx_t position, const RE2& re,
                                re2::StringPiece rewrite, int nvec,
                                std::string& out, MATCH&& match) {
  re2::StringPiece vec[10];
  if (position > str.size()) {
    return false;
  }
  const char* p = str.data() + position;
  const char* ep = str.data() + str.size();
  out.assign(str.data(), position);
  idx_t count = 0;
  idx_t unchecked = 0;
  while (p <= ep) {
    if (++unchecked == MATCHES_PER_INTERRUPT_CHECK) {
      unchecked = 0;
      state.InterruptCheck();
      if (out.size() > string_t::MAX_STRING_SIZE) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
          ERR_MSG(
            "Cannot create a string of size: '", out.size(),
            "' in REGEXP_REPLACE, the maximum supported string size is: '",
            string_t::MAX_STRING_SIZE, "'"));
      }
    }
    if (!match(static_cast<idx_t>(p - str.data()), vec)) {
      break;
    }
    if (p < vec[0].data()) {
      out.append(p, vec[0].data() - p);
    }
    re.Rewrite(&out, rewrite, vec, nvec);
    p = vec[0].data() + vec[0].size();
    count++;
    if (vec[0].empty()) {
      if (re.options().encoding() == RE2::Options::EncodingUTF8 &&
          re2::fullrune(p, static_cast<int>(std::min<ptrdiff_t>(4, ep - p)))) {
        re2::Rune r;
        int n = re2::chartorune(&r, p);
        if (r > re2::Runemax) {
          n = 1;
          r = re2::Runeerror;
        }
        if (!(n == 1 && r == re2::Runeerror)) {
          out.append(p, NumericCast<idx_t>(n));
          p += n;
          continue;
        }
      }
      if (p < ep) {
        out.append(p, 1);
      }
      p++;
    }
  }
  if (count == 0) {
    return false;
  }
  if (p < ep) {
    out.append(p, ep - p);
  }
  return true;
}

static bool RegexpGlobalReplace(ExpressionState& state, re2::StringPiece str,
                                idx_t position, const RE2& re,
                                re2::StringPiece rewrite, std::string& out) {
  const int nvec = 1 + RE2::MaxSubmatch(rewrite);
  return RegexpGlobalReplace(state, str, position, re, rewrite, nvec, out,
                             [&](idx_t from, re2::StringPiece* vec) {
                               return re.Match(str, from, str.size(),
                                               RE2::UNANCHORED, vec, nvec);
                             });
}

static void RegexReplaceFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<RegexpReplaceBindData>(*func_expr.BindInfo());

  const auto& strings = args.data[0];
  const auto& replaces = args.data[2];

  auto& [rewrite, out] =
    downCast<RegexBuffers>(*ExecuteFunctionState::GetFunctionState(state));
  auto& heap = StringVector::GetStringHeap(result);
  const auto answer = [&](const string_t& input, const RE2& re, bool replaced)
                        IRS_FORCE_INLINE {
                          if (!replaced) {
                            return input;
                          }
                          VerifyUTF8Result(re, out.data(), out.size());
                          return heap.AddString(out);
                        };
  const auto replace_row = [&](const string_t& input, const RE2& re,
                               const string_t& replace) {
    ReplacementToRewrite(replace, re.NumberOfCapturingGroups(), rewrite);
    const auto text = CreateStringPiece(input);
    return answer(input, re,
                  info.global_replace
                    ? RegexpGlobalReplace(state, text, 0, re, rewrite, out)
                    : RegexpReplaceNth(state, text, 0, 1, re, rewrite, out));
  };

  RegexRowPattern patterns{state};
  auto* const constant = patterns.Constant();
  if (!constant) {
    auto& cache = patterns.Cache();
    TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
      strings, args.data[1], replaces, result,
      [&](const string_t& input, const string_t& pattern,
          const string_t& replace) {
        return replace_row(input, cache.Get(CreateStringPiece(pattern)),
                           replace);
      });
  } else if (const auto& re = constant->constant_pattern;
             replaces.GetVectorType() != VectorType::CONSTANT_VECTOR ||
             ConstantVector::IsNull(replaces)) {
    BinaryExecutor::Execute<string_t, string_t, string_t>(
      strings, replaces, result,
      [&](const string_t& input, const string_t& replace) {
        return replace_row(input, re, replace);
      });
  } else {
    ReplacementToRewrite(ConstantVector::GetData<string_t>(replaces)[0],
                         re.NumberOfCapturingGroups(), rewrite);
    const int nvec = 1 + RE2::MaxSubmatch(rewrite);
    if (!info.global_replace) {
      re2::StringPiece vec[10];
      WithFirstMatch(*constant, nvec, [&](const auto& match) {
        UnaryExecutor::Execute<string_t, string_t>(
          strings, result, [&](const string_t& input) {
            const auto text = CreateStringPiece(input);
            const bool matched = match(text, vec);
            if (matched) {
              ReplaceMatch(text, re, rewrite, vec, nvec, out);
            }
            return answer(input, re, matched);
          });
      });
    } else if (nvec == 1 && constant->literal) {
      constant->literal->WithSearch([&](const auto& next_match) {
        UnaryExecutor::Execute<string_t, string_t>(
          strings, result, [&](const string_t& input) {
            const auto text = CreateStringPiece(input);
            return answer(
              input, re,
              RegexpGlobalReplace(state, text, 0, re, rewrite, nvec, out,
                                  [&](idx_t from, re2::StringPiece* vec) {
                                    return next_match(text, from, vec[0]);
                                  }));
          });
      });
    } else {
      UnaryExecutor::Execute<string_t, string_t>(
        strings, result, [&](const string_t& input) {
          return answer(input, re,
                        RegexpGlobalReplace(state, CreateStringPiece(input), 0,
                                            re, rewrite, out));
        });
    }
  }
  StringVector::AddHeapReference(result, strings);
}

static void RegexReplaceFromFunction(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
  const auto count = args.size();
  const auto strings = args.data[0].Values<string_t>();
  const auto patterns = args.data[1].Values<string_t>();
  const auto replaces = args.data[2].Values<string_t>();
  const auto starts = args.data[3].Values<int64_t>();
  const bool has_n = args.ColumnCount() > 4;
  const auto ns = args.data[has_n ? 4 : 3].Values<int64_t>();

  RegexRowPattern row_pattern{state};
  auto& [rewrite, out] =
    downCast<RegexBuffers>(*ExecuteFunctionState::GetFunctionState(state));
  auto rows = FlatVector::Writer<string_t>(result, count);
  StringVector::AddHeapReference(result, args.data[0]);
  for (idx_t row = 0; row < count; row++) {
    const auto string = strings[row];
    const auto pattern = patterns[row];
    const auto replace = replaces[row];
    const auto start = starts[row];
    const auto given_n = ns[row];
    if (!string.IsValid() || !pattern.IsValid() || !replace.IsValid() ||
        !start.IsValid() || !given_n.IsValid()) {
      rows.WriteNull();
      continue;
    }
    const auto n = has_n ? given_n.GetValue() : 1;
    CheckAtLeast("start", start.GetValue(), 1);
    CheckAtLeast("n", n, 0);
    const auto& re = row_pattern.Get(pattern.GetValue());
    ReplacementToRewrite(replace.GetValue(), re.NumberOfCapturingGroups(),
                         rewrite);
    const auto text = string.GetValue();
    const auto input = CreateStringPiece(text);
    const auto position = SearchStart(input, start.GetValue());
    const bool replaced =
      n == 0 ? RegexpGlobalReplace(state, input, position, re, rewrite, out)
             : RegexpReplaceNth(state, input, position, n, re, rewrite, out);
    if (replaced) {
      VerifyUTF8Result(re, out.data(), out.size());
      rows.WriteValue(string_t(out));
    } else {
      rows.WriteStringRef(text);
    }
  }
}

//===--------------------------------------------------------------------===//
// Regexp Extract
//===--------------------------------------------------------------------===//

std::unique_ptr<FunctionData> RegexpExtractBindData::Copy() const {
  return std::make_unique<RegexpExtractBindData>(options, constant_string,
                                                 constant_pattern, group_index,
                                                 no_match_returns_input);
}

bool RegexpExtractBindData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<RegexpExtractBindData>(other_p);
  return RegexpBaseBindData::Equals(other) &&
         group_index == other.group_index &&
         no_match_returns_input == other.no_match_returns_input;
}

static void RegexExtractFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<RegexpExtractBindData>(*func_expr.BindInfo());
  SearchTexts(
    args, state, result,
    [&](const RE2& re) IRS_FORCE_INLINE {
      return info.group_index <= re.NumberOfCapturingGroups() ? info.group_index
                                                              : -1;
    },
    [&](const RE2& re, const string_t& input,
        const re2::StringPiece* group) IRS_FORCE_INLINE {
      return ExtractCaptureGroup(re, input, group, info.no_match_returns_input);
    });
}

static void RegexSubstringFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  SearchTexts(
    args, state, result,
    [](const RE2& re)
      IRS_FORCE_INLINE { return re.NumberOfCapturingGroups() > 0 ? 1 : 0; },
    [](const RE2& re, const string_t&, const re2::StringPiece* group)
      IRS_FORCE_INLINE -> std::optional<string_t> {
        if (!group || !group->data()) {
          return std::nullopt;
        }
        VerifyUTF8Result(re, group->data(), group->size());
        return string_t(group->data(),
                        UnsafeNumericCast<uint32_t>(group->size()));
      });
}

//===--------------------------------------------------------------------===//
// Regexp Extract Struct
//===--------------------------------------------------------------------===//
static void RegexExtractStructFunction(DataChunk& args, ExpressionState& state,
                                       Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<RegexpExtractBindData>(*func_expr.BindInfo());
  auto* const constant = RegexRowPattern{state}.Constant();
  SDB_ASSERT(constant);

  const auto& input = args.data[0];

  auto& child_entries = StructVector::GetEntries(result);
  const auto groupSize = child_entries.size();
  // Reference the 'input' StringBuffer, because we won't need to allocate new
  // data for the result, all returned strings are substrings of the originals
  for (auto& child_entry : child_entries) {
    StringVector::AddHeapReference(child_entry, input);
  }

  const auto& re = constant->constant_pattern;
  const bool groups_exist =
    groupSize <= static_cast<size_t>(re.NumberOfCapturingGroups());
  auto& matcher = constant->Matcher(UnsafeNumericCast<int>(groupSize + 1));
  std::vector<re2::StringPiece> submatch(groupSize + 1);

  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);

    if (ConstantVector::IsNull(input)) {
      ConstantVector::SetNull(result, count_t(args.size()));
    } else {
      ConstantVector::SetNull(result, false);
      auto idata = ConstantVector::GetData<string_t>(input);
      const bool match =
        groups_exist &&
        matcher.Match(CreateStringPiece(idata[0]), submatch.data());
      for (size_t col = 0; col < child_entries.size(); ++col) {
        auto& child_entry = child_entries[col];
        ConstantVector::SetNull(child_entry, false);
        auto cdata = ConstantVector::GetData<string_t>(child_entry);
        cdata[0] = ExtractCaptureGroup(re, idata[0],
                                       match ? &submatch[col + 1] : nullptr,
                                       info.no_match_returns_input);
      }
    }
  } else {
    // Start with a valid flat vector
    result.SetVectorType(VectorType::FLAT_VECTOR);

    // Start with valid children
    for (auto& child_entry : child_entries) {
      child_entry.SetVectorType(VectorType::FLAT_VECTOR);
    }

    for (auto entry : input.Values<string_t>()) {
      if (!entry.IsValid()) {
        FlatVector::SetNull(result, entry.GetIndex(), true);
        continue;
      }
      const string_t value = entry.GetValue();
      const bool match = groups_exist && matcher.Match(CreateStringPiece(value),
                                                       submatch.data());
      for (size_t col = 0; col < child_entries.size(); ++col) {
        auto& child_entry = child_entries[col];
        auto cdata = FlatVector::GetDataMutable<string_t>(child_entry);
        cdata[entry.GetIndex()] =
          ExtractCaptureGroup(re, value, match ? &submatch[col + 1] : nullptr,
                              info.no_match_returns_input);
      }
    }
  }
}

static std::unique_ptr<FunctionData> RegexExtractBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(arguments.size() >= 2);

  auto options = regexp_util::MakeOptions();

  std::string constant_string;
  bool constant_pattern =
    TryParseConstantPattern(input.TryGetConstant(1), constant_string);

  bool no_match_returns_input = false;

  if (arguments.size() >= 4) {
    ParseRegexOptions(input.GetConstant(3), options, nullptr,
                      &no_match_returns_input);
  }

  int8_t group_index = 0;
  if (arguments.size() >= 3) {
    Value group_or_options = input.GetConstant(2);
    if (group_or_options.type().id() == LogicalTypeId::LIST) {
      constant_pattern =
        TryParseConstantPattern(input.GetConstant(1), constant_string);
      if (!constant_pattern) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
          ERR_MSG(SQLQuotedIdentifier::ToString(bound_function.GetName()),
                  " with LIST of group names requires a constant pattern"));
      }
      std::vector<std::string> dummy_names;  // not reused after bind
      child_list_t<LogicalType> struct_children;
      regexp_util::ParseGroupNameList(
        bound_function.GetName().GetIdentifierName(), group_or_options,
        constant_string, options, constant_pattern, dummy_names,
        struct_children);
      bound_function.SetReturnType(LogicalType::STRUCT(struct_children));
    } else if (group_or_options.type() == LogicalType::VARCHAR) {
      ParseRegexOptions(group_or_options, options, nullptr,
                        &no_match_returns_input);
    } else if (group_or_options.IsNull()) {
      // NULL group -> never returns a capture; runtime treats out-of-range
      // index as no match.
      group_index = -1;
    } else {
      int32_t group_idx = group_or_options.GetValue<int32_t>();
      if (group_idx < 0 || group_idx > 9) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Group index must be between 0 and 9!"));
      }
      group_index = static_cast<int8_t>(group_idx);
    }
  }

  return std::make_unique<RegexpExtractBindData>(
    options, std::move(constant_string), constant_pattern, group_index,
    no_match_returns_input);
}

static void AddRegexFunctions(ScalarFunctionSet& functions, size_t required,
                              std::span<const FunctionParameter> parameters,
                              const LogicalType& return_type,
                              scalar_function_t function,
                              bind_scalar_function_t bind) {
  ScalarFunction overload({}, return_type, std::move(function), bind, nullptr,
                          RegexInitLocalState, LogicalType::INVALID,
                          FunctionStability::CONSISTENT,
                          FunctionNullHandling::SPECIAL_HANDLING);
  for (const auto& parameter : parameters) {
    overload.GetSignature().AddParameter(parameter.GetName(),
                                         parameter.GetType());
    if (overload.GetSignature().GetParameterCount() >= required) {
      functions.AddFunction(overload);
    }
  }
}

template<typename OP>
static ScalarFunctionSet MatchFunctions(std::string_view name) {
  ScalarFunctionSet functions{Identifier{name}};
  AddRegexFunctions(functions, 2,
                    {{"string", LogicalType::VARCHAR},
                     {"regex", LogicalType::VARCHAR},
                     {"options", LogicalType::VARCHAR}},
                    LogicalType::BOOLEAN, RegexpMatchesFunction<OP>,
                    RegexpMatchesBind);
  functions.SetFallible();
  return functions;
}

ScalarFunctionSet RegexpFun::GetFunctions() {
  return MatchFunctions<RegexFullMatch>("regexp_full_match");
}

ScalarFunctionSet RegexpMatchesFun::GetFunctions() {
  return MatchFunctions<RegexPartialMatch>("regexp_matches");
}

ScalarFunctionSet RegexpReplaceFun::GetFunctions() {
  ScalarFunctionSet regexp_replace("regexp_replace");
  AddRegexFunctions(regexp_replace, 3,
                    {{"string", LogicalType::VARCHAR},
                     {"regex", LogicalType::VARCHAR},
                     {"replacement", LogicalType::VARCHAR},
                     {"options", LogicalType::VARCHAR}},
                    LogicalType::VARCHAR, RegexReplaceFunction,
                    RegexReplaceBind);
  AddRegexFunctions(regexp_replace, 4,
                    {{"string", LogicalType::VARCHAR},
                     {"pattern", LogicalType::VARCHAR},
                     {"replacement", LogicalType::VARCHAR},
                     {"start", LogicalType::BIGINT},
                     {"N", LogicalType::BIGINT},
                     {"flags", LogicalType::VARCHAR}},
                    LogicalType::VARCHAR, RegexReplaceFromFunction,
                    RegexReplaceBind);
  // throws when \C splits a character
  regexp_replace.SetFallible();
  return (regexp_replace);
}

ScalarFunctionSet RegexpExtractFun::GetFunctions() {
  const FunctionParameter string("string", LogicalType::VARCHAR);
  const FunctionParameter regex("regex", LogicalType::VARCHAR);
  const FunctionParameter group("group", LogicalType::INTEGER);
  const FunctionParameter options("options", LogicalType::VARCHAR);
  const FunctionParameter name_list("name_list",
                                    LogicalType::LIST(LogicalType::VARCHAR));
  ScalarFunctionSet regexp_extract("regexp_extract");
  AddRegexFunctions(regexp_extract, 2, {string, regex, group},
                    LogicalType::VARCHAR, RegexExtractFunction,
                    RegexExtractBind);
  AddRegexFunctions(regexp_extract, 3, {string, regex, options},
                    LogicalType::VARCHAR, RegexExtractFunction,
                    RegexExtractBind);
  AddRegexFunctions(regexp_extract, 4, {string, regex, group, options},
                    LogicalType::VARCHAR, RegexExtractFunction,
                    RegexExtractBind);
  // REGEXP_EXTRACT(<string>, <pattern>, [<group 1 name>[, <group n name>]...]
  // [, <options>])
  AddRegexFunctions(regexp_extract, 3, {string, regex, name_list, options},
                    LogicalType::ANY, RegexExtractStructFunction,
                    RegexExtractBind);
  // throws when \C splits a character
  regexp_extract.SetFallible();
  return (regexp_extract);
}

ScalarFunctionSet RegexpExtractAllFun::GetFunctions() {
  ScalarFunctionSet regexp_extract_all("regexp_extract_all");
  AddRegexFunctions(regexp_extract_all, 2,
                    {{"string", LogicalType::VARCHAR},
                     {"regex", LogicalType::VARCHAR},
                     {"group", LogicalType::INTEGER},
                     {"options", LogicalType::VARCHAR}},
                    LogicalType::LIST(LogicalType::VARCHAR),
                    RegexpExtractAll::Execute, RegexpExtractAll::Bind);
  // Struct multi-match variant(s): pattern must be constant due to bind-time
  // struct shape inference
  AddRegexFunctions(regexp_extract_all, 3,
                    {{"string", LogicalType::VARCHAR},
                     {"regex", LogicalType::VARCHAR},
                     {"name_list", LogicalType::LIST(LogicalType::VARCHAR)},
                     {"options", LogicalType::VARCHAR}},
                    LogicalType::LIST(LogicalType::ANY),
                    RegexpExtractAllStruct::Execute,
                    RegexpExtractAllStruct::Bind);
  // throws when accessing a group that the pattern does not have
  regexp_extract_all.SetFallible();
  return (regexp_extract_all);
}

ScalarFunction RegexpSubstring::GetFunction() {
  ScalarFunction fun(SubstringFun::Name, {}, LogicalType::VARCHAR,
                     RegexSubstringFunction, RegexExtractBind, nullptr,
                     RegexInitLocalState);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  fun.GetSignature().AddParameter("pattern", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
