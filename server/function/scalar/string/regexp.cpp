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

#include "iresearch/utils/error/exception.hpp"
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
#include "server/function/scalar/string/regexp/regexp_replace_constant.hpp"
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

string_t ExtractCaptureGroup(const RE2& re, const string_t& input,
                             const re2::StringPiece* group,
                             bool no_match_returns_input) {
  if (group) {
    VerifyUTF8Result(re, group->data(), group->size());
    return string_t(group->data(), UnsafeNumericCast<uint32_t>(group->size()));
  }
  return no_match_returns_input ? input : string_t(nullptr, 0);
}

int SubstringGroup(const RE2& re) {
  return re.NumberOfCapturingGroups() > 0 ? 1 : 0;
}

std::optional<string_t> ExtractSubstring(const RE2& re, bool matched,
                                         const re2::StringPiece& group) {
  if (!matched || !group.data()) {
    return {};
  }
  VerifyUTF8Result(re, group.data(), group.size());
  return string_t(group.data(), UnsafeNumericCast<uint32_t>(group.size()));
}

}  // namespace

static bool RegexOptionsEquals(const re2::RE2::Options& opt_a,
                               const re2::RE2::Options& opt_b) {
  return opt_a.case_sensitive() == opt_b.case_sensitive();
}

RegexpBaseBindData::RegexpBaseBindData() : constant_pattern(false) {}
RegexpBaseBindData::RegexpBaseBindData(re2::RE2::Options options,
                                       std::string constant_string_p,
                                       bool constant_pattern)
  : options(options),
    constant_string(std::move(constant_string_p)),
    constant_pattern(constant_pattern) {}

RegexpBaseBindData::~RegexpBaseBindData() = default;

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

RegexpMatchesBindData::RegexpMatchesBindData(re2::RE2::Options options,
                                             std::string constant_string_p,
                                             bool constant_pattern,
                                             std::string range_min_p,
                                             std::string range_max_p,
                                             bool range_success)
  : RegexpBaseBindData(options, std::move(constant_string_p), constant_pattern),
    range_success(range_success),
    range_min(std::move(range_min_p)),
    range_max(std::move(range_max_p)) {}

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
  RE2::Options options;
  options.set_log_errors(false);
  options.set_thread_safe(false);
  options.set_valid_utf8(true);
  if (arguments.size() == 3) {
    ParseRegexOptions(input.GetConstant(2), options);
  }

  std::string constant_string;
  bool constant_pattern;
  constant_pattern =
    TryParseConstantPattern(input.TryGetConstant(1), constant_string);
  return std::make_unique<RegexpMatchesBindData>(
    options, std::move(constant_string), constant_pattern);
}

struct RegexPartialMatch {
  static inline bool Operation(const re2::StringPiece& input, re2::RE2& re) {
    return re2::RE2::PartialMatch(input, re);
  }
};

struct RegexFullMatch {
  static inline bool Operation(const re2::StringPiece& input, re2::RE2& re) {
    return re2::RE2::FullMatch(input, re);
  }
};

template<typename OP>
static void RegexpMatchesFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  const auto& strings = args.data[0];
  const auto& patterns = args.data[1];

  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<RegexpMatchesBindData>(*func_expr.BindInfo());

  if (info.constant_pattern) {
    auto& lstate =
      downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));
    UnaryExecutor::Execute<string_t, bool>(
      strings, result, [&](const string_t& input) {
        return OP::Operation(CreateStringPiece(input), lstate.constant_pattern);
      });
  } else {
    auto& cache = downCast<RegexPatternCacheState>(
                    *ExecuteFunctionState::GetFunctionState(state))
                    .cache;
    BinaryExecutor::Execute<string_t, string_t, bool>(
      strings, patterns, result,
      [&](const string_t& input, const string_t& pattern) {
        return OP::Operation(CreateStringPiece(input),
                             cache.Get(CreateStringPiece(pattern)));
      });
  }
}

//===--------------------------------------------------------------------===//
// Regexp Replace
//===--------------------------------------------------------------------===//
RegexpReplaceBindData::RegexpReplaceBindData() : global_replace(false) {}

RegexpReplaceBindData::RegexpReplaceBindData(re2::RE2::Options options,
                                             std::string constant_string_p,
                                             bool constant_pattern,
                                             bool global_replace)
  : RegexpBaseBindData(options, std::move(constant_string_p), constant_pattern),
    global_replace(global_replace) {}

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
  data->constant_pattern =
    TryParseConstantPattern(input.TryGetConstant(1), data->constant_string);
  if (arguments.size() > 3 &&
      input.GetBoundFunction().GetArguments().back() == LogicalType::VARCHAR) {
    ParseRegexOptions(input.GetConstant(arguments.size() - 1), data->options,
                      &data->global_replace);
  }
  data->options.set_log_errors(false);
  data->options.set_thread_safe(false);
  data->options.set_valid_utf8(true);
  return std::move(data);
}

static bool RegexpReplaceNth(ExpressionState& state, re2::StringPiece str,
                             idx_t position, int64_t n, const RE2& re,
                             re2::StringPiece rewrite, std::string& out) {
  re2::StringPiece vec[10];
  const int nvec = 1 + RE2::MaxSubmatch(rewrite);
  if (nvec > 1 + re.NumberOfCapturingGroups() ||
      nvec > static_cast<int>(sizeof(vec) / sizeof(vec[0]))) {
    return false;
  }
  for (int64_t found = 0; found != n;) {
    if (!NextMatch(re, str, position, vec, nvec)) {
      return false;
    }
    if (++found % MATCHES_PER_INTERRUPT_CHECK == 0) {
      state.InterruptCheck();
    }
  }
  out.assign(str.data(), NumericCast<size_t>(vec[0].data() - str.data()));
  if (!re.Rewrite(&out, rewrite, vec, nvec)) {
    return false;
  }
  const auto match_end = vec[0].data() + vec[0].size();
  out.append(match_end,
             NumericCast<size_t>(str.data() + str.size() - match_end));
  return true;
}

static bool RegexpGlobalReplace(ExpressionState& state, re2::StringPiece str,
                                idx_t position, const RE2& re,
                                re2::StringPiece rewrite, std::string& out) {
  re2::StringPiece vec[10];
  const int nvec = 1 + RE2::MaxSubmatch(rewrite);
  if (nvec > 1 + re.NumberOfCapturingGroups() ||
      nvec > static_cast<int>(sizeof(vec) / sizeof(vec[0]))) {
    return false;
  }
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
        throw ObjectSizeException(
          "Cannot create a string of size: '%d' in REGEXP_REPLACE, the maximum "
          "supported string size is: '%d'",
          out.size(), string_t::MAX_STRING_SIZE);
      }
    }
    if (!re.Match(str, static_cast<size_t>(p - str.data()), str.size(),
                  RE2::UNANCHORED, vec, nvec)) {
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

static void RegexReplaceFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<RegexpReplaceBindData>(*func_expr.BindInfo());

  const auto& strings = args.data[0];
  const auto& patterns = args.data[1];
  const auto& replaces = args.data[2];

  auto& local = *ExecuteFunctionState::GetFunctionState(state);
  auto& rewrite_buffer = info.constant_pattern
                           ? downCast<RegexLocalState>(local).rewrite
                           : downCast<RegexPatternCacheState>(local).rewrite;
  auto& out = info.constant_pattern
                ? downCast<RegexLocalState>(local).replaced
                : downCast<RegexPatternCacheState>(local).replaced;
  auto rewrite_of = [&](const RE2& re, const string_t& replace) {
    ReplacementToRewrite(replace, re.NumberOfCapturingGroups(), rewrite_buffer);
    return re2::StringPiece(rewrite_buffer);
  };
  if (info.constant_pattern && !info.global_replace &&
      replaces.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      !ConstantVector::IsNull(replaces)) {
    auto& lstate =
      downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));
    const auto rewrite = rewrite_of(
      lstate.constant_pattern, ConstantVector::GetData<string_t>(replaces)[0]);
    RegexpReplaceConstant::Execute(
      strings,
      string_t(rewrite.data(), UnsafeNumericCast<uint32_t>(rewrite.size())),
      lstate, result);
    return;
  }
  auto& heap = StringVector::GetStringHeap(result);
  const bool constant_rewrite =
    info.constant_pattern &&
    replaces.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const string_t* constant_replace =
    constant_rewrite ? ConstantVector::GetData<string_t>(replaces) : nullptr;
  bool rewrite_checked = false;
  re2::StringPiece checked_piece;
  auto replace_row = [&](const string_t& input, const RE2& re,
                         const string_t& replace) {
    auto replace_piece =
      rewrite_checked
        ? checked_piece
        : rewrite_of(re, constant_replace ? *constant_replace : replace);
    if (!rewrite_checked) {
      std::string rewrite_error;
      if (!re.CheckRewriteString(replace_piece, &rewrite_error)) {
        throw InvalidInputException(
          "Invalid replacement string for regexp_replace: %s", rewrite_error);
      }
      rewrite_checked = constant_rewrite;
      checked_piece = replace_piece;
    }
    auto input_piece = CreateStringPiece(input);
    const bool replaced =
      info.global_replace
        ? RegexpGlobalReplace(state, input_piece, 0, re, replace_piece, out)
        : RegexpReplaceNth(state, input_piece, 0, 1, re, replace_piece, out);
    if (!replaced) {
      return input;
    }
    VerifyUTF8Result(re, out.data(), out.size());
    return heap.AddString(out);
  };
  if (info.constant_pattern) {
    auto& lstate =
      downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));
    BinaryExecutor::Execute<string_t, string_t, string_t>(
      strings, replaces, result,
      [&](const string_t& input, const string_t& replace) {
        return replace_row(input, lstate.constant_pattern, replace);
      });
  } else {
    auto& cache = downCast<RegexPatternCacheState>(
                    *ExecuteFunctionState::GetFunctionState(state))
                    .cache;
    TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
      strings, patterns, replaces, result,
      [&](const string_t& input, const string_t& pattern,
          const string_t& replace) {
        return replace_row(input, cache.Get(CreateStringPiece(pattern)),
                           replace);
      });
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
  std::string rewrite;
  std::string out;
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
      VerifyUTF8Result(out.data(), out.size());
      rows.WriteValue(string_t(out));
    } else {
      rows.WriteStringRef(text);
    }
  }
}

//===--------------------------------------------------------------------===//
// Regexp Extract
//===--------------------------------------------------------------------===//

RegexpExtractBindData::RegexpExtractBindData(re2::RE2::Options options,
                                             std::string constant_string_p,
                                             bool constant_pattern,
                                             int8_t group_index,
                                             bool no_match_returns_input)
  : RegexpBaseBindData(options, std::move(constant_string_p), constant_pattern),
    group_index(group_index),
    no_match_returns_input(no_match_returns_input) {}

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

  const auto& strings = args.data[0];
  const auto& patterns = args.data[1];
  // Result strings are zero-copy slices of the input vector (or the input
  // itself when no_match_returns_input is set), so register the heap reference
  // once per chunk regardless of per-row outcomes.
  StringVector::AddHeapReference(result, strings);

  const auto group_index = info.group_index;
  const int nsubmatch = group_index + 1;
  re2::StringPiece submatch[10];
  if (!info.constant_pattern) {
    auto& cache = downCast<RegexPatternCacheState>(
                    *ExecuteFunctionState::GetFunctionState(state))
                    .cache;
    BinaryExecutor::Execute<string_t, string_t, string_t>(
      strings, patterns, result,
      [&](const string_t& input, const string_t& pattern) {
        const auto& re = cache.Get(CreateStringPiece(pattern));
        const bool matched =
          group_index >= 0 && group_index <= re.NumberOfCapturingGroups() &&
          re.Match(CreateStringPiece(input), 0, input.GetSize(),
                   re2::RE2::UNANCHORED, submatch, nsubmatch);
        return ExtractCaptureGroup(re, input,
                                   matched ? submatch + group_index : nullptr,
                                   info.no_match_returns_input);
      });
    return;
  }
  auto& lstate =
    downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));
  const auto& re = lstate.constant_pattern;
  if (group_index < 0 || group_index > re.NumberOfCapturingGroups()) {
    UnaryExecutor::Execute<string_t, string_t>(
      strings, result, [&](const string_t& input) {
        return ExtractCaptureGroup(re, input, nullptr,
                                   info.no_match_returns_input);
      });
    return;
  }
  auto& matcher = lstate.Matcher(nsubmatch);
  UnaryExecutor::Execute<string_t, string_t>(
    strings, result, [&](const string_t& input) {
      const bool matched = matcher.Match(CreateStringPiece(input), submatch);
      return ExtractCaptureGroup(re, input,
                                 matched ? submatch + group_index : nullptr,
                                 info.no_match_returns_input);
    });
}

static void RegexSubstringFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<RegexpExtractBindData>(*func_expr.BindInfo());

  const auto& strings = args.data[0];
  const auto& patterns = args.data[1];
  StringVector::AddHeapReference(result, strings);

  re2::StringPiece submatch[2];
  if (info.constant_pattern) {
    auto& lstate =
      downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));
    const auto& re = lstate.constant_pattern;
    const int group = SubstringGroup(re);
    auto& matcher = lstate.Matcher(group + 1);
    UnaryExecutor::Execute<string_t, string_t>(
      strings, result, [&](const string_t& input) {
        return ExtractSubstring(
          re, matcher.Match(CreateStringPiece(input), submatch),
          submatch[group]);
      });
  } else {
    auto& cache = downCast<RegexPatternCacheState>(
                    *ExecuteFunctionState::GetFunctionState(state))
                    .cache;
    BinaryExecutor::Execute<string_t, string_t, string_t>(
      strings, patterns, result,
      [&](const string_t& input, const string_t& pattern) {
        const auto& re = cache.Get(CreateStringPiece(pattern));
        const int group = SubstringGroup(re);
        const bool matched =
          re.Match(CreateStringPiece(input), 0, input.GetSize(),
                   re2::RE2::UNANCHORED, submatch, group + 1);
        return ExtractSubstring(re, matched, submatch[group]);
      });
  }
}

//===--------------------------------------------------------------------===//
// Regexp Extract Struct
//===--------------------------------------------------------------------===//
static void RegexExtractStructFunction(DataChunk& args, ExpressionState& state,
                                       Vector& result) {
  // This function assumes a constant pre-compiled pattern stored in the local
  // state. If a non-constant pattern reaches here it indicates a binder bug.
  // Return a clean error instead of crashing.
  if (!ExecuteFunctionState::GetFunctionState(state)) {
    throw InternalException(
      "REGEXP_EXTRACT struct variant executed without constant pattern state");
  }
  auto& lstate =
    downCast<RegexLocalState>(*ExecuteFunctionState::GetFunctionState(state));

  const auto& input = args.data[0];

  auto& child_entries = StructVector::GetEntries(result);
  const auto groupSize = child_entries.size();
  // Reference the 'input' StringBuffer, because we won't need to allocate new
  // data for the result, all returned strings are substrings of the originals
  for (auto& child_entry : child_entries) {
    StringVector::AddHeapReference(child_entry, input);
  }

  const auto& re = lstate.constant_pattern;
  const bool groups_exist =
    groupSize <= static_cast<size_t>(re.NumberOfCapturingGroups());
  auto& matcher = lstate.Matcher(UnsafeNumericCast<int>(groupSize + 1));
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
        auto& extracted = submatch[col + 1];
        if (match) {
          VerifyUTF8Result(re, extracted.data(), extracted.size());
        }
        auto cdata = ConstantVector::GetData<string_t>(child_entry);
        cdata[0] =
          string_t(extracted.data(),
                   UnsafeNumericCast<uint32_t>(match ? extracted.size() : 0));
      }
    }
  } else {
    // Start with a valid flat vector
    result.SetVectorType(VectorType::FLAT_VECTOR);

    // Start with valid children
    for (size_t col = 0; col < child_entries.size(); ++col) {
      auto& child_entry = child_entries[col];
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
        auto& extracted = submatch[col + 1];
        if (match) {
          VerifyUTF8Result(re, extracted.data(), extracted.size());
        }
        cdata[entry.GetIndex()] =
          string_t(extracted.data(),
                   UnsafeNumericCast<uint32_t>(match ? extracted.size() : 0));
      }
    }
  }
}

static std::unique_ptr<FunctionData> RegexExtractBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(arguments.size() >= 2);

  re2::RE2::Options options;
  options.set_thread_safe(false);
  options.set_valid_utf8(true);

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
        throw BinderException(
          "%s with LIST of group names requires a constant pattern",
          bound_function.GetName());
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
        throw InvalidInputException("Group index must be between 0 and 9!");
      }
      group_index = static_cast<int8_t>(group_idx);
    }
  }

  return std::make_unique<RegexpExtractBindData>(
    options, std::move(constant_string), constant_pattern, group_index,
    no_match_returns_input);
}

// Constructs a regex-family ScalarFunction and names its (up to 4) parameters
// via the builder pattern, since these functions share the same
// string/regex/group/options/name_list/replacement parameter names across many
// overloads.
static ScalarFunction MakeRegexFunction(
  std::span<const std::pair<Identifier, LogicalType>> params,
  LogicalType return_type, scalar_function_t function,
  bind_scalar_function_t bind, init_local_state_t init_state = nullptr) {
  ScalarFunction fun({}, std::move(return_type), std::move(function), bind,
                     nullptr, init_state, LogicalType::INVALID,
                     FunctionStability::CONSISTENT,
                     FunctionNullHandling::SPECIAL_HANDLING);
  for (auto& param : params) {
    fun.GetSignature().AddParameter(param.first, param.second);
  }
  return fun;
}

ScalarFunctionSet RegexpFun::GetFunctions() {
  ScalarFunctionSet regexp_full_match("regexp_full_match");
  regexp_full_match.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR}, {"regex", LogicalType::VARCHAR}},
    LogicalType::BOOLEAN, RegexpMatchesFunction<RegexFullMatch>,
    RegexpMatchesBind, RegexInitLocalState));
  regexp_full_match.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR},
     {"regex", LogicalType::VARCHAR},
     {"options", LogicalType::VARCHAR}},
    LogicalType::BOOLEAN, RegexpMatchesFunction<RegexFullMatch>,
    RegexpMatchesBind, RegexInitLocalState));
  regexp_full_match.SetFallible();
  return (regexp_full_match);
}

ScalarFunctionSet RegexpMatchesFun::GetFunctions() {
  ScalarFunctionSet regexp_partial_match("regexp_matches");
  regexp_partial_match.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR}, {"regex", LogicalType::VARCHAR}},
    LogicalType::BOOLEAN, RegexpMatchesFunction<RegexPartialMatch>,
    RegexpMatchesBind, RegexInitLocalState));
  regexp_partial_match.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR},
     {"regex", LogicalType::VARCHAR},
     {"options", LogicalType::VARCHAR}},
    LogicalType::BOOLEAN, RegexpMatchesFunction<RegexPartialMatch>,
    RegexpMatchesBind, RegexInitLocalState));
  regexp_partial_match.SetFallible();
  return (regexp_partial_match);
}

ScalarFunctionSet RegexpReplaceFun::GetFunctions() {
  ScalarFunctionSet regexp_replace("regexp_replace");
  regexp_replace.AddFunction(
    MakeRegexFunction({{"string", LogicalType::VARCHAR},
                       {"regex", LogicalType::VARCHAR},
                       {"replacement", LogicalType::VARCHAR}},
                      LogicalType::VARCHAR, RegexReplaceFunction,
                      RegexReplaceBind, RegexInitLocalState));
  regexp_replace.AddFunction(
    MakeRegexFunction({{"string", LogicalType::VARCHAR},
                       {"regex", LogicalType::VARCHAR},
                       {"replacement", LogicalType::VARCHAR},
                       {"options", LogicalType::VARCHAR}},
                      LogicalType::VARCHAR, RegexReplaceFunction,
                      RegexReplaceBind, RegexInitLocalState));
  std::vector<std::pair<Identifier, LogicalType>> parameters{
    {"string", LogicalType::VARCHAR},
    {"pattern", LogicalType::VARCHAR},
    {"replacement", LogicalType::VARCHAR}};
  for (const auto& [name, type] : {std::pair{"start", LogicalType::BIGINT},
                                   std::pair{"N", LogicalType::BIGINT},
                                   std::pair{"flags", LogicalType::VARCHAR}}) {
    parameters.emplace_back(name, type);
    regexp_replace.AddFunction(MakeRegexFunction(
      parameters, LogicalType::VARCHAR, RegexReplaceFromFunction,
      RegexReplaceBind, RegexInitLocalState));
  }
  // throws for invalid replacement strings
  regexp_replace.SetFallible();
  return (regexp_replace);
}

ScalarFunctionSet RegexpExtractFun::GetFunctions() {
  ScalarFunctionSet regexp_extract("regexp_extract");
  regexp_extract.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR}, {"regex", LogicalType::VARCHAR}},
    LogicalType::VARCHAR, RegexExtractFunction, RegexExtractBind,
    RegexInitLocalState));
  regexp_extract.AddFunction(
    MakeRegexFunction({{"string", LogicalType::VARCHAR},
                       {"regex", LogicalType::VARCHAR},
                       {"group", LogicalType::INTEGER}},
                      LogicalType::VARCHAR, RegexExtractFunction,
                      RegexExtractBind, RegexInitLocalState));
  regexp_extract.AddFunction(
    MakeRegexFunction({{"string", LogicalType::VARCHAR},
                       {"regex", LogicalType::VARCHAR},
                       {"options", LogicalType::VARCHAR}},
                      LogicalType::VARCHAR, RegexExtractFunction,
                      RegexExtractBind, RegexInitLocalState));
  regexp_extract.AddFunction(
    MakeRegexFunction({{"string", LogicalType::VARCHAR},
                       {"regex", LogicalType::VARCHAR},
                       {"group", LogicalType::INTEGER},
                       {"options", LogicalType::VARCHAR}},
                      LogicalType::VARCHAR, RegexExtractFunction,
                      RegexExtractBind, RegexInitLocalState));
  // REGEXP_EXTRACT(<string>, <pattern>, [<group 1 name>[, <group n name>]...])
  regexp_extract.AddFunction(
    MakeRegexFunction({{"string", LogicalType::VARCHAR},
                       {"regex", LogicalType::VARCHAR},
                       {"name_list", LogicalType::LIST(LogicalType::VARCHAR)}},
                      LogicalType::ANY, RegexExtractStructFunction,
                      RegexExtractBind, RegexInitLocalState));
  // REGEXP_EXTRACT(<string>, <pattern>, [<group 1 name>[, <group n name>]...],
  // <options>)
  regexp_extract.AddFunction(
    MakeRegexFunction({{"string", LogicalType::VARCHAR},
                       {"regex", LogicalType::VARCHAR},
                       {"name_list", LogicalType::LIST(LogicalType::VARCHAR)},
                       {"options", LogicalType::VARCHAR}},
                      LogicalType::ANY, RegexExtractStructFunction,
                      RegexExtractBind, RegexInitLocalState));
  // throws when \C splits a character
  regexp_extract.SetFallible();
  return (regexp_extract);
}

ScalarFunctionSet RegexpExtractAllFun::GetFunctions() {
  ScalarFunctionSet regexp_extract_all("regexp_extract_all");
  regexp_extract_all.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR}, {"regex", LogicalType::VARCHAR}},
    LogicalType::LIST(LogicalType::VARCHAR), RegexpExtractAll::Execute,
    RegexpExtractAll::Bind, RegexpExtractAll::InitLocalState));
  regexp_extract_all.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR},
     {"regex", LogicalType::VARCHAR},
     {"group", LogicalType::INTEGER}},
    LogicalType::LIST(LogicalType::VARCHAR), RegexpExtractAll::Execute,
    RegexpExtractAll::Bind, RegexpExtractAll::InitLocalState));
  regexp_extract_all.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR},
     {"regex", LogicalType::VARCHAR},
     {"group", LogicalType::INTEGER},
     {"options", LogicalType::VARCHAR}},
    LogicalType::LIST(LogicalType::VARCHAR), RegexpExtractAll::Execute,
    RegexpExtractAll::Bind, RegexpExtractAll::InitLocalState));
  // Struct multi-match variant(s): pattern must be constant due to bind-time
  // struct shape inference
  regexp_extract_all.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR},
     {"regex", LogicalType::VARCHAR},
     {"name_list", LogicalType::LIST(LogicalType::VARCHAR)}},
    LogicalType::LIST(LogicalType::ANY), RegexpExtractAllStruct::Execute,
    RegexpExtractAllStruct::Bind, RegexpExtractAllStruct::InitLocalState));
  regexp_extract_all.AddFunction(MakeRegexFunction(
    {{"string", LogicalType::VARCHAR},
     {"regex", LogicalType::VARCHAR},
     {"name_list", LogicalType::LIST(LogicalType::VARCHAR)},
     {"options", LogicalType::VARCHAR}},
    LogicalType::LIST(LogicalType::ANY), RegexpExtractAllStruct::Execute,
    RegexpExtractAllStruct::Bind, RegexpExtractAllStruct::InitLocalState));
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
