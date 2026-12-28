////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include "iresearch/analysis/text/case/case.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/swar.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar/like_matcher.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "re2/segment_plan.h"

namespace duckdb {
namespace {

IRS_NO_INLINE bool GlobMultiByteCharacter(const char* data, idx_t size,
                                          idx_t& pos, uint32_t& character) {
  const auto* bytes = reinterpret_cast<const irs::byte_type*>(data);
  size_t end = pos;
  while (end > 0 && pos - end < 3 &&
         irs::utf8_utils::IsContinuation(data[end])) {
    end--;
  }
  if (end < pos) {
    irs::utf8_utils::DecodeReplacing(bytes, size, end);
    if (end > pos) {
      return false;
    }
  }
  end = pos;
  character = irs::utf8_utils::DecodeReplacing(bytes, size, end);
  pos = end;
  return true;
}

IRS_FORCE_INLINE bool GlobCharacter(const char* data, idx_t size, idx_t& pos,
                                    uint32_t& character) {
  if (absl::ascii_isascii(static_cast<uint8_t>(data[pos]))) [[likely]] {
    character = static_cast<uint8_t>(data[pos++]);
    return true;
  }
  auto end = pos;
  const bool starts_here = GlobMultiByteCharacter(data, size, end, character);
  pos = end;
  return starts_here;
}

}  // namespace

static bool GlobMatchesBracket(uint32_t s, const char* pattern, idx_t plen,
                               idx_t& pidx, bool& valid_pattern) {
  idx_t pos = pidx;
  valid_pattern = false;
  if (pos == plen) {
    return false;
  }
  // check the first character
  // if it is an exclamation mark we need to invert our logic
  const bool invert = pattern[pos] == '!';
  pos += invert;
  bool found_match = false;
  const idx_t start_pos = pos;
  // now check the remainder of the pattern
  while (pos < plen) {
    // if the first character is a closing bracket, we match it literally
    // otherwise it indicates an end of bracket
    if (pattern[pos] == ']' && pos > start_pos) {
      // end of bracket found: we are done
      pidx = pos + 1;
      valid_pattern = true;
      return found_match != invert;
    }
    uint32_t first;
    GlobCharacter(pattern, plen, pos, first);
    if (pos == plen) {
      // no next character!
      return false;
    }
    uint32_t last = first;
    if (pattern[pos] == '-' && pos + 1 < plen && pattern[pos + 1] != ']') {
      // range! find the next character in the range
      ++pos;
      GlobCharacter(pattern, plen, pos, last);
    }
    found_match |= s >= first && s <= last;
  }
  // no end of bracket: invalid pattern
  return false;
}

bool Glob(const char* string, idx_t slen, const char* pattern, idx_t plen,
          bool allow_question_mark) {
  idx_t sidx = 0;
  idx_t pidx = 0;
  idx_t star_pidx = 0;
  idx_t star_sidx = 0;
  bool has_star = false;
  // main matching loop
  while (sidx < slen) {
    bool matched = false;
    idx_t next_pidx = pidx;
    if (pidx < plen) {
      auto p = pattern[pidx];
      switch (p) {
        case '*': {
          // asterisk: match any set of characters
          pidx++;
          // skip any subsequent asterisks
          while (pidx < plen && pattern[pidx] == '*') {
            pidx++;
          }
          // if the asterisk is the last character, the pattern always matches
          if (pidx == plen) {
            return true;
          }
          has_star = true;
          // remember the pattern position right after '*', and the current
          // string position
          star_pidx = pidx;
          star_sidx = sidx;
          continue;
        }
        case '?':
          // when enabled: matches anything but null
          if (allow_question_mark) {
            uint32_t s;
            if (!GlobCharacter(string, slen, sidx, s)) {
              break;
            }
            pidx++;
            continue;
          }
          matched = string[sidx] == p;
          next_pidx = pidx + 1;
          break;
        case '[': {
          next_pidx = pidx + 1;
          idx_t next_sidx = sidx;
          uint32_t s;
          if (!GlobCharacter(string, slen, next_sidx, s)) {
            break;
          }
          bool valid_pattern;
          matched =
            GlobMatchesBracket(s, pattern, plen, next_pidx, valid_pattern);
          if (!valid_pattern) {
            return false;
          }
          if (matched) {
            sidx = next_sidx;
            pidx = next_pidx;
            continue;
          }
          break;
        }
        case '\\':
          // escape character, next character needs to match literally
          pidx++;
          // check that we still have a character remaining
          if (pidx == plen) {
            return false;
          }
          matched = string[sidx] == pattern[pidx];
          next_pidx = pidx + 1;
          break;
        default:
          // not a control character: characters need to match literally
          matched = string[sidx] == p;
          next_pidx = pidx + 1;
          break;
      }
    }
    if (matched) {
      sidx++;
      pidx = next_pidx;
      continue;
    }
    if (!has_star) {
      return false;
    }
    // backtrack: the last '*' consumes one more character and we retry from
    // there
    star_sidx++;
    sidx = star_sidx;
    pidx = star_pidx;
  }
  while (pidx < plen && pattern[pidx] == '*') {
    pidx++;
  }
  // we are finished only if we have consumed the full pattern
  return pidx == plen;
}

namespace {

struct StandardCharacterReader {
  static void NextCharacter(const char* sdata, idx_t slen, idx_t& sidx) {
    sidx++;
    while (sidx < slen && irs::utf8_utils::IsContinuation(sdata[sidx])) {
      sidx++;
    }
  }

  static char Operation(const char* data, idx_t pos) { return data[pos]; }
};

struct ASCIILCaseReader {
  static void NextCharacter(const char* sdata, idx_t slen, idx_t& sidx) {
    StandardCharacterReader::NextCharacter(sdata, slen, sidx);
  }

  static char Operation(const char* data, idx_t pos) {
    return (char)absl::ascii_tolower((uint8_t)data[pos]);
  }
};

struct ByteReader {
  static void NextCharacter(const char* sdata, idx_t slen, idx_t& sidx) {
    sidx++;
  }

  static char Operation(const char* data, idx_t pos) { return data[pos]; }
};

template<bool BYTES>
using LikeReader =
  std::conditional_t<BYTES, ByteReader, StandardCharacterReader>;

template<char PERCENTAGE, char UNDERSCORE, bool HAS_ESCAPE,
         typename READER = StandardCharacterReader>
bool TemplatedLikeOperator(const char* sdata, idx_t slen, const char* pdata,
                           idx_t plen, char escape) {
  idx_t pidx = 0;
  idx_t sidx = 0;
  // position right after the last '%' seen, used to retry the match one
  // character further on mismatch
  bool has_percentage = false;
  idx_t retry_pidx = 0;
  idx_t retry_sidx = 0;
  while (sidx < slen) {
    if (pidx < plen) {
      char pchar = READER::Operation(pdata, pidx);
      char schar = READER::Operation(sdata, sidx);
      if (HAS_ESCAPE && pchar == escape) {
        if (pidx + 1 == plen) {
          throw SyntaxException(
            Exception::InitializeExtraInfo("INVALID_ESCAPE_SEQUENCE",
                                           optional_idx()),
            "LIKE pattern must not end with escape character");
        }
        if (READER::Operation(pdata, pidx + 1) == schar) {
          pidx += 2;
          sidx++;
          continue;
        }
      } else if (pchar == UNDERSCORE) {
        pidx++;
        READER::NextCharacter(sdata, slen, sidx);
        continue;
      } else if (pchar == PERCENTAGE) {
        pidx++;
        while (pidx < plen && pdata[pidx] == PERCENTAGE) {
          pidx++;
        }
        if (pidx == plen) {
          return true; /* tail is acceptable */
        }
        has_percentage = true;
        retry_pidx = pidx;
        retry_sidx = sidx;
        continue;
      } else if (pchar == schar) {
        pidx++;
        sidx++;
        continue;
      }
    }
    if (!has_percentage) {
      return false;
    }
    pidx = retry_pidx;
    sidx = ++retry_sidx;
  }
  while (pidx < plen && pdata[pidx] == PERCENTAGE &&
         !(HAS_ESCAPE && escape == PERCENTAGE)) {
    pidx++;
  }
  return pidx == plen && sidx == slen;
}

std::unique_ptr<FunctionData> LikeBindFunction(BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  // pattern is the second argument. If its constant, we can already prepare the
  // pattern and store it for later.
  D_ASSERT(arguments.size() == 2 || arguments.size() == 3);
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::VARCHAR &&
        !StringType::GetCollation(arg->GetReturnType()).empty()) {
      return nullptr;
    }
  }
  auto pattern_str = input.TryGetConstant(1);
  if (pattern_str) {
    return LikeMatcher::CreateLikeMatcher(pattern_str->ToString());
  }
  return nullptr;
}

std::unique_ptr<FunctionData> BlobLikeBindFunction(
  BindScalarFunctionInput& input) {
  auto pattern = input.TryGetConstant(1);
  if (pattern) {
    return LikeMatcher::CreateLiteralMatcher(StringValue::Get(*pattern), true,
                                             '\\');
  }
  return nullptr;
}

template<bool BYTES>
bool LikeOperatorFunction(const string_t& s, const string_t& pat) {
  return TemplatedLikeOperator<'%', '_', false, LikeReader<BYTES>>(
    s.GetData(), s.GetSize(), pat.GetData(), pat.GetSize(), '\0');
}

template<bool BYTES>
bool LikeOperatorFunction(const string_t& s, const string_t& pat, char escape) {
  return TemplatedLikeOperator<'%', '_', true, LikeReader<BYTES>>(
    s.GetData(), s.GetSize(), pat.GetData(), pat.GetSize(), escape);
}

static void CheckEscapeString(const string_t& escape, bool bytes) {
  if (escape.GetSize() <= 1) {
    return;
  }
  int length = 0;
  if (!bytes) {
    irs::utf8_utils::Utf8ToCodepoint(escape.GetData(), length,
                                     escape.GetSize());
  }
  if (static_cast<idx_t>(length) != escape.GetSize()) {
    auto extra_info =
      Exception::InitializeExtraInfo("INVALID_ESCAPE_SEQUENCE", optional_idx());
    extra_info["hint"] = "Escape string must be empty or one character.";
    throw SyntaxException(extra_info, "invalid escape string");
  }
}

char GetEscapeChar(const string_t& escape, bool bytes) {
  CheckEscapeString(escape, bytes);
  return escape.GetSize() == 0 ? '\0' : *escape.GetData();
}

bool CaseCanChangeEscapes(const char* data, idx_t size, char escape) {
  auto letter = static_cast<uint8_t>(absl::ascii_tolower(escape));
  bool found = false;
  for (idx_t i = 0; i < size; i++) {
    auto c = static_cast<uint8_t>(data[i]);
    found |= (c | 0x20) == letter || c >= 0x80;
  }
  return found;
}

idx_t WithBackslashEscape(const char* data, idx_t size, std::string_view escape,
                          char* result) {
  idx_t length = 0;
  for (idx_t i = 0; i < size; i++) {
    if (std::string_view(data + i, size - i).starts_with(escape)) {
      result[length++] = '\\';
      i += escape.size();
      if (i < size) {
        result[length++] = data[i];
      }
    } else if (data[i] == '\\') {
      result[length++] = '\\';
      result[length++] = '\\';
    } else {
      result[length++] = data[i];
    }
  }
  return length;
}

template<bool BYTES>
bool LikeEscapeOperator(const string_t& str, const string_t& pattern,
                        const string_t& escape, std::string& rewritten) {
  char escape_char = GetEscapeChar(escape, BYTES);
  if (escape.GetSize() > 1) {
    rewritten.resize(2 * pattern.GetSize());
    rewritten.resize(WithBackslashEscape(
      pattern.GetData(), pattern.GetSize(),
      std::string_view(escape.GetData(), escape.GetSize()), rewritten.data()));
    string_t backslash_pattern(rewritten.data(),
                               UnsafeNumericCast<uint32_t>(rewritten.size()));
    return LikeOperatorFunction<BYTES>(str, backslash_pattern, '\\');
  }
  return escape.GetSize() == 0
           ? LikeOperatorFunction<BYTES>(str, pattern)
           : LikeOperatorFunction<BYTES>(str, pattern, escape_char);
}

bool UniformPattern(const Vector& patterns, string_t& pattern) {
  if (patterns.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(patterns)) {
      return false;
    }
    pattern = *ConstantVector::GetData<string_t>(patterns);
    return true;
  }
  auto values = patterns.Values<string_t>();
  if (values.size() == 0 || !values[0].IsValid()) {
    return false;
  }
  pattern = values[0].GetValue();
  for (auto entry : values) {
    if (!entry.IsValid() || entry.GetValue() != pattern) {
      return false;
    }
  }
  return true;
}

struct LikeLocalState : public FunctionLocalState {
  template<bool BYTES>
  optional_ptr<LikeMatcher> Matcher(const string_t& pattern, bool has_escape,
                                    char escape) {
    if (!prepared || pattern != last_pattern || has_escape != last_has_escape ||
        escape != last_escape) {
      last_pattern.assign(pattern.GetData(), pattern.GetSize());
      last_has_escape = has_escape;
      last_escape = escape;
      matcher =
        BYTES
          ? LikeMatcher::CreateLiteralMatcher(last_pattern, has_escape, escape)
          : LikeMatcher::CreateLikeMatcher(last_pattern, has_escape, escape);
      prepared = true;
    }
    return matcher.get();
  }

  std::string last_pattern;
  bool last_has_escape = false;
  char last_escape = '\0';
  bool prepared = false;
  std::unique_ptr<LikeMatcher> matcher;
};

std::unique_ptr<FunctionLocalState> LikeInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<LikeLocalState>();
}

template<bool INVERT>
void MatchAll(LikeMatcher& matcher, const Vector& strings, Vector& result) {
  if (matcher.HasPlan()) {
    UnaryExecutor::Execute<string_t, bool>(
      strings, result, [&](const string_t& str) {
        bool match = matcher.MatchPlan(str);
        return INVERT ? !match : match;
      });
    return;
  }
  UnaryExecutor::Execute<string_t, bool>(strings, result,
                                         [&](const string_t& str) {
                                           bool match = matcher.Match(str);
                                           return INVERT ? !match : match;
                                         });
}

template<bool INVERT, bool BYTES>
void LikeMatchPatterns(LikeLocalState& lstate, const Vector& strings,
                       const Vector& patterns, bool has_escape, char escape,
                       Vector& result) {
  string_t pattern;
  if (UniformPattern(patterns, pattern)) {
    auto matcher = lstate.Matcher<BYTES>(pattern, has_escape, escape);
    if (matcher) {
      MatchAll<INVERT>(*matcher, strings, result);
      return;
    }
  }
  // use generic like matcher
  if (has_escape) {
    BinaryExecutor::Execute<string_t, string_t, bool>(
      strings, patterns, result,
      [&](const string_t& str, const string_t& pattern) {
        bool match = LikeOperatorFunction<BYTES>(str, pattern, escape);
        return INVERT ? !match : match;
      });
    return;
  }
  BinaryExecutor::Execute<string_t, string_t, bool>(
    strings, patterns, result,
    [&](const string_t& str, const string_t& pattern) {
      bool match = LikeOperatorFunction<BYTES>(str, pattern);
      return INVERT ? !match : match;
    });
}

struct ILikeBuffer {
  char* Reserve(idx_t size) {
    if (size > capacity) {
      data = std::make_unique_for_overwrite<char[]>(size);
      capacity = size;
    }
    return data.get();
  }

  string_t Lower(const string_t& input) {
    auto result =
      Reserve(irs::analysis::casing::CaseConvertUtf8Bound(input.GetSize()));
    auto lower_size = irs::analysis::casing::CaseConvertUtf8<true>(
      input.AsView(), reinterpret_cast<irs::byte_type*>(result));
    return string_t(result, UnsafeNumericCast<uint32_t>(lower_size));
  }

  std::unique_ptr<char[]> data;
  idx_t capacity = 0;
};

bool HasNonAsciiLoweringToAscii(const char* data, idx_t size) {
  idx_t i = 0;
  for (; i + SwarWord::SIZE <= size; i += SwarWord::SIZE) {
    auto word = Load<uint64_t>(const_data_ptr_cast(data + i));
    if (SwarWord::ZeroBytes(word ^ SwarWord::Repeat(0xC4)) |
        SwarWord::ZeroBytes(word ^ SwarWord::Repeat(0xE2))) {
      break;
    }
  }
  for (; i + 1 < size; i++) {
    auto byte = static_cast<uint8_t>(data[i]);
    auto next = static_cast<uint8_t>(data[i + 1]);
    if ((byte == 0xC4 && next == 0xB0) ||
        (byte == 0xE2 && next == 0x84 && i + 2 < size &&
         static_cast<uint8_t>(data[i + 2]) == 0xAA)) {
      return true;
    }
  }
  return false;
}

struct ILikePattern {
  bool MustLower(const string_t& str, idx_t ascii_end) const {
    return !ascii || HasNonAsciiLoweringToAscii(str.GetData() + ascii_end,
                                                str.GetSize() - ascii_end);
  }

  template<typename READER = StandardCharacterReader>
  bool Match(const string_t& str) {
    if (!has_escape) {
      return TemplatedLikeOperator<'%', '_', false, READER>(
        str.GetData(), str.GetSize(), pattern.GetData(), pattern.GetSize(),
        '\0');
    }
    return TemplatedLikeOperator<'%', '_', true, READER>(
      str.GetData(), str.GetSize(), pattern.GetData(), pattern.GetSize(),
      escape);
  }

  string_t pattern;
  bool has_escape;
  char escape;
  bool ascii;
};

struct ILikeMatcher {
  explicit ILikeMatcher(const ILikePattern& lowered_p) : lowered(lowered_p) {
    auto size = lowered.pattern.GetSize();
    if (!lowered.pattern.IsInlined()) {
      auto copy = buffer.Reserve(size);
      memcpy(copy, lowered.pattern.GetData(), size);
      lowered.pattern = string_t(copy, UnsafeNumericCast<uint32_t>(size));
    }
    // Build a case-insensitive matcher from the lowercased pattern. Returns
    // null for patterns with '_'; in that case we fall back to the generic
    // matcher, which folds ASCII case as it reads a string that is not
    // lowercased.
    matcher = LikeMatcher::CreateLiteralMatcher(
      std::string(lowered.pattern.GetData(), size), lowered.has_escape,
      lowered.escape);
  }

  template<bool KNOWN_ASCII>
  bool Match(const string_t& str, ILikeBuffer& lowered_str) {
    if (!KNOWN_ASCII) {
      auto ascii_end =
        irs::utf8_utils::AsciiPrefix(str.GetData(), str.GetSize());
      if (ascii_end != str.GetSize()) {
        return MatchNonAscii(str, ascii_end, lowered_str);
      }
    }
    return MatchUnlowered(str);
  }

  bool MatchUnlowered(const string_t& str) {
    if (matcher) {
      return matcher->Match<true>(str);
    }
    return lowered.Match<ASCIILCaseReader>(str);
  }

  [[gnu::noinline]] bool MatchNonAscii(const string_t& str, idx_t ascii_end,
                                       ILikeBuffer& lowered_str) {
    if (!lowered.MustLower(str, ascii_end)) {
      return MatchUnlowered(str);
    }
    return MatchLowered(str, lowered_str);
  }

  [[gnu::noinline]] bool MatchLowered(const string_t& str,
                                      ILikeBuffer& lowered_str) {
    auto str_lcase = lowered_str.Lower(str);
    if (matcher) {
      return matcher->Match(str_lcase);
    }
    return lowered.Match(str_lcase);
  }

  ILikeBuffer buffer;
  ILikePattern lowered;
  std::unique_ptr<LikeMatcher> matcher;
};

struct ILikeLocalState : public FunctionLocalState {
  ILikePattern LowerPattern(string_t input, const string_t& escape) {
    char escape_char = GetEscapeChar(escape, false);
    bool has_escape = escape.GetSize() != 0;
    if (escape.GetSize() > 1 ||
        (has_escape && absl::ascii_isalpha(escape_char) &&
         CaseCanChangeEscapes(input.GetData(), input.GetSize(), escape_char))) {
      auto result = escaped.Reserve(2 * input.GetSize());
      auto size = WithBackslashEscape(
        input.GetData(), input.GetSize(),
        std::string_view(escape.GetData(), escape.GetSize()), result);
      input = string_t(result, UnsafeNumericCast<uint32_t>(size));
      escape_char = '\\';
    }
    auto lowered = pattern.Lower(input);
    auto ascii = irs::utf8_utils::IsAscii(lowered.GetData(), lowered.GetSize());
    return {lowered, has_escape, escape_char, ascii};
  }

  // reusable scratch buffer for the strings that must be lowercased (grown on
  // demand)
  ILikeBuffer str;
  ILikeBuffer escaped;
  ILikeBuffer pattern;
  std::string constant_pattern;
  std::string constant_escape;
  std::unique_ptr<ILikeMatcher> constant_matcher;
};

std::unique_ptr<FunctionLocalState> ILikeInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<ILikeLocalState>();
}

template<bool KNOWN_ASCII>
bool ILikeOperatorFunction(ILikeLocalState& lstate, const string_t& str,
                           const string_t& pattern, const string_t& escape) {
  auto pat_lcase = lstate.LowerPattern(pattern, escape);
  if (!KNOWN_ASCII) {
    auto ascii_end = irs::utf8_utils::AsciiPrefix(str.GetData(), str.GetSize());
    if (ascii_end != str.GetSize() && pat_lcase.MustLower(str, ascii_end)) {
      auto str_lcase = lstate.str.Lower(str);
      return pat_lcase.Match(str_lcase);
    }
  }
  return pat_lcase.Match<ASCIILCaseReader>(str);
}

struct GlobOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(const TA& str, const TB& pattern) {
    return Glob(str.GetData(), str.GetSize(), pattern.GetData(),
                pattern.GetSize());
  }
};

template<bool INVERT, bool BYTES>
void LikeEscapeFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  const auto& str = args.data[0];
  const auto& pattern = args.data[1];
  const auto& escape = args.data[2];

  if (escape.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      !ConstantVector::IsNull(escape)) {
    auto escape_str = *ConstantVector::GetData<string_t>(escape);
    if (escape_str.GetSize() <= 1) {
      auto& lstate = downCast<LikeLocalState>(
        *ExecuteFunctionState::GetFunctionState(state));
      LikeMatchPatterns<INVERT, BYTES>(
        lstate, str, pattern, escape_str.GetSize() == 1,
        GetEscapeChar(escape_str, BYTES), result);
      return;
    }
  }
  std::string rewritten;
  TernaryExecutor::Execute<string_t, string_t, string_t, bool>(
    str, pattern, escape, result,
    [&](const string_t& str, const string_t& pattern, const string_t& escape) {
      bool match = LikeEscapeOperator<BYTES>(str, pattern, escape, rewritten);
      return INVERT ? !match : match;
    });
}

template<bool INVERT, bool KNOWN_ASCII>
void ILikeConstantPattern(ILikeLocalState& lstate, const Vector& str_vec,
                          const string_t& pattern, const string_t& escape,
                          Vector& result) {
  if (!lstate.constant_matcher || pattern != lstate.constant_pattern ||
      escape != lstate.constant_escape) {
    lstate.constant_matcher.reset();
    lstate.constant_pattern.assign(pattern.GetData(), pattern.GetSize());
    lstate.constant_escape.assign(escape.GetData(), escape.GetSize());
    // lowercase the pattern exactly once, up front
    lstate.constant_matcher =
      std::make_unique<ILikeMatcher>(lstate.LowerPattern(pattern, escape));
  }
  auto& matcher = *lstate.constant_matcher;
  UnaryExecutor::Execute<string_t, bool>(
    str_vec, result, [&](const string_t& str) {
      bool match = matcher.Match<KNOWN_ASCII>(str, lstate.str);
      return INVERT ? !match : match;
    });
}

// Execution function for ILIKE / NOT ILIKE ... ESCAPE. Mirrors ILikeFunction:
// when every row has the same pattern and escape, lowercase the pattern once
// and reuse a scratch buffer for the strings that must be lowercased.
template<bool INVERT>
void ILikeEscapeFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& lstate =
    downCast<ILikeLocalState>(*ExecuteFunctionState::GetFunctionState(state));
  auto& str_vec = args.data[0];
  auto& pattern_vec = args.data[1];
  auto& escape_vec = args.data[2];

  string_t pattern;
  string_t escape;
  if (UniformPattern(pattern_vec, pattern) &&
      UniformPattern(escape_vec, escape)) {
    ILikeConstantPattern<INVERT, false>(lstate, str_vec, pattern, escape,
                                        result);
    return;
  }
  // the pattern or escape differs between rows: fall back to the generic
  // per-row implementation
  TernaryExecutor::Execute<string_t, string_t, string_t, bool>(
    str_vec, pattern_vec, escape_vec, result,
    [&](const string_t& str, const string_t& pattern, const string_t& escape) {
      bool match = ILikeOperatorFunction<false>(lstate, str, pattern, escape);
      return INVERT ? !match : match;
    });
}

// Execution function for ILIKE / NOT ILIKE.
// When every row has the same pattern we lowercase it exactly once instead of
// once per row, and a string that must be lowercased goes through a single
// scratch buffer instead of a heap allocation per row.
template<bool INVERT, bool KNOWN_ASCII>
void ILikeFunction(DataChunk& input, ExpressionState& state, Vector& result) {
  auto& lstate =
    downCast<ILikeLocalState>(*ExecuteFunctionState::GetFunctionState(state));
  auto& pattern_vec = input.data[1];
  string_t escape("\\", 1);
  string_t pattern;
  if (UniformPattern(pattern_vec, pattern)) {
    ILikeConstantPattern<INVERT, KNOWN_ASCII>(lstate, input.data[0], pattern,
                                              escape, result);
    return;
  }
  // the pattern differs between rows: fall back to the generic per-row
  // implementation
  BinaryExecutor::Execute<string_t, string_t, bool>(
    input.data[0], pattern_vec, result,
    [&](const string_t& str, const string_t& pattern) {
      bool match =
        ILikeOperatorFunction<KNOWN_ASCII>(lstate, str, pattern, escape);
      return INVERT ? !match : match;
    });
}

template<bool INVERT>
std::unique_ptr<BaseStatistics> ILikePropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  D_ASSERT(child_stats.size() >= 1);
  // can only propagate stats if the children have stats
  if (!StringStats::CanContainUnicode(child_stats[0])) {
    expr.FunctionMutable().SetFunctionCallback(ILikeFunction<INVERT, true>);
  }
  return nullptr;
}

template<bool INVERT, bool BYTES>
void RegularLikeFunction(DataChunk& input, ExpressionState& state,
                         Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  if (func_expr.BindInfo()) {
    auto& matcher = downCast<LikeMatcher>(*func_expr.BindInfo());
    // use fast like matcher
    MatchAll<INVERT>(matcher, input.data[0], result);
  } else {
    auto& lstate =
      downCast<LikeLocalState>(*ExecuteFunctionState::GetFunctionState(state));
    LikeMatchPatterns<INVERT, BYTES>(lstate, input.data[0], input.data[1], true,
                                     '\\', result);
  }
}

template<bool GLOB>
bool PatternMinSize(const std::string& pattern, bool has_escape, char escape,
                    idx_t& min_size) {
  min_size = 0;
  for (idx_t i = 0; i < pattern.size(); i++) {
    auto c = pattern[i];
    if (has_escape && c == escape) {
      if (++i == pattern.size()) {
        return false;
      }
    } else if (c == (GLOB ? '*' : '%')) {
      continue;
    } else if (GLOB && c == '[') {
      min_size++;
      return true;
    }
    min_size++;
  }
  return true;
}

template<bool GLOB>
FilterPropagateResult PatternFilterPrune(
  const FunctionStatisticsPruneInput& input) {
  auto& children = input.function.GetChildren();
  if (children.size() < 2 ||
      children[1]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  bool has_escape = true;
  char escape = '\\';
  if (children.size() == 3) {
    if (children[2]->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    auto& escape_value =
      downCast<BoundConstantExpression>(*children[2]).GetValue();
    if (escape_value.IsNull() || StringValue::Get(escape_value).size() > 1) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }
    has_escape = !StringValue::Get(escape_value).empty();
    escape = has_escape ? StringValue::Get(escape_value)[0] : '\0';
  }
  auto column_stats = input.ChildStats(0);
  if (!column_stats ||
      column_stats->GetStatsType() != StatisticsType::STRING_STATS) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!column_stats->CanHaveNoNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  auto& pattern_value =
    downCast<BoundConstantExpression>(*children[1]).GetValue();
  if (pattern_value.IsNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  idx_t min_size = 0;
  if (!PatternMinSize<GLOB>(StringValue::Get(pattern_value), has_escape, escape,
                            min_size) ||
      !StringStats::HasMaxStringLength(*column_stats) ||
      StringStats::MaxStringLength(*column_stats) >= min_size) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  return FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

template<bool INVERT, bool BYTES>
ScalarFunction LikeOverload(const char* name) {
  const auto type = BYTES ? LogicalType::BLOB : LogicalType::VARCHAR;
  ScalarFunction like(name, {type, type}, LogicalType::BOOLEAN,
                      RegularLikeFunction<INVERT, BYTES>,
                      BYTES ? BlobLikeBindFunction : LikeBindFunction, nullptr,
                      LikeInitLocalState);
  if (!BYTES) {
    like.SetCollationHandling(
      FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  }
  like.GetSignature().GetParameter(0).SetName("string");
  like.GetSignature().GetParameter(1).SetName("pattern");
  return like;
}

bool EndsEveryEscape(std::string_view pattern, std::string_view escape) {
  if (escape.size() != 1) {
    return escape.empty();
  }
  for (size_t i = 0; i < pattern.size(); i++) {
    if (pattern[i] == escape[0] && ++i == pattern.size()) {
      return false;
    }
  }
  return true;
}

std::unique_ptr<FunctionData> LikeEscapeBind(BindScalarFunctionInput& input) {
  const auto pattern = input.TryGetConstant(1);
  const auto escape = input.TryGetConstant(2);
  if (pattern && !pattern->IsNull() && escape && !escape->IsNull() &&
      EndsEveryEscape(StringValue::Get(*pattern), StringValue::Get(*escape))) {
    input.GetBoundFunction().SetErrorMode(FunctionErrors::CANNOT_ERROR);
  }
  return nullptr;
}

template<bool INVERT, bool BYTES>
ScalarFunction LikeEscapeOverload(const char* name) {
  const auto type = BYTES ? LogicalType::BLOB : LogicalType::VARCHAR;
  ScalarFunction like_escape(name, {}, LogicalType::BOOLEAN,
                             LikeEscapeFunction<INVERT, BYTES>, LikeEscapeBind,
                             nullptr, LikeInitLocalState);
  like_escape.GetSignature()
    .AddParameter("string", type)
    .AddParameter("like_specifier", type)
    .AddParameter("escape_character", type);
  if (!BYTES) {
    like_escape.SetCollationHandling(
      FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  }
  like_escape.SetFallible();
  return like_escape;
}

}  // namespace

ScalarFunctionSet NotLikeFun::GetFunctions() {
  ScalarFunctionSet set("!~~");
  set.AddFunction(LikeOverload<true, false>("!~~"));
  set.AddFunction(LikeOverload<true, true>("!~~"));
  return set;
}

ScalarFunction GlobPatternFun::GetFunction() {
  ScalarFunction glob(
    "~~~", {LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::BOOLEAN,
    ScalarFunction::BinaryFunction<string_t, string_t, bool, GlobOperator>);
  glob.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  glob.GetSignature().GetParameter(0).SetName("string");
  glob.GetSignature().GetParameter(1).SetName("pattern");
  glob.SetFilterPruneCallback(PatternFilterPrune<true>);
  return glob;
}

ScalarFunction ILikeFun::GetFunction() {
  ScalarFunction ilike("~~*", {LogicalType::VARCHAR, LogicalType::VARCHAR},
                       LogicalType::BOOLEAN, ILikeFunction<false, false>,
                       nullptr, ILikePropagateStats<false>,
                       ILikeInitLocalState);
  ilike.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  ilike.GetSignature().GetParameter(0).SetName("string");
  ilike.GetSignature().GetParameter(1).SetName("pattern");
  return ilike;
}

ScalarFunction NotILikeFun::GetFunction() {
  ScalarFunction not_ilike("!~~*", {LogicalType::VARCHAR, LogicalType::VARCHAR},
                           LogicalType::BOOLEAN, ILikeFunction<true, false>,
                           nullptr, ILikePropagateStats<true>,
                           ILikeInitLocalState);
  not_ilike.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  not_ilike.GetSignature().GetParameter(0).SetName("string");
  not_ilike.GetSignature().GetParameter(1).SetName("pattern");
  return not_ilike;
}

ScalarFunctionSet LikeFun::GetFunctions() {
  ScalarFunctionSet set("~~");
  auto like = LikeOverload<false, false>("~~");
  like.SetFilterPruneCallback(PatternFilterPrune<false>);
  set.AddFunction(like);
  auto like_bytes = LikeOverload<false, true>("~~");
  like_bytes.SetFilterPruneCallback(PatternFilterPrune<false>);
  set.AddFunction(like_bytes);
  return set;
}

ScalarFunctionSet NotLikeEscapeFun::GetFunctions() {
  ScalarFunctionSet set("not_like_escape");
  set.AddFunction(LikeEscapeOverload<true, false>("not_like_escape"));
  set.AddFunction(LikeEscapeOverload<true, true>("not_like_escape"));
  return set;
}

ScalarFunction IlikeEscapeFun::GetFunction() {
  ScalarFunction ilike_escape("ilike_escape", {}, LogicalType::BOOLEAN,
                              ILikeEscapeFunction<false>, LikeEscapeBind,
                              nullptr, ILikeInitLocalState);
  ilike_escape.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("like_specifier", LogicalType::VARCHAR)
    .AddParameter("escape_character", LogicalType::VARCHAR);
  ilike_escape.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  ilike_escape.SetFallible();
  return ilike_escape;
}

ScalarFunction NotIlikeEscapeFun::GetFunction() {
  ScalarFunction not_ilike_escape("not_ilike_escape", {}, LogicalType::BOOLEAN,
                                  ILikeEscapeFunction<true>, LikeEscapeBind,
                                  nullptr, ILikeInitLocalState);
  not_ilike_escape.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("like_specifier", LogicalType::VARCHAR)
    .AddParameter("escape_character", LogicalType::VARCHAR);
  not_ilike_escape.SetCollationHandling(
    FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS);
  not_ilike_escape.SetFallible();
  return not_ilike_escape;
}
ScalarFunctionSet LikeEscapeFun::GetFunctions() {
  ScalarFunctionSet set("like_escape");
  auto like_escape = LikeEscapeOverload<false, false>("like_escape");
  like_escape.SetFilterPruneCallback(PatternFilterPrune<false>);
  set.AddFunction(like_escape);
  auto like_escape_bytes = LikeEscapeOverload<false, true>("like_escape");
  like_escape_bytes.SetFilterPruneCallback(PatternFilterPrune<false>);
  set.AddFunction(like_escape_bytes);
  return set;
}

//===--------------------------------------------------------------------===//
// similar_to_escape
//===--------------------------------------------------------------------===//
// The parser rewrites `x SIMILAR TO y` into
// `regexp_full_match(x, similar_to_escape(y))`, so this translation has to live
// beside the parser rather than in a server-side function set -- otherwise the
// rewrite emits a call that a plain DuckDB has no way to resolve.
static void AppendCodepoint(std::string& result, uint32_t codepoint) {
  absl::StrAppend(&result, "\\x{", absl::Hex(codepoint), "}");
}

static void AppendEscape(std::string& result, std::string_view pattern,
                         idx_t& i) {
  const char escaped = pattern[i];
  const auto rest = pattern.substr(i + 1);
  switch (escaped) {
    case 'b':
      return AppendCodepoint(result, 0x08);
    case 'B':
      result += "\\\\";
      return;
    case 'e':
      return AppendCodepoint(result, 0x1B);
    case 'y':
      result += "\\b";
      return;
    case 'Y':
      result += "\\B";
      return;
    case 'Z':
      result += "\\z";
      return;
    case 'c':
      if (!rest.empty()) {
        int length = 0;
        const auto codepoint =
          irs::utf8_utils::Utf8ToCodepoint(rest.data(), length, rest.size());
        AppendCodepoint(result, static_cast<uint32_t>(codepoint) & 0x1F);
        i += static_cast<idx_t>(length);
        return;
      }
      break;
    case 'x':
    case 'u':
    case 'U': {
      const idx_t digits = static_cast<idx_t>(
        absl::c_find_if_not(rest,
                            [](char c) {
                              return absl::ascii_isxdigit(
                                static_cast<unsigned char>(c));
                            }) -
        rest.begin());
      const idx_t wanted = escaped == 'x'   ? std::min<idx_t>(digits, 8)
                           : escaped == 'u' ? 4
                                            : 8;
      uint32_t codepoint = 0;
      if (digits >= wanted && (escaped != 'x' || digits == wanted) &&
          wanted != 0 &&
          absl::SimpleHexAtoi(rest.substr(0, wanted), &codepoint) &&
          codepoint <= 0x10FFFF) {
        AppendCodepoint(result, codepoint);
        i += wanted;
        return;
      }
      break;
    }
    case '0': {
      uint32_t codepoint = 0;
      idx_t digits = 0;
      for (; digits < 2 && digits < rest.size() && rest[digits] >= '0' &&
             rest[digits] <= '7';
           digits++) {
        codepoint = codepoint * 8 + static_cast<uint32_t>(rest[digits] - '0');
      }
      AppendCodepoint(result, codepoint);
      i += digits;
      return;
    }
    default:
      if (static_cast<unsigned char>(escaped) >= 0x80) {
        result += escaped;
        return;
      }
      break;
  }
  absl::StrAppend(&result, "\\", std::string_view(&escaped, 1));
}

static std::string SimilarToRegex(const string_t& pattern_str,
                                  std::string_view escape,
                                  bool shortest_prefix) {
  auto pattern = pattern_str.GetData();
  auto plen = pattern_str.GetSize();

  static constexpr std::string_view GROUP = "(?:";
  std::string result = "^";
  result.reserve(plen + 6);
  const auto prefix_group = result.size();
  result += GROUP;

  bool after_escape = false;
  idx_t nquotes = 0;
  idx_t bracket_depth = 0;
  idx_t charclass_pos = 0;

  for (idx_t i = 0; i < plen; i++) {
    char pchar = pattern[i];
    if (after_escape) {
      if (pchar == '"' && bracket_depth < 1) {
        // escape-double-quote marks the start/end of the captured substring
        if (nquotes == 0 && shortest_prefix) {
          result.replace(prefix_group, GROUP.size(), "(?U:");
          result += ")(";
        } else if (nquotes == 0) {
          result += "){1,1}?(";
        } else if (nquotes == 1) {
          result += "){1,1}(?:";
        } else {
          throw InvalidInputException(
            Exception::InitializeExtraInfo("INVALID_USE_OF_ESCAPE_CHARACTER",
                                           optional_idx()),
            "SQL regular expression may not contain more than two "
            "escape-double-quote separators");
        }
        nquotes++;
      } else {
        AppendEscape(result, std::string_view(pattern, plen), i);
        charclass_pos = 3;
      }
      after_escape = false;
    } else if (!escape.empty() &&
               std::string_view(pattern + i, plen - i).starts_with(escape)) {
      i += escape.size() - 1;
      after_escape = true;
    } else if (bracket_depth > 0) {
      // inside a bracket expression the SIMILAR TO metacharacters are literal
      if (pchar == '\\') {
        result += '\\';
      }
      result += pchar;
      if (pchar == ']' && charclass_pos > 2) {
        bracket_depth--;
      } else if (pchar == '[') {
        bracket_depth++;
        charclass_pos = 3;
      } else if (pchar == '^') {
        charclass_pos++;
      } else {
        charclass_pos = 3;
      }
    } else if (pchar == '[') {
      result += pchar;
      bracket_depth = 1;
      charclass_pos = 1;
    } else if (pchar == '%') {
      result += ".*";
    } else if (pchar == '_') {
      result += '.';
    } else if (pchar == '(') {
      // SIMILAR TO parentheses group without capturing
      result += "(?:";
    } else if (pchar == '\\' || pchar == '.' || pchar == '^' || pchar == '$') {
      result += '\\';
      result += pchar;
    } else {
      result += pchar;
    }
  }
  result += ")$";
  return result;
}

static void SimilarToEscapeFunction(DataChunk& args, ExpressionState&,
                                    Vector& result) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, args.size(), [&](const string_t& pattern) {
      return StringVector::AddString(result,
                                     SimilarToRegex(pattern, "\\", false));
    });
}

static string_t SimilarToRegex(Vector& result, const string_t& pattern,
                               const string_t& escape, bool shortest_prefix) {
  CheckEscapeString(escape, false);
  return StringVector::AddString(
    result, SimilarToRegex(pattern,
                           std::string_view{escape.GetData(), escape.GetSize()},
                           shortest_prefix));
}

static void SimilarToEscapeWithEscapeFunction(DataChunk& args, ExpressionState&,
                                              Vector& result) {
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, args.size(),
    [&](const string_t& pattern, const string_t& escape) {
      return SimilarToRegex(result, pattern, escape, false);
    });
}

static void SimilarToEscapeShortestPrefixFunction(DataChunk& args,
                                                  ExpressionState&,
                                                  Vector& result) {
  TernaryExecutor::Execute<string_t, string_t, bool, string_t>(
    args.data[0], args.data[1], args.data[2], result,
    [&](const string_t& pattern, const string_t& escape, bool shortest_prefix) {
      return SimilarToRegex(result, pattern, escape, shortest_prefix);
    });
}

ScalarFunctionSet SimilarToEscapeFun::GetFunctions() {
  ScalarFunctionSet similar_to_escape("similar_to_escape");
  similar_to_escape.AddFunction(ScalarFunction(
    {LogicalType::VARCHAR}, LogicalType::VARCHAR, SimilarToEscapeFunction));
  similar_to_escape.AddFunction(
    ScalarFunction({LogicalType::VARCHAR, LogicalType::VARCHAR},
                   LogicalType::VARCHAR, SimilarToEscapeWithEscapeFunction));
  similar_to_escape.AddFunction(ScalarFunction(
    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BOOLEAN},
    LogicalType::VARCHAR, SimilarToEscapeShortestPrefixFunction));
  similar_to_escape.SetFallible();
  return similar_to_escape;
}

}  // namespace duckdb
