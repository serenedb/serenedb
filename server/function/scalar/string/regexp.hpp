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

#pragma once

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "re2/re2.h"
#include "re2/stringpiece.h"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/string/like_matcher.hpp"
#include "server/function/set.hpp"

namespace duckdb {
namespace regexp_util {

bool TryParseConstantPattern(std::optional<Value> pattern_value,
                             std::string& constant_string);
void ParseRegexOptions(const std::string& options, re2::RE2::Options& result,
                       bool* global_replace = nullptr,
                       bool* no_match_returns_input = nullptr);
void ParseRegexOptions(const Value& options_str, RE2::Options& target,
                       bool* global_replace = nullptr,
                       bool* no_match_returns_input = nullptr);
void ParseGroupNameList(const std::string& function_name, const Value& list_val,
                        const std::string& pattern_string,
                        RE2::Options& options, bool require_constant_pattern,
                        std::vector<std::string>& out_names,
                        child_list_t<LogicalType>& out_struct_children);

static constexpr idx_t MATCHES_PER_INTERRUPT_CHECK = 1 << 10;

idx_t AdvanceOneUTF8Basic(const re2::StringPiece& input, idx_t base);
inline bool NextMatch(const re2::RE2& pattern, const re2::StringPiece& input,
                      idx_t& position, re2::StringPiece* groups,
                      int group_count) {
  if (!pattern.Match(input, position, input.size(), re2::RE2::UNANCHORED,
                     groups, group_count)) {
    return false;
  }
  position =
    static_cast<idx_t>(groups[0].data() + groups[0].size() - input.data());
  if (groups[0].empty()) {
    position += AdvanceOneUTF8Basic(input, position);
  }
  return true;
}
idx_t SearchStart(const re2::StringPiece& input, int64_t start);
void CheckAtLeast(std::string_view parameter, int64_t value, int64_t least);
//! Throws if a regex result is not valid UTF-8
void VerifyUTF8Result(const char* data, idx_t size);
void VerifyUTF8Result(const re2::RE2& pattern, const char* data, idx_t size);
[[noreturn]] void ThrowPatternError(const re2::RE2& pattern);

inline re2::StringPiece CreateStringPiece(const string_t& input) {
  return re2::StringPiece(input.GetData(), input.GetSize());
}

}  // namespace regexp_util

struct RegexpExtractAll {
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result);
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);
  static std::unique_ptr<FunctionLocalState> InitLocalState(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data);
};

struct RegexpSubstring {
  static ScalarFunction GetFunction();
};

struct RegexpBaseBindData : public FunctionData {
  RegexpBaseBindData() : constant_pattern(false) {}
  RegexpBaseBindData(re2::RE2::Options options, std::string constant_string_p,
                     bool constant_pattern = true)
    : options(options),
      constant_string(std::move(constant_string_p)),
      constant_pattern(constant_pattern) {}

  re2::RE2::Options options;
  std::string constant_string;
  bool constant_pattern;

  bool Equals(const FunctionData& other_p) const override;
};

struct RegexpExtractAllStructBindData : public RegexpBaseBindData {
  RegexpExtractAllStructBindData(re2::RE2::Options options,
                                 std::string constant_string,
                                 bool constant_pattern,
                                 std::vector<std::string> group_names)
    : RegexpBaseBindData(options, std::move(constant_string), constant_pattern),
      group_names(std::move(group_names)) {}

  std::vector<std::string> group_names;  // order preserved

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<RegexpExtractAllStructBindData>(
      options, constant_string, constant_pattern, group_names);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<RegexpExtractAllStructBindData>(other_p);
    return RegexpBaseBindData::Equals(other) &&
           group_names == other.group_names;
  }
};

struct RegexpExtractAllStruct {
  static void Execute(DataChunk& args, ExpressionState& state, Vector& result);
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);
  static std::unique_ptr<FunctionLocalState> InitLocalState(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data);
};

struct RegexpMatchesBindData : public RegexpBaseBindData {
  RegexpMatchesBindData(re2::RE2::Options options, std::string constant_string,
                        bool constant_pattern);
  RegexpMatchesBindData(re2::RE2::Options options,
                        std::string constant_string_p, bool constant_pattern,
                        std::string range_min_p, std::string range_max_p,
                        bool range_success)
    : RegexpBaseBindData(options, std::move(constant_string_p),
                         constant_pattern),
      range_success(range_success),
      range_min(std::move(range_min_p)),
      range_max(std::move(range_max_p)) {}

  bool range_success;
  std::string range_min;
  std::string range_max;

  std::unique_ptr<FunctionData> Copy() const override;
};

struct RegexpReplaceBindData : public RegexpBaseBindData {
  RegexpReplaceBindData() : global_replace(false) {}
  RegexpReplaceBindData(re2::RE2::Options options,
                        std::string constant_string_p, bool constant_pattern,
                        bool global_replace)
    : RegexpBaseBindData(options, std::move(constant_string_p),
                         constant_pattern),
      global_replace(global_replace) {}

  bool global_replace;

  std::unique_ptr<FunctionData> Copy() const override;
  bool Equals(const FunctionData& other_p) const override;
};

struct RegexpExtractBindData : public RegexpBaseBindData {
  RegexpExtractBindData(re2::RE2::Options options,
                        std::string constant_string_p, bool constant_pattern,
                        int8_t group_index, bool no_match_returns_input = false)
    : RegexpBaseBindData(options, std::move(constant_string_p),
                         constant_pattern),
      group_index(group_index),
      no_match_returns_input(no_match_returns_input) {}

  // `regexp_extract` always extracts a single capture group. -1 represents "no
  // group requested" (e.g. NULL group argument), which the runtime treats as a
  // no-match (returns empty/input).
  int8_t group_index = 0;
  // On no match, return the input instead of an empty string (set via the `k`
  // option, also used by the regexp_replace -> regexp_extract optimizer
  // rewrite).
  bool no_match_returns_input = false;

  std::unique_ptr<FunctionData> Copy() const override;
  bool Equals(const FunctionData& other_p) const override;
};

struct RegexStringPieceArgs {
  RegexStringPieceArgs() {}
  void Init(idx_t size) {
    this->size = size;
    // Allocate for one extra, for the all-encompassing match group
    this->capacity = size + 1;
    group_buffer = AllocateArray<re2::StringPiece>(capacity);
  }
  void SetSize(idx_t size) {
    this->size = size;
    if (size + 1 > capacity) {
      Clear();
      Init(size);
    }
  }

  RegexStringPieceArgs& operator=(RegexStringPieceArgs&& other) noexcept {
    this->size = other.size;
    this->capacity = other.capacity;
    this->group_buffer = other.group_buffer;
    other.size = 0;
    other.capacity = 0;
    other.group_buffer = nullptr;
    return *this;
  }

  ~RegexStringPieceArgs() { Clear(); }

 private:
  void Clear() {
    DeleteArray<re2::StringPiece>(group_buffer, capacity);
    group_buffer = nullptr;

    size = 0;
    capacity = 0;
  }

 public:
  idx_t size{0};
  //! The currently allocated capacity for the groups
  idx_t capacity{0};
  //! Used by ExtractAll to pre-allocate the storage for the groups
  re2::StringPiece* group_buffer{nullptr};
};

class RegexLiteral {
 public:
  static std::optional<RegexLiteral> FromPattern(const re2::RE2& pattern);

  bool IsAnchored() const { return at_start || at_end; }

  IRS_FORCE_INLINE bool MatchAnchored(const re2::StringPiece& input,
                                      idx_t& position,
                                      re2::StringPiece& match) const {
    if (position > input.size() || input.size() - position < size) {
      return false;
    }
    const auto found = at_end ? input.size() - size : position;
    return input.data()[found] == first &&
           MatchAt(input, found, position, match);
  }

  auto Search() const {
    const auto text = const_uchar_ptr_cast(segment.pattern.data());
    return [text, size = size, &finder = segment.finder](
             const auto& input, auto& position, auto& match) IRS_FORCE_INLINE {
      if (position > input.size() || input.size() - position < size) {
        return false;
      }
      const auto rest = const_uchar_ptr_cast(input.data()) + position;
      const auto offset =
        FindStrInStr(rest, input.size() - position, text, size, finder);
      if (offset == DConstants::INVALID_INDEX) {
        return false;
      }
      match = input.substr(position + offset, size);
      position += offset + size;
      return true;
    };
  }

 private:
  RegexLiteral(std::string text, bool at_start, bool at_end)
    : segment(std::move(text)),
      size(segment.pattern.size()),
      first(segment.pattern.front()),
      at_start(at_start),
      at_end(at_end) {}

  bool MatchAt(const re2::StringPiece& input, idx_t found, idx_t& position,
               re2::StringPiece& match) const;

  LikeSegment segment;
  idx_t size;
  char first;
  bool at_start;
  bool at_end;
};

struct RegexLocalState : public FunctionLocalState {
  explicit RegexLocalState(RegexpBaseBindData& info, bool extract_all = false)
    : constant_pattern(re2::StringPiece(info.constant_string.c_str(),
                                        info.constant_string.size()),
                       info.options) {
    if (!constant_pattern.ok()) {
      regexp_util::ThrowPatternError(constant_pattern);
    }
    if (extract_all) {
      auto group_count_p = constant_pattern.NumberOfCapturingGroups();
      if (group_count_p != -1) {
        group_buffer.Init(NumericCast<idx_t>(group_count_p));
      }
    }
    D_ASSERT(info.constant_pattern);
    literal = RegexLiteral::FromPattern(constant_pattern);
  }

  RE2::SequentialMatcher& Matcher(int nsubmatch) {
    if (!matcher || matcher_submatches != nsubmatch) {
      matcher =
        std::make_unique<RE2::SequentialMatcher>(constant_pattern, nsubmatch);
      matcher_submatches = nsubmatch;
    }
    return *matcher;
  }

  RE2 constant_pattern;
  std::optional<RegexLiteral> literal;
  //! Used by regexp_extract_all to pre-allocate the args
  RegexStringPieceArgs group_buffer;
  std::string rewrite;
  std::string replaced;
  std::unique_ptr<RE2::SequentialMatcher> matcher;
  int matcher_submatches = 0;
};

class RegexPatternCache {
 public:
  explicit RegexPatternCache(re2::RE2::Options options);

  re2::RE2& Get(re2::StringPiece pattern);

 private:
  static constexpr idx_t CAPACITY = 8;

  re2::RE2::Options options;
  std::vector<std::pair<std::string, std::unique_ptr<re2::RE2>>> entries;
  idx_t last_used = 0;
  idx_t next_replaced = 0;
};

struct RegexPatternCacheState : public FunctionLocalState {
  explicit RegexPatternCacheState(const RegexpBaseBindData& info)
    : cache(info.options) {
    D_ASSERT(!info.constant_pattern);
  }

  RegexPatternCache cache;
  std::string rewrite;
  std::string replaced;
};

std::unique_ptr<FunctionLocalState> RegexInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data);

class RegexRowPattern {
 public:
  explicit RegexRowPattern(ExpressionState& state);

  re2::RE2& Get(const string_t& pattern) {
    return constant ? *constant
                    : cache->Get(regexp_util::CreateStringPiece(pattern));
  }

  template<typename FUNC>
  auto WithNextMatch(const string_t& pattern, FUNC&& func) {
    if (!literal) {
      return func([&regex = Get(pattern)](const auto& input, auto& position,
                                          auto& match) IRS_FORCE_INLINE {
        return regexp_util::NextMatch(regex, input, position, &match, 1);
      });
    }
    if (literal->IsAnchored()) {
      return func([&text = *literal](auto&... args)
                    IRS_FORCE_INLINE { return text.MatchAnchored(args...); });
    }
    return func(literal->Search());
  }

 private:
  optional_ptr<re2::RE2> constant;
  optional_ptr<const RegexLiteral> literal;
  optional_ptr<RegexPatternCache> cache;
};

std::unique_ptr<FunctionData> RegexpMatchesBind(BindScalarFunctionInput& input);

}  // namespace duckdb
