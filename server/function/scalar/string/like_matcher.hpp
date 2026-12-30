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

#include <span>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "re2/literal_finder.h"
#include "re2/segment_plan.h"
#include "server/function/function.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {

struct LikeSegment {
  explicit LikeSegment(std::string pattern_p)
    : pattern(std::move(pattern_p)), finder(pattern) {}

  template<bool IGNORE_CASE>
  bool At(const_data_ptr_t str) const {
    if constexpr (IGNORE_CASE) {
      return re2::LiteralFinder::EqualIgnoreCase(
        const_char_ptr_cast(str), pattern.c_str(), pattern.size());
    } else {
      return memcmp(str, pattern.c_str(), pattern.size()) == 0;
    }
  }

  template<bool IGNORE_CASE>
  idx_t Find(const_data_ptr_t str, idx_t str_len) const {
    if constexpr (IGNORE_CASE) {
      auto begin = const_char_ptr_cast(str);
      auto found = finder.FindIgnoreCase(pattern, begin, begin + str_len);
      return found ? UnsafeNumericCast<idx_t>(found - begin)
                   : DConstants::INVALID_INDEX;
    } else {
      return FindStrInStr(str, str_len, const_uchar_ptr_cast(pattern.c_str()),
                          pattern.size(), finder);
    }
  }

  std::string pattern;
  re2::LiteralFinder finder;
};

struct LikeMatcher : public FunctionData {
  LikeMatcher(std::string like_pattern_p, bool has_escape, char escape,
              std::vector<LikeSegment> segments, bool has_start_percentage,
              bool has_end_percentage,
              std::shared_ptr<const re2::SegmentPlan> plan_p)
    : like_pattern(std::move(like_pattern_p)),
      has_escape(has_escape),
      escape(escape),
      has_start_percentage(has_start_percentage),
      has_end_percentage(has_end_percentage),
      segments(std::move(segments)),
      plan(std::move(plan_p)) {}

  bool HasPlan() const { return plan != nullptr; }

  const std::vector<LikeSegment>& Segments() const { return segments; }

  bool AnchoredStart() const { return !has_start_percentage; }

  bool AnchoredEnd() const { return !has_end_percentage; }

  bool MatchPlan(const string_t& str) const {
    return plan->Match(absl::string_view(str.GetData(), str.GetSize()));
  }

  template<bool IGNORE_CASE = false>
  bool Match(const string_t& str) const {
    return Match<IGNORE_CASE>(const_uchar_ptr_cast(str.GetData()),
                              str.GetSize());
  }

  template<bool IGNORE_CASE = false>
  bool Match(const_data_ptr_t str_data, idx_t str_len) const {
    if (segments.empty()) {
      return has_start_percentage || has_end_percentage || str_len == 0;
    }
    idx_t segment_idx = 0;
    idx_t end_idx = segments.size() - 1;
    if (!has_start_percentage) {
      auto& segment = segments[0];
      if (str_len < segment.pattern.size()) {
        return false;
      }
      if (!segment.At<IGNORE_CASE>(str_data)) {
        return false;
      }
      str_data += segment.pattern.size();
      str_len -= segment.pattern.size();
      segment_idx++;
      if (segments.size() == 1) {
        return has_end_percentage || str_len == 0;
      }
    }
    for (; segment_idx < end_idx; segment_idx++) {
      auto& segment = segments[segment_idx];
      idx_t next_offset = segment.Find<IGNORE_CASE>(str_data, str_len);
      if (next_offset == DConstants::INVALID_INDEX) {
        return false;
      }
      idx_t offset = next_offset + segment.pattern.size();
      str_data += offset;
      str_len -= offset;
    }
    auto& segment = segments.back();
    if (!has_end_percentage) {
      if (str_len < segment.pattern.size()) {
        return false;
      }
      return segment.At<IGNORE_CASE>(str_data + str_len -
                                     segment.pattern.size());
    }
    return segment.Find<IGNORE_CASE>(str_data, str_len) !=
           DConstants::INVALID_INDEX;
  }

  static std::unique_ptr<LikeMatcher> CreateLikeMatcher(
    std::string like_pattern, bool has_escape = true, char escape = '\\') {
    return Create(std::move(like_pattern), has_escape, escape, true);
  }

  static std::unique_ptr<LikeMatcher> CreateLiteralMatcher(
    std::string like_pattern, bool has_escape, char escape) {
    return Create(std::move(like_pattern), has_escape, escape, false);
  }

  static std::shared_ptr<LikeMatcher> CreateSegments(
    std::span<const std::string> literals, bool anchored_start,
    bool anchored_end) {
    std::vector<LikeSegment> segments;
    for (auto& literal : literals) {
      if (!literal.empty()) {
        segments.emplace_back(literal);
      }
    }
    return std::make_shared<LikeMatcher>(std::string(), false, '\0',
                                         std::move(segments), !anchored_start,
                                         !anchored_end, nullptr);
  }

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<LikeMatcher>(like_pattern, has_escape, escape,
                                         segments, has_start_percentage,
                                         has_end_percentage, plan);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<LikeMatcher>(other_p);
    return like_pattern == other.like_pattern &&
           has_escape == other.has_escape && escape == other.escape;
  }

 private:
  static std::unique_ptr<LikeMatcher> Create(std::string like_pattern,
                                             bool has_escape, char escape,
                                             bool single_characters) {
    std::vector<LikeSegment> segments;
    std::string literal;
    bool has_start_percentage = false;
    bool has_end_percentage = false;
    for (idx_t i = 0; i < like_pattern.size(); i++) {
      auto ch = like_pattern[i];
      if (has_escape && ch == escape) {
        if (i + 1 == like_pattern.size()) {
          return nullptr;
        }
        literal += like_pattern[++i];
        continue;
      }
      if (ch == '_') {
        if (!single_characters) {
          return nullptr;
        }
        std::shared_ptr<const re2::SegmentPlan> plan(
          re2::SegmentPlan::MakeLike(like_pattern, has_escape, escape, true));
        if (!plan) {
          return nullptr;
        }
        return std::make_unique<LikeMatcher>(
          std::move(like_pattern), has_escape, escape,
          std::vector<LikeSegment>(), false, false, std::move(plan));
      }
      if (ch != '%') {
        literal += ch;
        continue;
      }
      if (!literal.empty()) {
        segments.emplace_back(std::move(literal));
        literal.clear();
      }
      if (i == 0) {
        has_start_percentage = true;
      }
      if (i + 1 == like_pattern.size()) {
        has_end_percentage = true;
      }
    }
    if (!literal.empty()) {
      segments.emplace_back(std::move(literal));
    }
    return std::make_unique<LikeMatcher>(
      std::move(like_pattern), has_escape, escape, std::move(segments),
      has_start_percentage, has_end_percentage, nullptr);
  }

  std::string like_pattern;
  bool has_escape;
  char escape;
  bool has_start_percentage;
  bool has_end_percentage;
  std::vector<LikeSegment> segments;
  std::shared_ptr<const re2::SegmentPlan> plan;
};

}  // namespace duckdb
