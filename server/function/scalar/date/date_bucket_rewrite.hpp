////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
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

#pragma once

#include <string_view>

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class ClientContext;

struct DateBucketSpec {
  bool calendar = false;
  int64_t width = 1;
  int64_t anchor = 0;

  bool TryBucket(int64_t micros, int64_t& result) const;
};

class DelegatingBucketRewrite : public BucketRewrite {
 public:
  explicit DelegatingBucketRewrite(std::unique_ptr<BucketRewrite> inner_p)
    : inner(std::move(inner_p)) {}

  std::unique_ptr<Expression> UnbucketCore(
    std::unique_ptr<Expression> bucket) const override {
    return inner->UnbucketCore(std::move(bucket));
  }
  BucketGrid Grid() const override { return inner->Grid(); }
  bool Contains(const BucketGrid& finer) const override {
    return inner->Contains(finer);
  }
  std::unique_ptr<BucketRewrite> TryTimeOfDay(
    ClientContext& context, Expression& input) const override {
    return inner->TryTimeOfDay(context, input);
  }
  bool TryBucketRange(const BaseStatistics& input_stats, int64_t& min_bucket,
                      int64_t& max_bucket) override {
    return inner->TryBucketRange(input_stats, min_bucket, max_bucket);
  }
  std::unique_ptr<Expression> Bucket(
    std::unique_ptr<Expression> input) const override {
    return inner->Bucket(std::move(input));
  }

 protected:
  std::unique_ptr<BucketRewrite> inner;
};

class DateBucketRewrite : public BucketRewrite {
 public:
  DateBucketRewrite(ClientContext& context_p, DateBucketSpec spec_p,
                    idx_t input_index_p, LogicalType input_type_p,
                    LogicalType result_type_p, bool anno_domini_only_p)
    : context(context_p),
      spec(spec_p),
      input_index(input_index_p),
      input_type(std::move(input_type_p)),
      result_type(std::move(result_type_p)),
      anno_domini_only(anno_domini_only_p) {}

  idx_t InputIndex() const override { return input_index; }
  int64_t GranularityMicros() const override;
  BucketGrid Grid() const override;
  bool Contains(const BucketGrid& finer) const override;
  bool TryBucketRange(const BaseStatistics& input_stats, int64_t& min_bucket,
                      int64_t& max_bucket) override;
  std::unique_ptr<Expression> Bucket(
    std::unique_ptr<Expression> input) const override;
  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override;
  std::unique_ptr<BucketRewrite> TryTimeOfDay(ClientContext& context,
                                              Expression& input) const override;
  void RequireYearSpanBelow(int64_t years) { max_year_span = years; }

 private:
  ClientContext& context;
  DateBucketSpec spec;
  idx_t input_index;
  LogicalType input_type;
  LogicalType result_type;
  bool anno_domini_only;
  int64_t max_year_span = 0;
};

class FunctionBucketRewrite : public DelegatingBucketRewrite {
 public:
  FunctionBucketRewrite(std::unique_ptr<BucketRewrite> inner,
                        const BoundFunctionExpression& expr, idx_t input_index);

  idx_t InputIndex() const override { return input_index; }
  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override;

 private:
  BoundScalarFunction function;
  std::vector<std::unique_ptr<Expression>> arguments;
  std::unique_ptr<FunctionData> bind_info;
  idx_t input_index;
};

class TimeOfDayBucketRewrite : public BucketRewrite {
 public:
  TimeOfDayBucketRewrite(ClientContext& context_p,
                         ScalarFunction bucket_function_p,
                         std::unique_ptr<FunctionData> bind_info_p,
                         idx_t input_index_p, int64_t width_p,
                         std::unique_ptr<Expression> shell_p,
                         std::unique_ptr<Expression> template_input_p,
                         optional_ptr<Expression> custom_input_p)
    : context(context_p),
      bucket_function(std::move(bucket_function_p)),
      bind_info(std::move(bind_info_p)),
      input_index(input_index_p),
      width(width_p),
      shell(std::move(shell_p)),
      template_input(std::move(template_input_p)),
      custom_input(custom_input_p) {}

  idx_t InputIndex() const override { return input_index; }
  optional_ptr<Expression> CustomInput() const override { return custom_input; }
  bool TryBucketRange(const BaseStatistics& input_stats, int64_t& min_bucket,
                      int64_t& max_bucket) override;
  std::unique_ptr<Expression> Bucket(
    std::unique_ptr<Expression> input) const override;
  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override;

 private:
  ClientContext& context;
  ScalarFunction bucket_function;
  std::unique_ptr<FunctionData> bind_info;
  idx_t input_index;
  int64_t width;
  std::unique_ptr<Expression> shell;
  std::unique_ptr<Expression> template_input;
  optional_ptr<Expression> custom_input;
};

std::unique_ptr<BucketRewrite> TimeOfDayRewrite(
  ClientContext& context, ScalarFunction bucket_function,
  std::unique_ptr<FunctionData> bind_info, idx_t input_index, int64_t width,
  const Value& format, optional_ptr<Expression> custom_input = nullptr);
bool TryGetTimeOfDayWidth(const std::string& format, int64_t& width);
bool TimeOfDayGrid(int64_t width, int64_t anchor);

class CyclicBucketRewrite : public BucketRewrite {
 public:
  CyclicBucketRewrite(ScalarFunction unbucket_function_p, int64_t min_bucket_p,
                      int64_t max_bucket_p)
    : unbucket_function(std::move(unbucket_function_p)),
      min_bucket(min_bucket_p),
      max_bucket(max_bucket_p) {}

  idx_t InputIndex() const override { return 0; }
  bool TryConstantRange(int64_t& min_bucket,
                        int64_t& max_bucket) const override;
  bool TryBucketRange(const BaseStatistics& input_stats, int64_t& min_bucket_p,
                      int64_t& max_bucket_p) override {
    return TryConstantRange(min_bucket_p, max_bucket_p);
  }
  std::unique_ptr<Expression> Unbucket(
    std::unique_ptr<Expression> bucket) const override;

 protected:
  ScalarFunction unbucket_function;
  int64_t min_bucket;
  int64_t max_bucket;
};

class LabelText {
 public:
  void AddConstant(std::string_view text) {
    _follows_free_number &= absl::c_all_of(text, absl::ascii_isdigit);
  }
  void AddName() { _follows_free_number = false; }
  void AddFreeNumber();

  bool ReadsOneWay() const { return _reads_one_way; }

 private:
  bool _follows_free_number = false;
  bool _reads_one_way = true;
};

struct DateCoordinates {
  enum class Level : uint8_t {
    NONE,
    MILLENNIUM,
    CENTURY,
    DECADE,
    YEAR,
    QUARTER,
    MONTH,
    WEEK,
    DAY,
    HOUR,
    MINUTE,
    SECOND,
  };

  Level finest = Level::NONE;
  bool year = false;
  bool iso_year = false;
  bool quarter = false;
  bool month = false;
  bool iso_week = false;
  bool day = false;
  bool day_of_year = false;
  bool weekday = false;
  bool hour24 = false;
  bool hour12 = false;
  bool am_pm = false;
  bool minute = false;
  bool second = false;
  bool two_digit_year = false;

  bool AddFormat(const std::string& format, LabelText& label);
  bool AddPart(DatePartSpecifier part);
  bool TryResolve(bool sub_day_constant, DatePartSpecifier& part) const;
  bool TimeOfDayOnly() const;

 private:
  void Raise(Level level) { finest = std::max(finest, level); }
};

std::unique_ptr<Expression> MakeBucketCall(
  const ScalarFunction& function,
  std::vector<std::unique_ptr<Expression>> arguments,
  std::unique_ptr<FunctionData> bind_info = nullptr);
std::unique_ptr<Expression> RebuildShell(ClientContext& context,
                                         const Expression& shell,
                                         const Expression& template_input,
                                         std::unique_ptr<Expression> value);
std::string_view DateTruncPartName(DatePartSpecifier part);
bool TryGetStrfTimeGranularity(const std::string& format, bool sub_day_constant,
                               DatePartSpecifier& part, bool& two_digit_year);

//! Buckets what a format shows: 'by_part' for a whole part of the date,
//! 'by_time' for a number of microseconds of the day
template<typename BY_PART, typename BY_TIME>
std::unique_ptr<BucketRewrite> RewriteFormat(
  const BoundFunctionExpression& expr, idx_t input_index,
  const std::string& format, bool sub_day_constant, BY_PART&& by_part,
  BY_TIME&& by_time) {
  DatePartSpecifier part;
  bool two_digit_year = false;
  if (TryGetStrfTimeGranularity(format, sub_day_constant, part,
                                two_digit_year)) {
    if (auto inner = by_part(part)) {
      if (two_digit_year) {
        inner->RequireYearSpanBelow(100);
      }
      return std::make_unique<FunctionBucketRewrite>(std::move(inner), expr,
                                                     input_index);
    }
  }
  int64_t width = 0;
  return TryGetTimeOfDayWidth(format, width) ? by_time(width) : nullptr;
}
bool TryGetMicrosRange(const BaseStatistics& stats, int64_t& min, int64_t& max,
                       bool& zoned);

std::unique_ptr<BucketRewrite> DateTruncBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> TimeBucketBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> StrfTimeBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> MonthNameBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> DayNameBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> LastDayBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> DateBinBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);

}  // namespace duckdb
