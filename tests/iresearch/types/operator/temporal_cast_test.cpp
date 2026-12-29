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

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <string>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/error/data.hpp"

namespace {

using namespace duckdb;  // NOLINT

template<typename DST, typename SRC>
std::string Cast(SRC input) {
  DST result;
  return TryCast::Operation(input, result)
           ? ConvertToString::Operation<DST>(result)
           : "fails";
}

template<typename DST>
std::string ErrorOf(const auto& input) {
  try {
    return ConvertToString::Operation<DST>(
      duckdb::Cast::Operation<std::decay_t<decltype(input)>, DST>(input));
  } catch (const std::exception& error) {
    return ErrorData{error}.RawMessage();
  }
}

template<typename DST>
std::string TextErrorOf(const char* text) {
  DST result;
  std::string error;
  CastParameters parameters{false, &error};
  return TryCastErrorMessage::Operation(string_t{text}, result, parameters)
           ? ConvertToString::Operation<DST>(result)
           : error;
}

constexpr int64_t kSecond = 1'000'000;
const timestamp_t kLeapDay{1'709'208'000 * kSecond + 1'500'000};
constexpr auto kLargest = std::numeric_limits<int64_t>::max();

TEST(TemporalCastTest, TimestampsToTheirParts) {
  EXPECT_EQ(Cast<date_t>(kLeapDay), "2024-02-29");
  EXPECT_EQ(Cast<dtime_t>(kLeapDay), "12:00:01.5");
  EXPECT_EQ(Cast<dtime_ns_t>(kLeapDay), "12:00:01.5");
  EXPECT_EQ(Cast<dtime_tz_t>(timestamp_tz_t{kLeapDay}), "12:00:01.5+00");
  EXPECT_EQ(Cast<date_t>(timestamp_t{-1}), "1969-12-31");
  EXPECT_EQ(Cast<dtime_t>(timestamp_t{-1}), "23:59:59.999999");
  EXPECT_EQ(Cast<date_t>(timestamp_sec_t{-86'400}), "1969-12-31");
}

TEST(TemporalCastTest, PrecisionIsRoundedAwayFromTheEpoch) {
  EXPECT_EQ(Cast<timestamp_sec_t>(timestamp_t{1'500'000}),
            "1970-01-01 00:00:02");
  EXPECT_EQ(Cast<timestamp_sec_t>(timestamp_t{-1'500'000}),
            "1969-12-31 23:59:58");
  EXPECT_EQ(Cast<dtime_t>(dtime_ns_t{1'499}), "00:00:00.000001");
  EXPECT_EQ(Cast<dtime_t>(dtime_ns_t{1'500}), "00:00:00.000002");
  EXPECT_EQ(Cast<timestamp_ns_t>(timestamp_ms_t{1}), "1970-01-01 00:00:00.001");
}

TEST(TemporalCastTest, InfinityStaysInfinityAndHasNoTimeOfDay) {
  EXPECT_EQ(Cast<date_t>(timestamp_t::infinity()), "infinity");
  EXPECT_EQ(Cast<date_t>(timestamp_sec_t::ninfinity()), "-infinity");
  EXPECT_EQ(Cast<timestamp_ns_t>(date_t::infinity()), "infinity");
  EXPECT_EQ(Cast<timestamp_ms_t>(timestamp_ns_t::ninfinity()), "-infinity");
  EXPECT_EQ(Cast<dtime_t>(timestamp_t::infinity()), "fails");
  EXPECT_EQ(ErrorOf<dtime_t>(timestamp_ms_t::infinity()),
            "Can't get TIME of infinite TIMESTAMP");
}

TEST(TemporalCastTest, WhatDoesNotFitFails) {
  EXPECT_EQ(ErrorOf<date_t>(timestamp_sec_t{kLargest / 2}),
            "Could not convert Timestamp to DATE.");
  EXPECT_EQ(ErrorOf<timestamp_ns_t>(timestamp_t{kLargest / 2}),
            "Could not convert Timestamp to higher precision.");
  EXPECT_EQ(ErrorOf<timestamp_sec_t>(timestamp_t{kLargest - 1}),
            "timestamp out of range");
  EXPECT_EQ(Cast<timestamp_t>(date_t{std::numeric_limits<int32_t>::max() - 1}),
            "fails");
}

TEST(TemporalCastTest, TextWithAnOffsetKeepsItsInstant) {
  EXPECT_EQ(ErrorOf<timestamp_tz_t>(string_t{"2024-02-29 12:00:00+02"}),
            "2024-02-29 10:00:00+00");
  EXPECT_EQ(ErrorOf<timestamp_tz_ns_t>(string_t{"2024-02-29 12:00:00+02"}),
            "2024-02-29 10:00:00+00");
}

TEST(TemporalCastTest, TextOutOfRangeIsNotAFormatError) {
  const std::string error =
    "timestamp field value out of range: \"2262-04-12\"";
  EXPECT_EQ(TextErrorOf<timestamp_tz_ns_t>("2262-04-12"), error);
  EXPECT_EQ(ErrorOf<timestamp_ns_t>(string_t{"2262-04-12"}), error);
  EXPECT_EQ(ErrorOf<date_t>(string_t{"2024-02-30"}),
            "date field value out of range: \"2024-02-30\"");
}

}  // namespace
