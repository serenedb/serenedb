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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <iresearch/adbc/adbc_driver.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <string>
#include <string_view>

namespace duckdb {
namespace {

std::string Fixture(std::string_view file) {
  return (std::filesystem::read_symlink("/proc/self/exe").parent_path() / file)
    .string();
}

class AdbcDriverTest : public testing::Test {
 protected:
  std::unique_ptr<QueryResult> Query(std::string_view driver,
                                     std::string_view query,
                                     std::string_view uri = {},
                                     std::string_view extra = {}) {
    return _conn->Query(absl::StrCat(
      "SELECT count(*), min(id), max(id) FROM read_adbc('", uri, "', '", query,
      "', driver := '", Fixture(driver), "'", extra, ")"));
  }

  decltype(irs::Runtime::Get().CreateConnection()) _conn =
    irs::Runtime::Get().CreateConnection();
};

TEST_F(AdbcDriverTest, QueryReadsTheStreamOfAnAdbc100Driver) {
  auto result = Query("libadbc_driver_sdbtest.so", "5000", {},
                      ", options := MAP {'offset': '10'}");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  auto chunk = result->Fetch();
  ASSERT_TRUE(chunk);
  EXPECT_EQ(chunk->GetValue(0, 0).GetValue<int64_t>(), 5000);
  EXPECT_EQ(chunk->GetValue(1, 0).GetValue<int64_t>(), 10);
  EXPECT_EQ(chunk->GetValue(2, 0).GetValue<int64_t>(), 5009);
  auto loaded = _conn->Query(
    "SELECT version FROM sdb_loaded_drivers() "
    "WHERE driver_name = 'adbc_sdbtest'");
  ASSERT_FALSE(loaded->HasError()) << loaded->GetError();
  chunk = loaded->Fetch();
  ASSERT_TRUE(chunk);
  EXPECT_EQ(chunk->GetValue(0, 0).ToString(), "ADBC 1.0.0");
}

TEST_F(AdbcDriverTest, DriverErrorsNameTheStep) {
  auto result = Query("libadbc_driver_sdbtest.so", "all of them");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "the ADBC driver could not prepare the query: the test driver takes a "
    "row count as its query"))
    << result->GetError();
  result = Query("libadbc_driver_sdbtest.so", "1", "somewhere");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "the ADBC driver could not set the option uri: the test driver takes "
    "only a numeric offset"))
    << result->GetError();
}

TEST_F(AdbcDriverTest, RejectsALibraryThatIsNoAdbcDriver) {
  auto result = Query("libsdb_test_driver_v1.so", "1");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "it exports neither AdbcSdbTestDriverV1Init nor AdbcDriverInit, so it "
    "is not an ADBC driver"))
    << result->GetError();
}

TEST_F(AdbcDriverTest, UriSchemeNamesTheDriver) {
  const auto directory =
    std::filesystem::read_symlink("/proc/self/exe").parent_path().string();
  ASSERT_EQ(setenv("ADBC_DRIVER_PATH", directory.c_str(), 1), 0);
  const absl::Cleanup unset = [] { unsetenv("ADBC_DRIVER_PATH"); };
  auto result =
    _conn->Query("SELECT count(*) FROM read_adbc('sdbtest:7', '3')");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(),
    "the ADBC driver could not set the option uri: the test driver takes "
    "only a numeric offset"))
    << result->GetError();
  result = _conn->Query(
    "SELECT count(*), min(id) FROM read_adbc('', '3', driver := 'sdbtest', "
    "options := MAP {'offset': '7'})");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  auto chunk = result->Fetch();
  ASSERT_TRUE(chunk);
  EXPECT_EQ(chunk->GetValue(0, 0).GetValue<int64_t>(), 3);
  EXPECT_EQ(chunk->GetValue(1, 0).GetValue<int64_t>(), 7);
}

TEST_F(AdbcDriverTest, NamedEntrypointIsTheOnlyOneTried) {
  auto result = Query("libadbc_driver_sdbtest.so", "1", {},
                      ", entrypoint := 'NoSuchEntryPoint'");
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(absl::StrContains(
    result->GetError(), "it does not export the entry point NoSuchEntryPoint"))
    << result->GetError();
}

TEST_F(AdbcDriverTest, EntrypointFollowsTheLibraryName) {
  EXPECT_EQ(AdbcEntrypoint("libadbc_driver_sqlite.so"), "AdbcDriverSqliteInit");
  EXPECT_EQ(AdbcEntrypoint("/opt/adbc/libadbc_driver_sqlite.so.2.0.0"),
            "AdbcDriverSqliteInit");
  EXPECT_EQ(AdbcEntrypoint("adbc_driver_flightsql.dylib"),
            "AdbcDriverFlightsqlInit");
  EXPECT_EQ(AdbcEntrypoint("libproprietary_driver.so"),
            "AdbcProprietaryDriverInit");
  EXPECT_EQ(AdbcEntrypoint("libduckdb.so"), "AdbcDuckdbInit");
}

}  // namespace
}  // namespace duckdb
