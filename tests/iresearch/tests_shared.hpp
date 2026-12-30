////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <gtest/gtest.h>

#include <atomic>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/string.hpp"

#define TESTS_STRINGIFY(x) #x
#define TESTS_TO_STRING(x) TESTS_STRINGIFY(x)
#define SOURCE_LOCATION (__FILE__ ":" TESTS_TO_STRING(__LINE__))

namespace irs {

template<typename Char>
inline constexpr Char kEmptyChar{};

template<typename Char>
constexpr basic_string_view<Char> kEmptyStringView{&kEmptyChar<Char>, 0};

}  // namespace irs

#define ASSERT_SQL_ERROR(statement, code)                                  \
  do {                                                                     \
    try {                                                                  \
      statement;                                                           \
    } catch (const irs::SqlException& sql_error) {                         \
      ASSERT_EQ(sql_error.error().errcode, (code)) << sql_error.message(); \
      break;                                                               \
    }                                                                      \
    FAIL() << "expected irs::SqlException from " #statement;               \
  } while (false)

class TestEnv {
 public:
  static const std::string kTestResults;

  static int Run(int argc, char* argv[], const char* command,
                 std::string resources, bool (*mine)(std::string_view file));
  static const std::filesystem::path& exec_path() { return gExecPath; }
  static const std::filesystem::path& exec_dir() { return gExecDir; }
  static const std::filesystem::path& exec_file() { return gExecFile; }
  static const std::filesystem::path& resource_dir() { return gResourceDir; }
  static const std::filesystem::path& test_results_dir() { return gResDir; }

  // returns path to resource with the specified name
  static std::filesystem::path resource(const std::string& name);
  static std::string MemoryRoot();

  static bool ArmFaultPoint(std::string_view name) {
#ifdef SDB_FAULT_INJECTION
    return duckdb::FaultPoints::Arm(name);
#else
    return false;
#endif
  }
  static void ClearFaultPoints() noexcept {
#ifdef SDB_FAULT_INJECTION
    duckdb::FaultPoints::Clear();
#endif
  }

  static uint32_t iteration();

 private:
  static int initialize(int argc, char* argv[],
                        bool (*mine)(std::string_view file));
  static bool make_directories();
  static void parse_command_line();
  static bool prepare();

  static int gArgc;
  static char** gArgv;
  static std::string gArgvIresOutput;      // argv_ for ires_output
  static std::string gTestName;            // name of the current test //
  static std::filesystem::path gExecPath;  // path where executable resides
  static std::filesystem::path gExecDir;   // directory where executable resides
  static std::filesystem::path gExecFile;  // executable file name
  // output directory, default: exec_dir_
  static std::filesystem::path gOutDir;

  // TODO: set path from CMAKE!!!
  static std::filesystem::path gResourceDir;  // resource directory

  static std::filesystem::path
    gResDir;  // output_dir_/test_name_YYYY_mm_dd_HH_mm_ss_XXXXXX
  static std::filesystem::path gResPath;  // res_dir_/test_detail.xml
};

class TestBase : public TestEnv, public ::testing::Test {
 public:
  const std::filesystem::path& test_dir() const { return _test_dir; }

 protected:
  TestBase();
  ~TestBase() override;
  void SetUp() override;
  void TearDown() override;

 private:
  const uint64_t _memory_limit;
  std::filesystem::path _test_dir;  // res_dir_/<test-name>
};

namespace tests {

int RunUnitTests(int argc, char* argv[]);
int RunLoadTests(int argc, char* argv[]);

}  // namespace tests

template<typename T>
class TestParamBase : public TestBase,
                      public ::testing::WithParamInterface<T> {};
