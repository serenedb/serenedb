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

#include "tests/gtest_command.hpp"

#include <absl/container/btree_set.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <iostream>
#include <string>

namespace sdb::test {

std::vector<char*> CommandArgv(int argc, char** argv, const char* command) {
  std::vector<char*> args{argv[0], const_cast<char*>(command)};
  args.insert(args.end(), argv + 1, argv + argc);
  args.push_back(nullptr);
  return args;
}

int RunGoogleTests(int& argc, char** argv,
                   bool (*mine)(std::string_view file)) {
  ::testing::InitGoogleTest(&argc, argv);
  const auto& unit = *::testing::UnitTest::GetInstance();
  absl::btree_set<std::string> others;
  for (int i = 0; i < unit.total_test_suite_count(); ++i) {
    const auto& suite = *unit.GetTestSuite(i);
    bool own = false;
    bool other = false;
    for (int j = 0; j < suite.total_test_count(); ++j) {
      (mine(suite.GetTestInfo(j)->file()) ? own : other) = true;
    }
    if (own && other) {
      std::cerr << "test suite " << suite.name()
                << " has tests in more than one serenedb test command: "
                   "give it a name of its own\n";
      return EXIT_FAILURE;
    }
    if (other) {
      others.emplace(suite.name());
    }
  }
  if (others.empty()) {
    return RUN_ALL_TESTS();
  }
  std::string filter = GTEST_FLAG_GET(filter);
  const auto dash = filter.find('-');
  std::string positive = filter.substr(0, dash);
  std::string negative =
    dash == std::string::npos ? std::string{} : filter.substr(dash + 1);
  for (const auto& name : others) {
    absl::StrAppend(&negative, negative.empty() ? "" : ":", name, ".*");
  }
  GTEST_FLAG_SET(
    filter, absl::StrCat(positive.empty() ? "*" : positive, "-", negative));
  return RUN_ALL_TESTS();
}

}  // namespace sdb::test
