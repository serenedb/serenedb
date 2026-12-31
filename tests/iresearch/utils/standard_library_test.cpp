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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstddef>
#include <iterator>
#include <ranges>
#include <sstream>
#include <string>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace {

template<typename Insert>
void InsertsAtThePosition(Insert insert) {
  for (size_t size = 0; size <= 8; ++size) {
    for (size_t position = 0; position <= size; ++position) {
      for (size_t count = 0; count <= 8; ++count) {
        std::vector<std::string> before;
        for (size_t i = 0; i < size; ++i) {
          before.push_back(absl::StrCat("old ", i));
        }
        std::vector<std::string> expected;
        for (size_t i = 0; i < size + count; ++i) {
          const bool added = i >= position && i < position + count;
          expected.push_back(
            added ? "new" : absl::StrCat("old ", i < position ? i : i - count));
        }
        for (const size_t spare : {size_t{0}, count, count + size}) {
          auto values = before;
          values.reserve(size + spare);
          insert(values, values.begin() + position, count);
          EXPECT_EQ(values, expected)
            << absl::StrJoin({size, position, count, spare}, " ");
        }
      }
    }
  }
}

TEST(StandardLibraryTest, VectorInsertsCopiesAtThePosition) {
  InsertsAtThePosition([](auto& values, auto position, size_t count) {
    values.insert(position, count, "new");
  });
}

TEST(StandardLibraryTest, VectorInsertsASinglePassRangeAtThePosition) {
  InsertsAtThePosition([](auto& values, auto position, size_t count) {
    std::istringstream words{"new new new new new new new new"};
    values.insert_range(
      position, std::views::counted(std::istream_iterator<std::string>{words},
                                    static_cast<std::ptrdiff_t>(count)));
  });
}

}  // namespace
