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

#include <random>
#include <string>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "server/function/aggregate/arena_value.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(arena_value_test, a_string_takes_the_buffer_of_the_one_before) {
  duckdb::ArenaAllocator arena(duckdb::Allocator::DefaultAllocator());
  duckdb::ArenaValue<duckdb::string_t> kept{};
  const auto check = [&](const std::string& text) {
    kept.Assign(arena, duckdb::string_t(text));
    ASSERT_EQ(text, kept.value.AsView());
  };
  std::mt19937_64 rng{5};
  check(std::string(1000, 'x'));
  const auto size = arena.SizeInBytes();
  for (int i = 0; i != 1000; ++i) {
    ASSERT_NO_FATAL_FAILURE(
      check(std::string(rng() % 1001, static_cast<char>('a' + i % 26))));
  }
  ASSERT_EQ(size, arena.SizeInBytes());
  ASSERT_NO_FATAL_FAILURE(check(std::string(5000, 'y')));
  ASSERT_LT(size, arena.SizeInBytes());
}

}  // namespace
