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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstring>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <string>
#include <string_view>

#include "guarded_memory.hpp"
#include "tests_shared.hpp"

namespace {

constexpr uint32_t kInlined = duckdb::string_t::INLINE_LENGTH;
constexpr uint32_t kMaxSize = 2 * kInlined + 1;
constexpr std::string_view kText = "abcdefghijklmnopqrstuvwxyz";

void ExpectHolds(const duckdb::string_t& value, std::string_view want) {
  ASSERT_EQ(want.size(), value.GetSize());
  ASSERT_EQ(want, value.AsView());
  ASSERT_EQ(want.size() <= kInlined, value.IsInlined());
  ASSERT_EQ(want.substr(0, duckdb::string_t::PREFIX_LENGTH),
            std::string_view(
              value.GetPrefix(),
              std::min<size_t>(want.size(), duckdb::string_t::PREFIX_LENGTH)));
  if (value.IsInlined()) {
    char padded[kInlined]{};
    std::memcpy(padded, want.data(), want.size());
    ASSERT_EQ(0, std::memcmp(padded, value.GetData(), kInlined));
  }
}

}  // namespace

TEST(string_type_test, reads_nothing_past_its_bytes) {
  tests::GuardedMemory memory{kMaxSize};
  for (uint32_t size = 0; size <= kMaxSize; ++size) {
    auto* last = memory.Last<char>(size);
    std::memcpy(last, kText.data(), size);
    ExpectHolds(duckdb::string_t{last, size}, kText.substr(0, size));

    auto* first = memory.First<char>();
    std::memcpy(first, kText.data(), size);
    ExpectHolds(duckdb::string_t{first, size}, kText.substr(0, size));
    ASSERT_FALSE(HasFatalFailure()) << size;
  }
}

TEST(string_type_test, arena_strings_survive_source_changes) {
  duckdb::StringHeap heap;
  for (uint32_t size = 0; size <= kMaxSize; ++size) {
    const auto text = kText.substr(0, size);
    std::string source{text};
    const auto value = heap.AddBlob(source.data(), source.size());
    absl::c_fill(source, 'x');
    ExpectHolds(value, text);
    ASSERT_FALSE(HasFatalFailure()) << size;
  }
}

TEST(string_type_test, vector_writers_copy_blobs) {
  constexpr auto kCount = kMaxSize + 1;
  duckdb::Vector output{duckdb::LogicalType::BLOB, 2 * kCount};
  duckdb::VectorWriter<duckdb::string_t> writer{output, kCount, 0};
  duckdb::VectorScatterWriter<duckdb::string_t> scatter{output};
  std::string source{kText};
  source[1] = '\0';
  const auto expected = source;
  for (uint32_t size = 0; size < kCount; ++size) {
    const duckdb::string_t value{source.data(), size};
    writer.WriteValue(value);
    scatter[2 * kCount - 1 - size] = value;
  }
  absl::c_fill(source, 'x');
  const auto* values = duckdb::FlatVector::GetData<duckdb::string_t>(output);
  for (uint32_t size = 0; size < kCount; ++size) {
    const auto text = std::string_view{expected}.substr(0, size);
    ExpectHolds(values[size], text);
    ExpectHolds(values[2 * kCount - 1 - size], text);
    ASSERT_FALSE(HasFatalFailure()) << size;
  }
}

TEST(string_type_test, finalize_clears_what_a_writer_left) {
  for (uint32_t size = 0; size <= kInlined; ++size) {
    duckdb::string_t value{size};
    std::memset(value.GetDataWriteable(), '\xAA', kInlined);
    std::memcpy(value.GetDataWriteable(), kText.data(), size);
    value.Finalize();
    ExpectHolds(value, kText.substr(0, size));
    ASSERT_FALSE(HasFatalFailure()) << size;
  }
}

TEST(string_type_test, finalize_copies_the_prefix_of_long_strings) {
  std::string text(kMaxSize, 'x');
  duckdb::string_t value{text.data(), kMaxSize};
  std::memcpy(value.GetDataWriteable(), kText.data(), kMaxSize);
  value.Finalize();
  ExpectHolds(value, kText.substr(0, kMaxSize));
}

TEST(string_type_test, shrinks_to_what_was_written) {
  for (uint32_t allocated = 0; allocated <= kMaxSize; ++allocated) {
    for (uint32_t size = 0; size <= allocated; ++size) {
      std::string buffer(kMaxSize, '\xAA');
      auto value = allocated <= kInlined
                     ? duckdb::string_t{allocated}
                     : duckdb::string_t{buffer.data(), allocated};
      std::memset(value.GetDataWriteable(), '\xAA', allocated);
      std::memcpy(value.GetDataWriteable(), kText.data(), size);
      value.SetSizeAndFinalize(size, allocated);
      ExpectHolds(value, kText.substr(0, size));
      ASSERT_FALSE(HasFatalFailure()) << allocated << " " << size;
    }
  }
}

TEST(string_type_test, hashes_like_its_bytes) {
  for (uint32_t size = 0; size <= kMaxSize; ++size) {
    const auto text = kText.substr(0, size);
    ASSERT_EQ(duckdb::Hash(text.data(), text.size()),
              duckdb::Hash(duckdb::string_t{text}))
      << size;
  }
}
