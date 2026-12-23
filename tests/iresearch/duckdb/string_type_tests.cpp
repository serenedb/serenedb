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
#include <iresearch/common/exception.hpp>
#include <iresearch/common/json_document.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/storage/arena_allocator.hpp>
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
    const auto from_string = heap.AddString(source);
    const auto from_c_string = heap.AddString(source.c_str());
    const auto from_value = heap.CopyString(duckdb::string_t{source});
    absl::c_fill(source, 'x');
    ExpectHolds(value, text);
    ExpectHolds(from_string, text);
    ExpectHolds(from_c_string, text);
    ExpectHolds(from_value, text);
    ASSERT_FALSE(HasFatalFailure()) << size;
  }
}

TEST(string_type_test, inline_values_need_no_vector_heap) {
  duckdb::Vector output{duckdb::LogicalType::VARCHAR, nullptr, 0};
  const auto text = kText.substr(0, kInlined);
  const duckdb::string_t value{text};
  ExpectHolds(duckdb::StringVector::AddString(output, text), text);
  ExpectHolds(duckdb::StringVector::CopyString(output, value), text);
  ExpectHolds(
    duckdb::StringVector::AddStringOrBlob(output, text.data(), text.size()),
    text);
  EXPECT_FALSE(output.Buffer().GetAuxiliaryData());
  ExpectHolds(duckdb::StringVector::CopyString(output, duckdb::string_t{kText}),
              kText);
  EXPECT_TRUE(output.Buffer().GetAuxiliaryData());
}

TEST(string_type_test, empty_strings_reserve_only_long_values) {
  duckdb::Vector output{duckdb::LogicalType::VARCHAR, 1};
  for (const auto size : {kInlined, kInlined + 1}) {
    auto value = duckdb::StringVector::EmptyString(output, size);
    std::memcpy(value.GetDataWriteable(), kText.data(), size);
    value.Finalize();
    ExpectHolds(value, kText.substr(0, size));
    EXPECT_EQ(bool(output.Buffer().GetAuxiliaryData()), size > kInlined);
  }
  duckdb::StringHeap heap;
  ExpectHolds(heap.EmptyString(0), kText.substr(0, 0));
  EXPECT_THROW(heap.EmptyString(duckdb::string_t::MAX_STRING_SIZE + 1),
               duckdb::ObjectSizeException);
}

TEST(string_type_test, vector_copies_binary_data) {
  duckdb::Vector output{duckdb::LogicalType::BLOB, 1};
  std::string source{kText};
  source[0] = '\xff';
  source[1] = '\0';
  const auto expected = source;
  const auto bytes = duckdb::StringVector::AddStringOrBlob(output, source);
  const auto copy =
    duckdb::StringVector::CopyBlob(output, duckdb::string_t{source});
  absl::c_fill(source, 'x');
  ExpectHolds(bytes, expected);
  ExpectHolds(copy, expected);
}

TEST(string_type_test, rejects_non_string_buffers) {
  duckdb::Vector numbers{duckdb::LogicalType::INTEGER, 1};
  EXPECT_THROW(duckdb::StringVector::AddStringOrBlob(numbers, "x"),
               duckdb::InternalException);
  duckdb::Vector strings{duckdb::LogicalType::VARCHAR, 2};
  duckdb::FlatVector::SetSize(strings, 2);
  duckdb::sel_t rows[] = {1, 0};
  duckdb::Vector slice{strings, duckdb::SelectionVector{rows, 2}, 2};
  EXPECT_THROW(duckdb::StringVector::CopyBlob(slice, duckdb::string_t{"x"}),
               duckdb::InternalException);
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

TEST(string_type_test, vector_copies_contiguous_and_selected_strings) {
  duckdb::Vector input{duckdb::LogicalType::VARCHAR, 4};
  duckdb::FlatVector::SetSize(input, 4);
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(input);
  data[0] = duckdb::StringVector::AddString(input, "first");
  data[1] = duckdb::StringVector::AddString(input, kText.substr(0, kInlined));
  duckdb::FlatVector::SetNull(input, 2, true);
  data[3] = duckdb::StringVector::AddString(input, std::string{kText});

  duckdb::Vector output{duckdb::LogicalType::VARCHAR, 6};
  duckdb::FlatVector::SetSize(output, 6);
  output.Copy(input, duckdb::SelectionVector{}, 4, 1, 0, 3);
  duckdb::sel_t rows[] = {1, 3, 0, 2};
  output.Copy(input, duckdb::SelectionVector{rows, 4}, 4, 1, 3, 3);
  data[3].GetDataWriteable()[kInlined] = 'x';

  const auto* values = duckdb::FlatVector::GetData<duckdb::string_t>(output);
  ExpectHolds(values[0], kText.substr(0, kInlined));
  EXPECT_TRUE(duckdb::FlatVector::IsNull(output, 1));
  ExpectHolds(values[2], kText);
  ExpectHolds(values[3], kText);
  ExpectHolds(values[4], "first");
  EXPECT_TRUE(duckdb::FlatVector::IsNull(output, 5));
}

TEST(string_type_test, json_text_only_copies_long_owned_strings) {
  duckdb::JSONTreeParser parser;
  duckdb::JSONPathTree paths;
  ASSERT_TRUE(paths.Add({duckdb::JSONPathStep::Key("a")}, 0));
  ASSERT_TRUE(paths.Add({duckdb::JSONPathStep::Key("b")}, 1));
  constexpr std::string_view kJson =
    R"({"a":"abcdefghijkl","b":"abcdefghijklm"})";
  for (bool borrow : {false, true}) {
    duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
    duckdb::JSONPathMatches<duckdb::string_t> matches;
    matches.arena = &arena;
    matches.borrowed = borrow;
    duckdb::JSONParseError error;
    ASSERT_TRUE(parser.MatchPaths<duckdb::JSONPathOutput::TEXT>(
      kJson.data(), kJson.size(), paths, matches, error))
      << error.message;
    ExpectHolds(matches.values[0], kText.substr(0, kInlined));
    ExpectHolds(matches.values[1], kText.substr(0, kInlined + 1));
    EXPECT_EQ(arena.SizeInBytes(), borrow ? 0 : kInlined + 1);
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
