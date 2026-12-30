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

#include <absl/strings/str_format.h>
#include <gtest/gtest.h>

#include <random>
#include <string>

#include "iresearch/types/blob.hpp"
#include "iresearch/types/string_type.hpp"

namespace {

using duckdb::Blob;

std::string Reference(const std::string& bytes) {
  std::string text;
  for (const char c : bytes) {
    const auto byte = static_cast<uint8_t>(c);
    if (byte >= 32 && byte <= 126 && byte != '\\' && byte != '\'' &&
        byte != '"') {
      text += c;
    } else {
      absl::StrAppendFormat(&text, "\\x%02X", byte);
    }
  }
  return text;
}

void ExpectText(const std::string& bytes) {
  const duckdb::string_t blob{bytes};
  const auto expected = Reference(bytes);
  EXPECT_EQ(Blob::GetStringSize(blob), expected.size());
  EXPECT_EQ(Blob::ToString(blob), expected);
}

TEST(blob_test, text_escapes_what_is_not_printable) {
  ExpectText("");
  ExpectText("abc");
  ExpectText("a'b\"c\\");
  std::string every;
  for (int byte = 0; byte < 256; ++byte) {
    ExpectText(std::string(1, static_cast<char>(byte)));
    every += static_cast<char>(byte);
  }
  ExpectText(every);
}

TEST(blob_test, text_of_every_length) {
  std::mt19937 random{7};
  for (size_t size = 0; size < 300; ++size) {
    std::string bytes(size, ' ');
    for (auto& byte : bytes) {
      byte = static_cast<char>(random() % 3 == 0 ? random() : 'a');
    }
    ExpectText(bytes);
  }
}

}  // namespace
