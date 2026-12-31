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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "tests/iresearch/formats/column/codecs/column_cases.hpp"
#include "tests/iresearch/formats/column/codecs/column_checks.hpp"
#include "tests/iresearch/formats/column/column_filter.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::codecs;
using irs::ColumnOutput;
using irs::ScanColumn;

struct Output {
  std::string name;
  ScanColumn column;
  uint32_t skip = 0;
  uint32_t take = 0;
};

Output Slice(uint32_t skip, uint32_t take) {
  return {absl::StrCat(take, " characters after ", skip),
          ScanColumn{ColumnOutput::Substring, skip, take}, skip, take};
}

std::vector<Output> Outputs(const LogicalType& type) {
  std::vector<Output> outputs{
    {"bytes", ScanColumn{ColumnOutput::ByteLength}},
    {"any bytes", ScanColumn{ColumnOutput::NonZeroLength}},
  };
  if (type.id() == duckdb::LogicalTypeId::VARCHAR) {
    outputs.push_back({"characters", ScanColumn{ColumnOutput::CharLength}});
    outputs.push_back(Slice(0, 5));
    outputs.push_back(Slice(0, 30));
    outputs.push_back(Slice(3, 7));
    outputs.push_back(Slice(90, 50));
    outputs.push_back(Slice(0, 5000));
  }
  return outputs;
}

bool StartsACharacter(char byte) noexcept {
  return (static_cast<uint8_t>(byte) & 0xC0) != 0x80;
}

Value Expected(const Value& text, const Output& output) {
  if (text.IsNull()) {
    return Value{output.column.Type(text.type())};
  }
  const std::string_view bytes = duckdb::StringValue::Get(text);
  switch (output.column.Output()) {
    case ColumnOutput::ByteLength:
      return Value::BIGINT(static_cast<int64_t>(bytes.size()));
    case ColumnOutput::NonZeroLength:
      return Value::BIGINT(bytes.empty() ? 0 : 1);
    case ColumnOutput::CharLength:
      return Value::BIGINT(
        std::count_if(bytes.begin(), bytes.end(), StartsACharacter));
    default:
      break;
  }
  std::string slice;
  uint64_t character = 0;
  for (size_t i = 0; i != bytes.size(); ++i) {
    character += StartsACharacter(bytes[i]) ? 1 : 0;
    if (character > output.skip &&
        character <= uint64_t{output.skip} + output.take) {
      slice.push_back(bytes[i]);
    }
  }
  return Value{std::move(slice)};
}

class TextOutputsTest : public TestBase {
 protected:
  static void CheckProjected(const ColumnUnderTest& c, const Output& output) {
    const auto filter = tests::Compared(
      duckdb::ExpressionType::COMPARE_GREATERTHAN, Value::BIGINT(0));
    const auto filter_state = filter.State();
    auto tested = c.column.InitScan(c.ctx);
    tested.column = ScanColumn{ColumnOutput::NonZeroLength};
    tested.projected = output.column;
    tested.st.filter_only = true;
    auto read = c.Open();
    for (uint64_t anchor = 0; anchor < c.Rows();
         anchor += STANDARD_VECTOR_SIZE) {
      const auto span =
        std::min<uint64_t>(c.Rows() - anchor, STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t offered = 0;
      for (duckdb::idx_t i = 0; i < span; i += 3) {
        sel.set_index(offered++, i);
      }
      duckdb::Vector scratch{LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      const auto kept = c.column.GatherFilter(tested, anchor, span, sel,
                                              offered, *filter_state,
                                              irs::NullCheckKind::None,
                                              scratch);
      if (kept == 0) {
        continue;
      }
      duckdb::Vector out{c.Type(), STANDARD_VECTOR_SIZE};
      c.column.GatherDense(read, anchor, sel, kept, span, out);
      for (duckdb::idx_t k = 0; k != kept; ++k) {
        ASSERT_NO_FATAL_FAILURE(
          ExpectRow(c, out, k, anchor + sel.get_index(k)));
      }
    }
  }

  static void Check(const Case& c) {
    if (c.type.InternalType() != duckdb::PhysicalType::VARCHAR) {
      return;
    }
    SCOPED_TRACE(c.name);
    const auto texts = ExpectedRows(c);
    for (const auto& output : Outputs(c.type)) {
      SCOPED_TRACE(output.name);
      std::vector<Value> rows;
      rows.reserve(texts.size());
      for (const auto& text : texts) {
        rows.push_back(Expected(text, output));
      }
      for (const auto compression : kCompressions) {
        SCOPED_TRACE(magic_enum::enum_name(compression));
        tests::IndexDir dir{TestEnv::MemoryRoot()};
        ASSERT_NO_FATAL_FAILURE(WriteCase(dir, c, texts, compression));
        irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
        const auto* col = r.Column(kField);
        ASSERT_NE(nullptr, col);
        const ColumnUnderTest derived{r,    r.Ctx(),   *col,
                                      rows, c.rg_size, output.column};
        ASSERT_NO_FATAL_FAILURE(CheckEveryRead(derived));
        ASSERT_NO_FATAL_FAILURE(CheckProjected(derived, output));
      }
    }
  }
};

TEST_F(TextOutputsTest, PointReadsAnswerLengthsOfTexts) {
  const Case c{"addresses", LogicalType::VARCHAR, All, [](uint64_t g) {
                 return Value{absl::StrCat("https://example.org/", Mix(g))};
               }};
  const auto texts = ExpectedRows(c);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  ASSERT_NO_FATAL_FAILURE(
    WriteCase(dir, c, texts, irs::Compression::Default));
  irs::SegmentReader r = tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(nullptr, col);
  for (const auto& output : Outputs(c.type)) {
    SCOPED_TRACE(output.name);
    irs::ColumnReader::PointReader points{r, *col, false, output.column};
    duckdb::Vector out{output.column.Type(c.type), 1};
    for (const uint64_t row : {uint64_t{7}, c.rows - 1}) {
      ASSERT_TRUE(points.FetchRow(row, out, 0));
      EXPECT_EQ(Expected(texts[row], output), out.GetValue(0)) << row;
    }
  }
}

TEST_F(TextOutputsTest, LengthsAndSlicesOfEveryShape) { TextCases(Check); }

TEST_F(TextOutputsTest, LengthsAndSlicesOfNumbersInAFrame) {
  ShapedTextCases(Check);
}

TEST_F(TextOutputsTest, LengthsAndSlicesOfConstants) { ConstantCases(Check); }

TEST_F(TextOutputsTest, LengthsAndSlicesOfRowGroupsThatEndInsideAVector) {
  OddBlockCases(Check);
}

TEST_F(TextOutputsTest, LengthsAndSlicesOfTextsPartlyBeyondAscii) {
  const std::string filler(40, 'w');
  Check({"one row group beyond ascii", LogicalType::VARCHAR, Periodic,
         [&](uint64_t g) {
           return g / kRgSize == 1
                    ? Value{absl::StrCat("\xC3\xA9t\xC3\xA9 ", g % 700,
                                         " \xF0\x9F\x8C\x8D ", filler)}
                    : Value{absl::StrCat("summer ", g % 700, " ", filler)};
         }});
  Check({"characters of every width", LogicalType::VARCHAR, All,
         [](uint64_t g) {
           static constexpr std::string_view kCharacters[] = {
             "a", "\xC3\xA9", "\xE6\x97\xA5", "\xF0\x9F\x8C\x8D"};
           std::string text;
           for (uint64_t i = 0; i != g % 41; ++i) {
             text += kCharacters[Mix(g % 3000 + i * 7919) % 4];
           }
           return Value{std::move(text)};
         }});
}

}  // namespace
