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
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <iresearch/index/segment_session.hpp>
#include <iresearch/types.hpp>
#include <string>
#include <vector>

#include "../search_test_utils.h"
#include "connector/search_sink_writer.hpp"
#include "search/table_keys.h"

namespace sdb::search {
namespace {

constexpr irs::field_id kKey = 5;

TEST(TableKeysTest, LongKeysSplitIntoEvenParts) {
  constexpr irs::doc_id_t kRows = 40000;
  constexpr irs::doc_id_t kBatch = 1000;
  constexpr size_t kParts = 8;
  const auto key_of = [](irs::doc_id_t row) {
    return absl::StrCat("tenant/", absl::Dec(row, absl::kZeroPad8),
                        std::string(200, 'k'));
  };
  ::tests::IndexDir dir{test::EngineDb(), test::MemoryRoot("table_keys")};
  auto session = dir.Session();
  for (irs::doc_id_t first = 0; first != kRows; first += kBatch) {
    auto rows = session.Insert(kBatch);
    std::vector<std::string> keys;
    keys.reserve(kBatch);
    for (auto row = first; row != first + kBatch; ++row) {
      keys.push_back(key_of(row));
    }
    ASSERT_TRUE(rows.WithField(
      kKey, connector::kConstraintKeyDict, irs::IndexFeatures::None,
      [&](irs::FieldInverter& inverter) {
        return inverter.InvertKeywords([&](auto&& emit) {
          for (auto row = first; row != first + kBatch; ++row) {
            emit(duckdb::string_t{keys[row - first]}, row);
          }
        });
      }));
  }
  dir.Commit(session);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const KeyProbe::Segment segments[]{{.id = reader[0].Id(), .sub = reader[0]}};
  const auto bounds = SplitSegmentKeys(segments, kKey, {}, kParts);
  ASSERT_EQ(kParts - 1, bounds.size());
  ASSERT_TRUE(absl::c_is_sorted(bounds));
  irs::doc_id_t begin = 0;
  for (size_t part = 0; part != kParts; ++part) {
    auto end = begin;
    while (end != kRows &&
           (part == bounds.size() || key_of(end) < bounds[part])) {
      ++end;
    }
    EXPECT_LE(kRows / kParts / 2, end - begin) << part;
    EXPECT_GE(kRows / kParts * 2, end - begin) << part;
    begin = end;
  }
}

}  // namespace
}  // namespace sdb::search
