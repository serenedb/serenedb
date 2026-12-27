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
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/formats/index/field_groups.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "index_dir.hpp"
#include "tests_param.hpp"
#include "tests_shared.hpp"

namespace {

using irs::field_id;

constexpr field_id kFirstPath = irs::field_limits::kFirstPath;
constexpr field_id kNoField = irs::field_limits::invalid();

irs::FieldIds Added(std::span<const field_id> ids) {
  irs::FieldIds added;
  for (const auto id : ids) {
    EXPECT_TRUE(added.Add(id)) << id;
  }
  return added;
}

std::vector<field_id> Listed(irs::FieldIds::Iterator begin,
                             irs::FieldIds::Iterator end) {
  return {begin, end};
}

std::vector<field_id> MixedIds() {
  std::vector<field_id> ids{1, 2, 3, 10, 12, 13};
  for (field_id i = 0; i != 40; ++i) {
    ids.push_back(kFirstPath + i);
  }
  ids.push_back(kFirstPath + 100);
  ids.push_back(kNoField - 1);
  return ids;
}

TEST(FieldIdsTest, FindsEachIdAtItsPlace) {
  const auto expected = MixedIds();
  const auto ids = Added(expected);
  ASSERT_EQ(expected.size(), ids.size());
  EXPECT_FALSE(ids.empty());
  EXPECT_EQ(expected.back(), ids.back());
  EXPECT_EQ(expected, Listed(ids.begin(), ids.end()));
  for (size_t at = 0; at != expected.size(); ++at) {
    EXPECT_EQ(at, ids.Find(expected[at]));
    EXPECT_EQ((std::vector<field_id>{expected.begin() + at, expected.end()}),
              Listed(ids.From(at), ids.end()));
  }
  for (const field_id missing :
       {field_id{0}, field_id{4}, field_id{9}, field_id{11}, field_id{14},
        kFirstPath - 1, kFirstPath + 40, kFirstPath + 99, kFirstPath + 101,
        kNoField}) {
    EXPECT_EQ(ids.size(), ids.Find(missing)) << missing;
  }
}

TEST(FieldIdsTest, NoIds) {
  const irs::FieldIds ids;
  EXPECT_TRUE(ids.empty());
  EXPECT_EQ(0, ids.size());
  EXPECT_EQ(ids.begin(), ids.end());
  EXPECT_EQ(0, ids.Find(0));
  EXPECT_EQ(0, ids.Find(kFirstPath));
}

TEST(FieldIdsTest, AddsOnlyGreaterIds) {
  irs::FieldIds ids;
  EXPECT_FALSE(ids.Add(5, 0));
  EXPECT_TRUE(ids.Add(5, 3));
  EXPECT_FALSE(ids.Add(4));
  EXPECT_FALSE(ids.Add(5));
  EXPECT_FALSE(ids.Add(7));
  EXPECT_TRUE(ids.Add(8));
  EXPECT_FALSE(ids.Add(kNoField, 2));
  EXPECT_TRUE(ids.Add(kNoField - 1, 2));
  EXPECT_FALSE(ids.Add(kNoField));
  EXPECT_EQ((std::vector<field_id>{5, 6, 7, 8, kNoField - 1, kNoField}),
            Listed(ids.begin(), ids.end()));
}

TEST(FieldGroupsMetaTest, DamagedMetadataIsRefused) {
  struct Run {
    field_id first;
    uint64_t count;
  };
  const auto read = [](const std::vector<Run>& runs,
                       const std::vector<uint64_t>& sizes) {
    const auto packed =
      irs::format_utils::Serialized([&](duckdb::BinarySerializer& out) {
        out.WriteList(
          0, "ids", runs.size(),
          [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
            list.WriteObject([&](duckdb::BinarySerializer& run) {
              run.WriteProperty<uint64_t>(0, "first", runs[i].first);
              run.WriteProperty<uint64_t>(1, "count", runs[i].count);
            });
          });
        out.WriteProperty<uint64_t>(1, "offset", 10);
        out.WriteList(
          2, "sizes", sizes.size(),
          [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
            list.WriteElement<uint64_t>(sizes[i]);
          });
      });
    irs::FieldGroupsMeta meta;
    irs::format_utils::UnpackMeta(
      [] { return std::string{"test"}; }, irs::format_utils::View(packed),
      [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
        meta = irs::ReadFieldGroupsMeta(in);
      });
    return meta;
  };
  const std::vector<Run> runs{{.first = 1, .count = 3},
                              {.first = 5, .count = 14}};
  const auto meta = read(runs, {100, 5});
  EXPECT_EQ(17, meta.ids.size());
  EXPECT_EQ((std::vector<uint64_t>{100, 105}), meta.ends);
  for (const auto& damaged :
       std::vector<Run>{{.first = 3, .count = 14},
                        {.first = 5, .count = 0},
                        {.first = kNoField, .count = 2}}) {
    ASSERT_SQL_ERROR(read({runs[0], damaged}, {100, 5}),
                     ERRCODE_INDEX_CORRUPTED);
  }
  for (const auto& sizes : std::vector<std::vector<uint64_t>>{
         {}, {100}, {100, 5, 5}, {100, 4}, {100, 0}, {100, kNoField - 100}}) {
    ASSERT_SQL_ERROR(read(runs, sizes), ERRCODE_INDEX_CORRUPTED);
  }
}

class FieldGroupsTest : public tests::DirectoryTestCaseBase {
 protected:
  struct Values {
    uint64_t MemoryBytes() const noexcept {
      return values.size() * sizeof(uint64_t);
    }

    std::vector<uint64_t> values;
  };
  using Groups = irs::FieldGroups<Values>;

  static constexpr std::string_view kName = "groups";
  static constexpr std::string_view kBefore = "bytes of another part";

  static uint64_t ValueOf(field_id id) { return id ^ 0x5a5a; }

  void Write(const std::vector<field_id>& ids) {
    duckdb::MemoryStream bytes;
    bytes.WriteData(reinterpret_cast<const duckdb::data_t*>(kBefore.data()),
                    kBefore.size());
    size_t written = 0;
    const auto meta = irs::WriteFieldGroups(
      bytes, Added(ids), [&](duckdb::BinarySerializer& group, size_t fields) {
        group.WriteList(
          0, "values", fields,
          [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
            list.WriteElement<uint64_t>(ValueOf(ids[written + i]));
          });
        written += fields;
      });
    ASSERT_EQ(ids.size(), written);
    ASSERT_EQ(kBefore.size(), meta.offset);
    ASSERT_EQ(irs::FieldGroupsOf(ids.size()), meta.ends.size());
    ASSERT_EQ(bytes.GetPosition(), meta.End());
    _bytes = irs::format_utils::View(bytes);

    const auto packed =
      irs::format_utils::Serialized([&](duckdb::BinarySerializer& out) {
        irs::WriteFieldGroupsMeta(out, meta);
      });
    irs::format_utils::UnpackMeta(
      [] { return std::string{"test"}; }, irs::format_utils::View(packed),
      [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
        _meta = irs::ReadFieldGroupsMeta(in);
      });
    EXPECT_EQ(meta.offset, _meta.offset);
    EXPECT_EQ(meta.ends, _meta.ends);
    EXPECT_EQ(ids, Listed(_meta.ids.begin(), _meta.ids.end()));
  }

  Groups Open() {
    if (_bytes.empty()) {
      return {};
    }
    {
      auto out = dir().Create(kName);
      out->WriteData(reinterpret_cast<const duckdb::data_t*>(_bytes.data()),
                     _bytes.size());
      out->Close();
    }
    auto meta = _meta;
    return {
      std::move(meta.ids),
      irs::StoredGroups{dir().Open(kName, duckdb::MappedFileAccess::RANDOM),
                        meta.offset, std::move(meta.ends)}};
  }

  auto Loader() {
    return [this](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&,
                  size_t first) {
      ++_loads;
      EXPECT_EQ(0, first % irs::kFieldsPerGroup);
      Values group;
      in.ReadList(0, "values",
                  [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
                    group.values.push_back(list.ReadElement<uint64_t>());
                  });
      return group;
    };
  }

  void ExpectValue(const Groups& groups, field_id id) {
    const auto [group, at] = groups.Find(id, Loader());
    ASSERT_NE(nullptr, group) << id;
    ASSERT_LT(at, group->values.size()) << id;
    EXPECT_EQ(ValueOf(id), group->values[at]) << id;
  }

  std::string _bytes;
  irs::FieldGroupsMeta _meta;
  std::atomic_size_t _loads{0};
};

TEST_P(FieldGroupsTest, EveryNumberOfFieldsReadsBack) {
  for (const size_t fields :
       {size_t{1}, irs::kFieldsPerGroup - 1, irs::kFieldsPerGroup,
        irs::kFieldsPerGroup + 1, 3 * irs::kFieldsPerGroup}) {
    SCOPED_TRACE(fields);
    std::vector<field_id> ids;
    for (field_id i = 0; i != fields; ++i) {
      ids.push_back(3 * i + 1);
    }
    Write(ids);
    const auto groups = Open();
    ASSERT_EQ(fields, groups.Ids().size());
    _loads = 0;
    for (const auto id : ids) {
      ExpectValue(groups, id);
      EXPECT_EQ(nullptr, groups.Find(id + 1, Loader()).group);
    }
    EXPECT_EQ(irs::FieldGroupsOf(fields), _loads);
  }
}

TEST_P(FieldGroupsTest, NoFieldsTakeNoBytes) {
  Write({});
  EXPECT_EQ(kBefore, _bytes);
  const Groups groups;
  EXPECT_TRUE(groups.Ids().empty());
  EXPECT_EQ(nullptr, groups.Find(1, Loader()).group);
  EXPECT_EQ(0, _loads);
}

TEST_P(FieldGroupsTest, AGroupLoadsOnceOnItsFirstUse) {
  const auto ids = MixedIds();
  Write(ids);
  const auto groups = Open();
  EXPECT_EQ(0, _loads);
  EXPECT_EQ(nullptr, groups.Find(4, Loader()).group);
  EXPECT_EQ(0, _loads);
  ExpectValue(groups, ids[irs::kFieldsPerGroup]);
  EXPECT_EQ(1, _loads);
  ExpectValue(groups, ids[2 * irs::kFieldsPerGroup - 1]);
  EXPECT_EQ(1, _loads);
  ExpectValue(groups, ids.back());
  EXPECT_EQ(2, _loads);

  std::vector<std::thread> readers;
  for (size_t reader = 0; reader != 8; ++reader) {
    readers.emplace_back([&, reader] {
      for (size_t i = 0; i != ids.size(); ++i) {
        ExpectValue(groups, ids[(i + reader * 7) % ids.size()]);
      }
    });
  }
  for (auto& reader : readers) {
    reader.join();
  }
  EXPECT_EQ(irs::FieldGroupsOf(ids.size()), _loads);
}

TEST_P(FieldGroupsTest, ADamagedGroupFailsOnlyItsFields) {
  const auto ids = MixedIds();
  Write(ids);
  const auto intact = _bytes;
  for (size_t at = _meta.offset + _meta.ends[0];
       at != _meta.offset + _meta.ends[1]; ++at) {
    SCOPED_TRACE(at);
    _bytes = intact;
    _bytes[at] ^= 1;
    const auto groups = Open();
    ExpectValue(groups, ids[0]);
    for (int i = 0; i != 2; ++i) {
      ASSERT_SQL_ERROR(groups.Find(ids[irs::kFieldsPerGroup], Loader()),
                       ERRCODE_INDEX_CORRUPTED);
    }
    ExpectValue(groups, ids.back());
  }
  const auto groups = Open();
  try {
    groups.Find(ids[irs::kFieldsPerGroup], Loader());
    FAIL() << "read a damaged group";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ("segment file 'groups' does not match its checksum", e.message());
  }
}

TEST_P(FieldGroupsTest, LoadedGroupsCountAgainstTheMemoryLimit) {
  const auto used = [] {
    return irs::Runtime::Get()
      .Buffers()
      .GetMemoryUsageInfo()[static_cast<size_t>(duckdb::MemoryTag::EXTENSION)]
      .size;
  };
  constexpr auto kGroupBytes = irs::kFieldsPerGroup * sizeof(uint64_t);
  const auto ids = MixedIds();
  Write(ids);
  _bytes[_meta.offset + _meta.ends[0]] ^= 1;
  auto groups = Open();
  const auto before = used();
  ExpectValue(groups, ids[0]);
  EXPECT_EQ(before + kGroupBytes, used());
  ExpectValue(groups, ids[irs::kFieldsPerGroup - 1]);
  EXPECT_EQ(before + kGroupBytes, used());
  ASSERT_SQL_ERROR(groups.Find(ids[irs::kFieldsPerGroup], Loader()),
                   ERRCODE_INDEX_CORRUPTED);
  EXPECT_EQ(before + kGroupBytes, used());
  ExpectValue(groups, ids[2 * irs::kFieldsPerGroup]);
  EXPECT_EQ(before + 2 * kGroupBytes, used());
  groups = {};
  EXPECT_EQ(before, used());
}

TEST_P(FieldGroupsTest, InMemoryFieldsShareOneGroup) {
  Groups groups;
  std::vector<field_id> ids;
  for (field_id i = 0; i != 3 * irs::kFieldsPerGroup; ++i) {
    ids.push_back(kFirstPath + 2 * i);
    groups.Append(ids.back()).values.push_back(ValueOf(ids.back()));
  }
  groups.Append(ids.back()).values.push_back(0);
  EXPECT_EQ(ids, Listed(groups.Ids().begin(), groups.Ids().end()));
  for (const auto id : ids) {
    ExpectValue(groups, id);
    EXPECT_EQ(nullptr, groups.Find(id + 1, Loader()).group);
  }
  EXPECT_EQ(0, _loads);
}

INSTANTIATE_TEST_SUITE_P(
  FieldGroupsTest, FieldGroupsTest,
  ::testing::Combine(::testing::ValuesIn(tests::kDirParams)),
  FieldGroupsTest::to_string);

}  // namespace
