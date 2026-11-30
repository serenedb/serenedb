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

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iterator>
#include <string>

#include "backup/pg_control.h"

namespace sdb::backup {
namespace {

class PgControlTest : public ::testing::Test {
 protected:
  void SetUp() final {
    _root = std::filesystem::temp_directory_path() /
            absl::StrCat("pg_control_", ::getpid());
    std::filesystem::remove_all(_root);
    std::filesystem::create_directory(_root);
  }

  void TearDown() final { std::filesystem::remove_all(_root); }

  std::string ReadFile(std::string_view name) const {
    std::ifstream in{_root / name, std::ios::binary};
    return {std::istreambuf_iterator<char>{in}, {}};
  }

  std::filesystem::path _root;
};

TEST_F(PgControlTest, AMissingFileReadsAsNothing) {
  EXPECT_FALSE(ReadPgControl(_root));
}

TEST_F(PgControlTest, WritesWhatItReadsBackInAPostgresSizedFile) {
  WritePgControl(_root, {.system_identifier = 123, .checkpoint = 456});
  const auto state = ReadPgControl(_root);
  ASSERT_TRUE(state);
  EXPECT_EQ(state->system_identifier, 123);
  EXPECT_EQ(state->checkpoint, 456);
  EXPECT_EQ(std::filesystem::file_size(_root / kPgControlFile), 8192);
  EXPECT_FALSE(std::filesystem::exists(_root / "global/pg_control.tmp"));
}

TEST_F(PgControlTest, ACorruptedFileIsRefused) {
  WritePgControl(_root, {.system_identifier = 123, .checkpoint = 456});
  {
    std::fstream file{_root / kPgControlFile,
                      std::ios::in | std::ios::out | std::ios::binary};
    file.seekp(40);
    file.put('\x7f');
  }
  EXPECT_THROW(ReadPgControl(_root), irs::SqlException);
}

TEST_F(PgControlTest, ATruncatedFileIsRefused) {
  WritePgControl(_root, {.system_identifier = 123, .checkpoint = 456});
  std::filesystem::resize_file(_root / kPgControlFile, 100);
  EXPECT_THROW(ReadPgControl(_root), irs::SqlException);
}

TEST_F(PgControlTest, AnotherControlVersionIsRefused) {
  WritePgControl(_root, {.system_identifier = 123, .checkpoint = 456});
  {
    std::fstream file{_root / kPgControlFile,
                      std::ios::in | std::ios::out | std::ios::binary};
    file.seekp(sizeof(uint64_t));
    file.put('\x7f');
  }
  EXPECT_THROW(ReadPgControl(_root), irs::SqlException);
}

TEST_F(PgControlTest, ANewServerWritesTheTopOfItsIdAsTheSystemIdentifier) {
  auto& positions = PositionSource::Instance();
  const auto id = UniqueId::New();
  const auto nonce = NewMockNonce();
  positions.Adopt(_root, id, nonce, true);
  EXPECT_EQ(positions.ServerId(), id);
  EXPECT_EQ(positions.SystemIdentifier(), id.High());
  const auto stored = ReadPgControl(_root);
  ASSERT_TRUE(stored);
  EXPECT_EQ(stored->system_identifier, id.High());
  EXPECT_EQ(stored->mock_nonce, nonce);
  positions.Adopt(_root, id, nonce, false);
  EXPECT_EQ(positions.SystemIdentifier(), id.High());
}

TEST_F(PgControlTest, AnExistingServerWithoutAControlFileGetsOneBack) {
  auto& positions = PositionSource::Instance();
  const auto id = UniqueId::New();
  const auto nonce = NewMockNonce();
  positions.Adopt(_root, id, nonce, true);
  std::filesystem::remove(_root / kPgControlFile);
  positions.Adopt(_root, id, nonce, false);
  const auto stored = ReadPgControl(_root);
  ASSERT_TRUE(stored);
  EXPECT_EQ(stored->system_identifier, id.High());
}

TEST_F(PgControlTest, AControlFileOfAnotherServerIsRefused) {
  auto& positions = PositionSource::Instance();
  positions.Adopt(_root, UniqueId::New(), NewMockNonce(), true);
  EXPECT_THROW(positions.Adopt(_root, UniqueId::New(), NewMockNonce(), false),
               irs::SqlException);
}

TEST_F(PgControlTest, AnObjectStoreServerWritesNoControlFile) {
  auto& positions = PositionSource::Instance();
  const auto id = UniqueId::New();
  positions.Adopt({}, id, NewMockNonce(), true);
  EXPECT_EQ(positions.ServerId(), id);
  EXPECT_FALSE(ReadPgControl(_root));
}

TEST_F(PgControlTest, PositionsIncreaseAndArePersisted) {
  auto& positions = PositionSource::Instance();
  const auto id = UniqueId::New();
  const auto nonce = NewMockNonce();
  positions.Adopt(_root, id, nonce, true);
  const auto first = positions.Issue();
  const auto second = positions.Issue();
  EXPECT_GT(second, first);
  ASSERT_TRUE(ReadPgControl(_root));
  EXPECT_EQ(ReadPgControl(_root)->checkpoint, second);
  positions.Adopt(_root, id, nonce, false);
  EXPECT_GT(positions.Issue(), second);
}

TEST_F(PgControlTest, PositionsNeverGoBelowTheFloor) {
  const uint64_t floor = uint64_t{1} << 62;
  const auto id = UniqueId::New();
  const auto nonce = NewMockNonce();
  WritePgControl(
    _root,
    {.system_identifier = id.High(), .checkpoint = floor, .mock_nonce = nonce});
  auto& positions = PositionSource::Instance();
  positions.Adopt(_root, id, nonce, false);
  EXPECT_EQ(positions.Issue(), floor + 1);
  EXPECT_EQ(positions.Issue(), floor + 2);
}

TEST(UniqueIdTest, StartsWithItsMillisecondsAndRoundTrips) {
  const auto before = static_cast<uint64_t>(absl::ToUnixMillis(absl::Now()));
  const auto id = UniqueId::New();
  const auto after = static_cast<uint64_t>(absl::ToUnixMillis(absl::Now()));
  const auto millis = id.High() >> 16;
  EXPECT_GE(millis, before);
  EXPECT_LE(millis, after);
  EXPECT_TRUE(id);
  EXPECT_FALSE(UniqueId{});
  EXPECT_NE(id, UniqueId::New());
  EXPECT_EQ(id.Hex().size(), 2 * UniqueId::kBytes);
  EXPECT_EQ(UniqueId::FromHex(id.Hex()), id);
  EXPECT_EQ(UniqueId::FromBytes(id.Bytes()), id);
  EXPECT_EQ(id.Hex(), absl::BytesToHexString(id.Bytes()));
  const auto fixed = UniqueId::FromHex("0123456789abcdeffedcba9876543210");
  ASSERT_TRUE(fixed);
  EXPECT_EQ(fixed->High(), uint64_t{0x0123456789abcdef});
  EXPECT_EQ(absl::BytesToHexString(fixed->Bytes()),
            "0123456789abcdeffedcba9876543210");
  EXPECT_EQ(fixed->Hex(), "0123456789abcdeffedcba9876543210");
  EXPECT_FALSE(UniqueId::FromHex("0123"));
  EXPECT_FALSE(UniqueId::FromHex(std::string(2 * UniqueId::kBytes, 'x')));
  EXPECT_FALSE(UniqueId::FromBytes("short"));
}

TEST_F(PgControlTest, PgVersionIsWrittenOnceAndKept) {
  const auto path = OpenPgVersion(_root.string());
  EXPECT_EQ(path, (_root / kPgVersionFile).string());
  EXPECT_EQ(ReadFile(kPgVersionFile), "18\n");
  std::ofstream{_root / kPgVersionFile, std::ios::trunc} << "17\n";
  EXPECT_EQ(OpenPgVersion(_root.string()), path);
  EXPECT_EQ(ReadFile(kPgVersionFile), "17\n");
}

}  // namespace
}  // namespace sdb::backup
