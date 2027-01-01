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
#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <array>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/io/files/opener_file_system.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/session/connection.hpp"
#include "server/session/file_opener.hpp"
#include "tests/iresearch/io/files/file_system_test_utils.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb {
namespace {

using duckdb::CreateDirectoryMode;
using duckdb::FileFlags;
using duckdb::FileOpener;
using duckdb::FileSystem;
using duckdb::QueryContext;
using duckdb::RemoveDirectoryMode;

class FileOpenerTest : public TestBase {};

class TestOpenerFileSystem final : public duckdb::OpenerFileSystem {
 public:
  TestOpenerFileSystem(FileSystem& fs, FileOpener& opener)
    : _fs{fs}, _opener{opener} {}

  FileSystem& GetFileSystem() const final { return _fs; }
  duckdb::optional_ptr<FileOpener> GetOpener() const final { return _opener; }

 private:
  FileSystem& _fs;
  FileOpener& _opener;
};

class WithoutExternalAccess {
 public:
  WithoutExternalAccess() {
    _settings.Set(_index, duckdb::Value::BOOLEAN(false));
  }
  ~WithoutExternalAccess() { _settings.Clear(_index); }

 private:
  duckdb::GlobalUserSettings& _settings =
    irs::Runtime::Get().Config().user_settings;
  const uint32_t _index =
    duckdb::RuntimeConfig::GetOptionByName("enable_external_access")->index;
};

TEST_F(FileOpenerTest, DirectoryOperationsForwardFileOpener) {
  // home_directory is session-local.
  duckdb::Connection con;
  ConnectionFileOpener opener{*con.context};
  auto fs = FileSystem::CreateLocal();
  const auto home = (test_dir() / "extended_directory_opener").string();
  if (fs->DirectoryExists(home)) {
    fs->RemoveDirectory(home);
  }
  fs->CreateDirectory(home);
  ASSERT_NO_THROW(con
                    .Query(absl::StrCat("SET home_directory = ",
                                        duckdb::Value{home}.ToSQLString()))
                    ->ThrowIfError());
  ASSERT_EQ(FileSystem::GetHomeDirectory(&opener), home);
  ASSERT_TRUE(fs->CreateDirectoryExtended(
    "~/parent/child", {.mode = CreateDirectoryMode::RECURSIVE}, &opener));
  const auto parent = FileSystem::JoinPath(home, "parent");
  tests::CreateDummyFile(FileSystem::JoinPath(parent, "child", "file"));
  ASSERT_TRUE(fs->RemoveDirectoryExtended(
    "~/parent", {.mode = RemoveDirectoryMode::RECURSIVE}, &opener));
  EXPECT_FALSE(fs->DirectoryExists(parent));
  fs->RemoveDirectory(home);
}

TEST_F(FileOpenerTest, RecursiveCreationChecksEveryAncestor) {
  duckdb::Connection con;
  test::BeginStatement(*con.context);
  ConnectionFileOpener opener{*con.context};
  auto fs = FileSystem::CreateLocal();
  TestOpenerFileSystem guarded{*fs, opener};
  const auto base = (test_dir() / "extended_directory_permissions").string();
  if (fs->DirectoryExists(base)) {
    fs->RemoveDirectory(base);
  }
  const auto allowed = FileSystem::JoinPath(base, "parent", "allowed");
  const tests::ScopedSetting directories{
    "allowed_directories", duckdb::Value::LIST({duckdb::Value{allowed}})};
  const WithoutExternalAccess closed;
  const auto target = FileSystem::JoinPath(allowed, "child");
  EXPECT_THROW(guarded.CreateDirectoryExtended(
                 target, {.mode = CreateDirectoryMode::RECURSIVE}),
               irs::InsufficientPrivilege);
  EXPECT_FALSE(fs->DirectoryExists(base));
}

TEST_F(FileOpenerTest, SessionsForwardWritersAndWritebackHints) {
  duckdb::Connection con;
  test::BeginStatement(*con.context);
  auto& vfs = irs::Runtime::Get().Files();
  auto& client = FileSystem::GetFileSystem(*con.context);
  const auto path = (test_dir() / "wrapped_writer.bin").string();
  std::array<char, 5000> written;
  written.fill('w');
  {
    auto writer = client.OpenFileWriter(path);
    ASSERT_TRUE(writer);
    ASSERT_TRUE(writer->Append(duckdb::const_data_ptr_cast(written.data()),
                               written.size()));
    writer->Close();
  }
  auto handle = client.OpenFile(
    path, FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_WRITE);
  vfs.HintWriteback(*handle, 0, written.size());
  client.HintWriteback(*handle, 0, written.size());
  decltype(written) read;
  handle->Read(QueryContext(), read.data(), read.size(), 0);
  ASSERT_EQ(read, written);
  handle.reset();
  vfs.RemoveFile(path);
}

TEST_F(FileOpenerTest, ReadBlobReportsWhenAFileChanged) {
  constexpr int64_t kSeconds = 1'700'000'000;
  const auto path = (test_dir() / "changed").string();
  tests::CreateDummyFile(path);
  timespec times[2];
  times[0].tv_sec = kSeconds;
  times[0].tv_nsec = 0;
  times[1].tv_sec = kSeconds;
  times[1].tv_nsec = 750'000'000;
  ASSERT_EQ(utimensat(AT_FDCWD, path.c_str(), times, 0), 0);
  duckdb::Connection con;
  auto result =
    con.Query(absl::StrCat("SELECT epoch_us(last_modified) FROM read_blob(",
                           duckdb::Value{path}.ToSQLString(), ")"));
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0),
            duckdb::Value::BIGINT(kSeconds * 1'000'000 + 750'000));
}

}  // namespace
}  // namespace sdb
