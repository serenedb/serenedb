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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#ifndef _WIN32
#include <fcntl.h>
#include <sys/stat.h>
#endif

#include <array>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <future>
#include <iresearch/common/compressed_file_system.hpp>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/file_open_flags.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/gzip_file_system.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/common/opener_file_system.hpp>
#include <iresearch/common/query_context.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/virtual_file_system.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/parallel/task_executor.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yaclib/algo/wait_group.hpp>

#include "file_system_test_utils.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using duckdb::CachingMode;
using duckdb::CreateDirectoryMode;
using duckdb::FileCompressionType;
using duckdb::FileFlags;
using duckdb::FileHandle;
using duckdb::FileOpener;
using duckdb::FileOpenFlags;
using duckdb::FileSystem;
using duckdb::idx_t;
using duckdb::QueryContext;
using duckdb::RemoveDirectoryMode;
using duckdb::VirtualFileSystem;

class FileSystemTest : public TestBase {};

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

void CheckFileOperations(const std::string& directory,
                         const std::string& destination,
                         const std::string& no_host) {
  auto fs = FileSystem::CreateLocal();
  if (fs->DirectoryExists(directory)) {
    fs->RemoveDirectory(directory);
  }
  fs->CreateDirectory(directory);
  ASSERT_TRUE(fs->DirectoryExists(directory));
  ASSERT_FALSE(fs->FileExists(directory));
  fs->CreateDirectory(directory);

  const auto first = FileSystem::JoinPath(directory, "TEST_FILE");
  const auto second = FileSystem::JoinPath(destination, "TEST_FILE_TWO");
  tests::CreateDummyFile(first);
  ASSERT_TRUE(fs->FileExists(first));
  ASSERT_FALSE(fs->DirectoryExists(first));

  size_t count = 0;
  ASSERT_TRUE(
    fs->ListFiles(directory, [&](const std::string&, bool) { ++count; }));
  ASSERT_EQ(count, 1);
  ASSERT_TRUE(fs->FileExists(first));
  ASSERT_FALSE(fs->FileExists(second));
  if (!no_host.empty()) {
    ASSERT_NO_THROW(fs->Glob(FileSystem::JoinPath(directory, "*")));
  }
  fs->MoveFile(first, second);
  ASSERT_FALSE(fs->FileExists(first));
  ASSERT_TRUE(fs->FileExists(second));
  if (!no_host.empty()) {
    ASSERT_TRUE(fs->FileExists(FileSystem::JoinPath(no_host, "TEST_FILE_TWO")));
    ASSERT_NO_THROW(fs->Glob(FileSystem::JoinPath(no_host, "*")));
  }
  fs->RemoveDirectory(directory);
  ASSERT_FALSE(fs->DirectoryExists(directory));
  ASSERT_FALSE(fs->FileExists(first));
  ASSERT_FALSE(fs->FileExists(second));
}

TEST_F(FileSystemTest, FileProtocol) {
  // File URLs need an absolute path with forward slashes on every platform.
  const auto absolute =
    std::filesystem::absolute(test_dir() / "TEST_DIR").generic_string();
  std::string_view path = absolute;
  if (path.starts_with('/')) {
    path.remove_prefix(1);
  }
  CheckFileOperations(absl::StrCat("file:///", path),
                      absl::StrCat("file://localhost/", path),
                      absl::StrCat("file:/", path));
}

TEST_F(FileSystemTest, LocalFileOperations) {
  const auto directory = (test_dir() / "TEST_DIR").string();
  CheckFileOperations(directory, directory, {});
}

TEST_F(FileSystemTest, RecursiveListFilesReturnsOnlyFiles) {
  auto db = tests::NewInstance();
  duckdb::Connection con{db};
  auto& fs = FileSystem::GetFileSystem(*con.context);
  const auto root = (test_dir() / "list_files_recursive").string();
  if (fs.DirectoryExists(root)) {
    fs.RemoveDirectory(root);
  }
  const auto deeper = FileSystem::JoinPath(root, "sub", "deeper");
  const auto empty = FileSystem::JoinPath(root, "empty");
  fs.CreateDirectoriesRecursive(deeper);
  fs.CreateDirectory(empty);
  tests::CreateDummyFile(FileSystem::JoinPath(root, "a"));
  tests::CreateDummyFile(FileSystem::JoinPath(root, "sub", "b"));
  tests::CreateDummyFile(FileSystem::JoinPath(deeper, "c"));

  const duckdb::ListFilesOptions recursive{.recursive = true};
  std::vector<std::string> listed;
  listed.reserve(3);
  const auto collect = [&](duckdb::OpenFileInfo& info) {
    EXPECT_FALSE(FileSystem::IsDirectory(info));
    listed.push_back(info.path);
  };
  fs.ListFiles(root, collect, nullptr, recursive);
  absl::c_sort(listed);
  const std::vector<std::string> expected{
    "a",
    FileSystem::JoinPath("sub", "b"),
    FileSystem::JoinPath("sub", "deeper", "c"),
  };
  EXPECT_EQ(listed, expected);
  listed.clear();
  fs.ListFiles(empty, collect, nullptr, recursive);
  EXPECT_TRUE(listed.empty());
  fs.RemoveDirectory(root);
}

#ifndef _WIN32
TEST_F(FileSystemTest, CharacterDevicesWriteSequentially) {
  auto fs = FileSystem::CreateLocal();
  ASSERT_TRUE(fs->IsPipe("/dev/null"));
  auto handle = fs->OpenFile("/dev/null", FileFlags::FILE_FLAGS_WRITE);
  EXPECT_EQ(handle->GetWriteMode(), duckdb::FileWriteMode::SEQUENTIAL);
}
#endif

TEST_F(FileSystemTest, SingleRemovalKeepsDirectoryContents) {
  auto db = tests::NewInstance();
  duckdb::Connection con{db};
  auto& fs = FileSystem::GetFileSystem(*con.context);
  const auto directory = (test_dir() / "try_remove_empty_directory").string();
  if (fs.DirectoryExists(directory)) {
    fs.RemoveDirectory(directory);
  }
  fs.CreateDirectory(directory);
  const auto file = FileSystem::JoinPath(directory, "keep");
  tests::CreateDummyFile(file);
  const duckdb::RemoveDirectoryOptions single{.mode =
                                                RemoveDirectoryMode::SINGLE};
  ASSERT_FALSE(fs.RemoveDirectoryExtended(directory, single));
  ASSERT_TRUE(fs.DirectoryExists(directory));
  ASSERT_TRUE(fs.FileExists(file));
  fs.RemoveFile(file);
  ASSERT_TRUE(fs.RemoveDirectoryExtended(directory, single));
  EXPECT_FALSE(fs.DirectoryExists(directory));
  EXPECT_FALSE(fs.RemoveDirectoryExtended(directory, single));
}

class ExistingDirectoryFileSystem final : public FileSystem {
 public:
  std::string GetName() const final { return "ExistingDirectoryFileSystem"; }

  duckdb::FileExistence TryDirectoryExists(
    const std::string&, duckdb::optional_ptr<FileOpener>,
    duckdb::optional_ptr<duckdb::ErrorData>) final {
    return duckdb::FileExistence::EXISTS;
  }

  void CreateDirectory(const std::string&,
                       duckdb::optional_ptr<FileOpener>) final {
    _created = true;
  }

  bool Created() const { return _created; }

 private:
  bool _created = false;
};

TEST_F(FileSystemTest, DirectoryOperationsReportTargetOwnership) {
  const duckdb::CreateDirectoryOptions single{.mode =
                                                CreateDirectoryMode::SINGLE};
  const duckdb::RemoveDirectoryOptions remove{.mode =
                                                RemoveDirectoryMode::SINGLE};
  ExistingDirectoryFileSystem existing;
  ASSERT_FALSE(existing.CreateDirectoryExtended("virtual_directory", single));
  ASSERT_FALSE(existing.Created());
  ASSERT_FALSE(existing.RemoveDirectoryExtended("virtual_directory", remove));

  auto fs = FileSystem::CreateLocal();
  const auto directory = (test_dir() / "try_create_directory").string();
  if (fs->DirectoryExists(directory)) {
    fs->RemoveDirectory(directory);
  }
  // Release all eight contenders together. Futures let gtest report any
  // unexpected creation error on the test thread.
  yaclib::WaitGroup<> start{1};
  std::array<std::future<bool>, 8> attempts;
  {
    absl::Cleanup release = [&] { start.Done(); };
    for (auto& attempt : attempts) {
      attempt = std::async(std::launch::async, [&] {
        start.Wait();
        return fs->CreateDirectoryExtended(directory, single);
      });
    }
  }
  size_t created = 0;
  for (auto& attempt : attempts) {
    EXPECT_NO_THROW(created += attempt.get());
  }
  EXPECT_EQ(created, 1);
  EXPECT_FALSE(fs->CreateDirectoryExtended(directory, single));
  ASSERT_TRUE(fs->RemoveDirectoryExtended(directory, remove));

  const auto parent = (test_dir() / "try_create_directory_recursive").string();
  if (fs->DirectoryExists(parent)) {
    fs->RemoveDirectory(parent);
  }
  const auto leaf = FileSystem::JoinPath(parent, "nested", "leaf");
  const duckdb::CreateDirectoryOptions recursive{
    .mode = CreateDirectoryMode::RECURSIVE,
  };
  ASSERT_TRUE(fs->CreateDirectoryExtended(leaf, recursive));
  ASSERT_TRUE(fs->DirectoryExists(leaf));
  ASSERT_FALSE(fs->CreateDirectoryExtended(leaf, recursive));
  ASSERT_TRUE(fs->RemoveDirectoryExtended(
    parent, {.mode = RemoveDirectoryMode::RECURSIVE}));
  ASSERT_FALSE(fs->DirectoryExists(parent));

  const auto file = (test_dir() / "try_create_directory_file").string();
  fs->TryRemoveFile(file);
  fs->OpenFile(
    file, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
  EXPECT_ANY_THROW(fs->CreateDirectoryExtended(file, single));
  EXPECT_ANY_THROW(fs->RemoveDirectoryExtended(file, remove));
  fs->RemoveFile(file);
}

TEST_F(FileSystemTest, DirectoryOperationsForwardFileOpener) {
  // The embedded catalog supports SQL and home_directory is session-local.
  duckdb::Connection con{tests::Database()};
  duckdb::ClientContextFileOpener opener{*con.context};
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

TEST_F(FileSystemTest, RecursiveCreationChecksEveryAncestor) {
  auto db = tests::NewInstance();
  duckdb::Connection con{db};
  duckdb::ClientContextFileOpener opener{*con.context};
  auto fs = FileSystem::CreateLocal();
  TestOpenerFileSystem guarded{*fs, opener};
  const auto base = (test_dir() / "extended_directory_permissions").string();
  if (fs->DirectoryExists(base)) {
    fs->RemoveDirectory(base);
  }
  const auto allowed = FileSystem::JoinPath(base, "parent", "allowed");
  ASSERT_NO_THROW(
    con
      .Query(absl::StrCat("SET allowed_directories = [",
                          duckdb::Value{allowed}.ToSQLString(), "]"))
      ->ThrowIfError());
  ASSERT_NO_THROW(
    con.Query("SET enable_external_access = false")->ThrowIfError());
  const auto target = FileSystem::JoinPath(allowed, "child");
  EXPECT_ANY_THROW(guarded.CreateDirectoryExtended(
    target, {.mode = CreateDirectoryMode::RECURSIVE}));
  EXPECT_FALSE(fs->DirectoryExists(base));
}

TEST_F(FileSystemTest, InternalFileSystemBypassesExternalAccessRestriction) {
  auto db = tests::NewInstance();
  duckdb::Connection con{db};
  auto& internal = db.instance->GetInternalFileSystem();
  const auto directory = (test_dir() / "internal_file_system").string();
  if (internal.DirectoryExists(directory)) {
    internal.RemoveDirectory(directory);
  }
  ASSERT_NO_THROW(
    con.Query("SET enable_external_access = false")->ThrowIfError());
  EXPECT_ANY_THROW(
    FileSystem::GetFileSystem(*db.instance).CreateDirectory(directory));
  internal.CreateDirectory(directory);
  ASSERT_TRUE(internal.DirectoryExists(directory));
  internal.RemoveDirectory(directory);
  EXPECT_FALSE(internal.DirectoryExists(directory));
}

TEST_F(FileSystemTest, ReadWriteAndStatFile) {
  auto fs = FileSystem::CreateLocal();
  const auto path = (test_dir() / "test_file").string();
  std::array<int64_t, 512> data;
  absl::c_iota(data, int64_t{0});
  std::unique_ptr<FileHandle> handle;
  ASSERT_NO_THROW(handle =
                    fs->OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                         FileFlags::FILE_FLAGS_FILE_CREATE));
  ASSERT_NO_THROW(handle->Write(QueryContext{}, data.data(), sizeof(data), 0));
  handle.reset();
  data.fill(0);
  ASSERT_NO_THROW(handle = fs->OpenFile(path, FileFlags::FILE_FLAGS_READ));
  const auto metadata = fs->Stats(*handle);
  EXPECT_EQ(metadata.file_size, 4096);
  EXPECT_EQ(metadata.file_type, duckdb::FileType::FILE_TYPE_REGULAR);
  EXPECT_GT(metadata.last_modification_time, duckdb::timestamp_t{-1});
  ASSERT_NO_THROW(handle->Read(QueryContext{}, data.data(), sizeof(data), 0));
  for (size_t i = 0; i < data.size(); ++i) {
    EXPECT_EQ(data[i], i);
  }
  handle.reset();
  fs->RemoveFile(path);
}

TEST_F(FileSystemTest, PathMetadataMatchesOpenFile) {
  auto fs = FileSystem::CreateLocal();
  const auto path = (test_dir() / "stats_if_exists").string();
  fs->TryRemoveFile(path);
  char payload[]{'s', 't', 'a', 't', 's'};
  {
    auto handle = fs->OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                       FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    handle->Write(payload, sizeof(payload));
    handle->Sync();
  }
  const auto metadata = fs->GetStatsIfExists(path);
  ASSERT_TRUE(metadata);
  EXPECT_EQ(metadata->file_size, sizeof(payload));
  EXPECT_EQ(metadata->file_type, duckdb::FileType::FILE_TYPE_REGULAR);
  EXPECT_GT(metadata->last_modification_time, duckdb::timestamp_t{-1});
  EXPECT_FALSE(metadata->version_tag.empty());
  auto handle = fs->OpenFile(path, FileFlags::FILE_FLAGS_READ);
  const auto opened = handle->Stats();
  EXPECT_EQ(metadata->file_id, opened.file_id);
  EXPECT_EQ(metadata->version_tag, opened.version_tag);
  EXPECT_FALSE(fs->GetStatsIfExists(absl::StrCat(path, ".missing")));
  fs->RemoveFile(path);
}

#ifndef _WIN32
TEST_F(FileSystemTest, ModificationTimesKeepFractionalSeconds) {
  auto fs = FileSystem::CreateLocal();
  const auto path = (test_dir() / "subsecond_modification_time").string();
  fs->TryRemoveFile(path);
  tests::CreateDummyFile(path);
  constexpr int64_t kSeconds = 1700000000;
  constexpr int64_t kMicros = kSeconds * duckdb::Interval::MICROS_PER_SEC;
  timespec times[]{
    {.tv_sec = kSeconds, .tv_nsec = 0},
    {.tv_sec = kSeconds, .tv_nsec = 250000000},
  };
  ASSERT_EQ(utimensat(AT_FDCWD, path.c_str(), times, 0), 0);
  const auto first = fs->GetStatsIfExists(path);
  ASSERT_TRUE(first);
  EXPECT_EQ(first->last_modification_time.value, kMicros + 250000);

  times[1].tv_nsec = 750000000;
  ASSERT_EQ(utimensat(AT_FDCWD, path.c_str(), times, 0), 0);
  const auto second = fs->GetStatsIfExists(path);
  ASSERT_TRUE(second);
  EXPECT_EQ(second->last_modification_time.value, kMicros + 750000);
  EXPECT_EQ(second->file_size, first->file_size);
  EXPECT_EQ(second->file_id, first->file_id);
  EXPECT_NE(second->version_tag, first->version_tag);
  {
    auto handle = fs->OpenFile(path, FileFlags::FILE_FLAGS_READ);
    EXPECT_EQ(handle->Stats().version_tag, second->version_tag);
  }
  // read_blob is registered in the embedded server's catalog.
  duckdb::Connection con{tests::Database()};
  auto result =
    con.Query(absl::StrCat("SELECT epoch_us(last_modified) FROM read_blob(",
                           duckdb::Value{path}.ToSQLString(), ")"));
  ASSERT_FALSE(result->HasError()) << result->GetError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0),
            duckdb::Value::BIGINT(kMicros + 750000));
  fs->RemoveFile(path);
}
#endif

TEST_F(FileSystemTest, AbsolutePaths) {
  duckdb::LocalFileSystem fs;
#ifndef _WIN32
  EXPECT_TRUE(fs.IsPathAbsolute("/home/me"));
  EXPECT_FALSE(fs.IsPathAbsolute("./me"));
  EXPECT_FALSE(fs.IsPathAbsolute("me"));
#else
  EXPECT_TRUE(fs.IsPathAbsolute("\\\\?\\D:\\very long network\\"));
  EXPECT_TRUE(fs.IsPathAbsolute("\\\\network_drive\\filename.csv"));
  EXPECT_TRUE(fs.IsPathAbsolute("C:\\folder\\filename.csv"));
  EXPECT_TRUE(fs.IsPathAbsolute("C:/folder\\filename.csv"));
#endif
}

TEST_F(FileSystemTest, RemoveFilesLeavesOtherPathsAlone) {
  auto fs = FileSystem::CreateLocal();
  const auto directory = (test_dir() / "test_remove_files").string();
  if (fs->DirectoryExists(directory)) {
    fs->RemoveDirectory(directory);
  }
  fs->CreateDirectory(directory);
  const auto first = FileSystem::JoinPath(directory, "file1.txt");
  const auto second = FileSystem::JoinPath(directory, "file2.txt");
  const auto third = FileSystem::JoinPath(directory, "file3.txt");
  const auto fourth = FileSystem::JoinPath(directory, "file4.txt");
  tests::CreateDummyFile(first);
  tests::CreateDummyFile(second);
  tests::CreateDummyFile(third);
  ASSERT_TRUE(fs->FileExists(first));
  ASSERT_TRUE(fs->FileExists(second));
  ASSERT_TRUE(fs->FileExists(third));
  ASSERT_FALSE(fs->FileExists(fourth));
  fs->RemoveFiles({first, second});
  EXPECT_FALSE(fs->FileExists(first));
  EXPECT_FALSE(fs->FileExists(second));
  EXPECT_TRUE(fs->FileExists(third));
  EXPECT_FALSE(fs->FileExists(fourth));
  fs->RemoveDirectory(directory);
}

TEST_F(FileSystemTest, ExtractOnlyRegisteredEnabledSubsystems) {
  VirtualFileSystem vfs;
  auto local = FileSystem::CreateLocal();
  auto* original = local.get();
  vfs.RegisterSubSystem(std::move(local));
  EXPECT_FALSE(vfs.ExtractSubSystem("non-existent"));
  auto extracted = vfs.ExtractSubSystem(original->GetName());
  ASSERT_EQ(extracted.get(), original);
  EXPECT_FALSE(vfs.ExtractSubSystem("non-existent"));
  const auto name = extracted->GetName();
  EXPECT_FALSE(vfs.ExtractSubSystem(name));
  vfs.RegisterSubSystem(std::move(extracted));
  vfs.SetDisabledFileSystems({name});
  EXPECT_FALSE(vfs.ExtractSubSystem(name));
}

TEST_F(FileSystemTest, RejectDuplicateRegistration) {
  VirtualFileSystem vfs;
  vfs.RegisterSubSystem(FileSystem::CreateLocal());
  EXPECT_ANY_THROW(vfs.RegisterSubSystem(FileSystem::CreateLocal()));
}

TEST_F(FileSystemTest, CombinedFlagsPreserveCachingMode) {
  FileOpenFlags cached{FileFlags::FILE_FLAGS_READ};
  cached.SetCachingMode(CachingMode::ALWAYS_CACHE);
  EXPECT_EQ((cached | FileFlags::FILE_FLAGS_PARALLEL_ACCESS).GetCachingMode(),
            CachingMode::ALWAYS_CACHE);
  EXPECT_EQ((FileOpenFlags{FileFlags::FILE_FLAGS_PARALLEL_ACCESS} | cached)
              .GetCachingMode(),
            CachingMode::ALWAYS_CACHE);
}

class PrefixFileSystem final : public duckdb::LocalFileSystem {
 public:
  explicit PrefixFileSystem(std::string name)
    : _name{std::move(name)}, _prefix{absl::StrCat(_name, "://")} {}

  std::string GetName() const final { return _name; }

  bool CanHandleFile(const std::string& path) final {
    return path.starts_with(_prefix);
  }

 private:
  std::string _name;
  std::string _prefix;
};

TEST_F(FileSystemTest, PathLookupsDuringRegistrationAndDisabling) {
  duckdb::DBConfig config;
  config.options.maximum_threads = 5;
  auto db = tests::NewInstance(config);
  VirtualFileSystem vfs;
  constexpr idx_t kSystems = 16;
  std::atomic<bool> done{false};
  std::atomic<idx_t> shrunk{0};
  duckdb::TaskExecutor executor{
    duckdb::TaskScheduler::GetScheduler(*db.instance)};
  {
    // Let the executor drain even if registration fails while readers run.
    absl::Cleanup stop = [&] { done.store(true); };
    for (idx_t i = 0; i < 4; ++i) {
      executor.ScheduleTask(
        [&] {
          size_t seen = 0;
          while (!done.load()) {
            const auto names = vfs.ListSubSystems();
            if (names.size() < seen) {
              ++shrunk;
            }
            seen = names.size();
            vfs.IsDisabledForPath("fs3://file");
            vfs.SubSystemIsDisabled("fs7");
          }
        },
        "FileSystemTestTask");
    }
    for (idx_t i = 0; i < kSystems; ++i) {
      vfs.RegisterSubSystem(
        std::make_unique<PrefixFileSystem>(absl::StrCat("fs", i)));
    }
    vfs.SetDisabledFileSystems({"fs3"});
    vfs.SetDisabledFileSystems({"fs3", "fs7"});
  }
  executor.WorkOnTasks();
  EXPECT_EQ(shrunk.load(), 0);
  EXPECT_EQ(vfs.ListSubSystems().size(), kSystems);
  EXPECT_TRUE(vfs.IsDisabledForPath("fs3://file"));
  EXPECT_TRUE(vfs.SubSystemIsDisabled("fs7"));
}

TEST_F(FileSystemTest, DisableBeforeRegistrationAndReleasePathsOnRemoval) {
  VirtualFileSystem vfs;
  vfs.SetDisabledFileSystems({"fs1"});
  EXPECT_TRUE(vfs.SubSystemIsDisabled("fs1"));
  EXPECT_FALSE(vfs.SubSystemIsDisabled("fs2"));
  vfs.RegisterSubSystem(std::make_unique<PrefixFileSystem>("fs1"));
  vfs.RegisterSubSystem(std::make_unique<PrefixFileSystem>("fs2"));
  EXPECT_TRUE(vfs.SubSystemIsDisabled("fs1"));
  EXPECT_TRUE(vfs.IsDisabledForPath("fs1://file"));
  EXPECT_THROW(vfs.PathSeparator("fs1://file"), duckdb::PermissionException);
  EXPECT_FALSE(vfs.IsDisabledForPath("fs2://file"));
  vfs.UnregisterSubSystem("fs1");
  vfs.UnregisterSubSystem("fs2");
  EXPECT_EQ(vfs.ListSubSystems(), std::vector<std::string>{"fs1"});
  vfs.SetDisabledFileSystems({"fs1", "fs2"});
  EXPECT_TRUE(vfs.SubSystemIsDisabled("fs2"));
  EXPECT_FALSE(vfs.IsDisabledForPath("fs2://file"));
  vfs.RegisterSubSystem(std::make_unique<PrefixFileSystem>("fs2"));
  EXPECT_EQ(vfs.ListSubSystems(), (std::vector<std::string>{"fs1", "fs2"}));
  EXPECT_TRUE(vfs.IsDisabledForPath("fs2://file"));
}

TEST_F(FileSystemTest, EnforceSubsystemCapacity) {
  VirtualFileSystem vfs;
  for (idx_t i = 0; i < VirtualFileSystem::MAX_SUB_SYSTEMS; ++i) {
    vfs.RegisterSubSystem(
      std::make_unique<PrefixFileSystem>(absl::StrCat("fs", i)));
  }
  EXPECT_THROW(
    vfs.RegisterSubSystem(std::make_unique<PrefixFileSystem>("one_more")),
    duckdb::InvalidInputException);
  EXPECT_EQ(vfs.ListSubSystems().size(), VirtualFileSystem::MAX_SUB_SYSTEMS);
}

class CountingGZipFileSystem final : public duckdb::GZipFileSystem {
 public:
  explicit CountingGZipFileSystem(idx_t& opens) : _opens{opens} {}

  std::unique_ptr<FileHandle> OpenCompressedFile(
    QueryContext context, std::unique_ptr<FileHandle> handle,
    bool write) final {
    ++_opens;
    return GZipFileSystem::OpenCompressedFile(context, std::move(handle),
                                              write);
  }

 private:
  idx_t& _opens;
};

TEST_F(FileSystemTest, NewestCompressionFileSystemOpensItsFiles) {
  idx_t first = 0;
  idx_t second = 0;
  VirtualFileSystem vfs;
  vfs.RegisterCompressionFilesystem(
    std::make_unique<CountingGZipFileSystem>(first));
  vfs.RegisterCompressionFilesystem(
    std::make_unique<CountingGZipFileSystem>(second));
  const auto path = (test_dir() / "newest_compression.csv.gz").string();
  vfs
    .OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                      FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                      FileCompressionType::GZIP)
    ->Close();
  vfs
    .OpenFile(path,
              FileFlags::FILE_FLAGS_READ | FileCompressionType::AUTO_DETECT)
    ->Close();
  EXPECT_EQ(first, 0);
  EXPECT_EQ(second, 2);
  vfs.RemoveFile(path, nullptr);
}

struct FakeCompressFileHandle final : FileHandle {
  FakeCompressFileHandle(FileSystem& fs, std::unique_ptr<FileHandle> file)
    : FileHandle{fs, file->GetPath(), file->GetFlags()},
      internal{std::move(file)} {}

  void Close() final { internal->Close(); }

  std::unique_ptr<FileHandle> internal;
};

class FakeCompressFileSystem final : public duckdb::CompressedFileSystem {
 public:
  std::unique_ptr<FileHandle> OpenCompressedFile(
    QueryContext, std::unique_ptr<FileHandle> handle, bool) final {
    return std::make_unique<FakeCompressFileHandle>(*this, std::move(handle));
  }

  FileCompressionType GetCompressionType() final {
    return FileCompressionType{"fake_compress"};
  }

  bool CanHandleFile(const std::string& path) final {
    return path.ends_with(".compress");
  }

  std::unique_ptr<duckdb::StreamWrapper> CreateStream() final { return {}; }
  idx_t InBufferSize() final { return 0; }
  idx_t OutBufferSize() final { return 0; }
  std::string GetName() const final { return "FakeCompress"; }
};

TEST_F(FileSystemTest, CompressionRegistrationAndLookup) {
  const auto path = (test_dir() / "fake_compression_file.compress").string();
  auto fs = FileSystem::CreateLocal();
  {
    char payload[] = "CREATE_COMPRESSED_FILE";
    auto handle = fs->OpenFile(
      path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
    handle->Write(QueryContext{}, payload, sizeof(payload) - 1, 0);
    handle->Sync();
  }
  VirtualFileSystem vfs;
  vfs.RegisterCompressionFilesystem(std::make_unique<FakeCompressFileSystem>());
  FileOpenFlags flags{FileFlags::FILE_FLAGS_READ};
  for (const auto& compression : {FileCompressionType::AUTO_DETECT,
                                  FileCompressionType{"fake_compress"}}) {
    SCOPED_TRACE(compression.ToString());
    flags.SetCompression(compression);
    auto handle = vfs.OpenFile(path, flags, nullptr);
    ASSERT_TRUE(handle);
    EXPECT_TRUE(handle->Cast<FakeCompressFileHandle>().internal);
  }
  flags.SetCompression(FileCompressionType{"nonexistent_compress"});
  EXPECT_ANY_THROW(vfs.OpenFile(path, flags, nullptr));
  fs->RemoveFile(path);
}

TEST_F(FileSystemTest, ScatteredReadReportsEachPublishedTargetOnce) {
  struct Progress final : duckdb::FileReadProgress {
    void Filled(idx_t count) final { counts.push_back(count); }
    std::vector<idx_t> counts;
  } progress;
  progress.counts.reserve(4);
  std::array<duckdb::data_t, 4> a;
  std::array<duckdb::data_t, 6> b;
  std::array<duckdb::data_t, 2> c;
  const duckdb::FileReadTarget targets[]{
    {.data = a.data(), .size = a.size()},
    {.data = nullptr, .size = 3},
    {.data = b.data(), .size = b.size()},
    {.data = c.data(), .size = c.size()},
  };
  std::array<duckdb::data_t, 15> first;
  std::array<duckdb::data_t, 15> second;
  absl::c_iota(first, 1);
  absl::c_iota(second, 101);
  duckdb::FileReadTargetWriter writer{targets, &progress};
  ASSERT_TRUE(writer.Write(first.data(), 5));
  EXPECT_TRUE(progress.counts.empty());
  writer.Reset();
  writer.Publish();
  ASSERT_TRUE(writer.Write(first.data(), 3));
  EXPECT_TRUE(progress.counts.empty());
  ASSERT_TRUE(writer.Write(first.data() + 3, 6));
  EXPECT_EQ(progress.counts, (std::vector<idx_t>{1, 2}));

  writer.Reset();
  ASSERT_TRUE(writer.Write(second.data(), second.size()));
  EXPECT_FALSE(writer.Write(second.data(), 1));
  EXPECT_EQ(writer.Written(), 15);
  EXPECT_EQ(progress.counts, (std::vector<idx_t>{1, 2}));
  EXPECT_EQ(a, (decltype(a){1, 2, 3, 4}));
  EXPECT_EQ(b, (decltype(b){108, 109, 110, 111, 112, 113}));
  EXPECT_EQ(c, (decltype(c){114, 115}));
  writer.Reset();
  writer.Publish();
  ASSERT_TRUE(writer.Write(first.data(), first.size()));
  EXPECT_EQ(progress.counts, (std::vector<idx_t>{1, 2, 3, 4}));
  const decltype(b) expected{8, 9, 10, 11, 12, 13};
  EXPECT_EQ(b, expected);
  EXPECT_EQ(c, (decltype(c){14, 15}));

  auto db = tests::NewInstance();
  duckdb::Connection con{db};
  duckdb::ClientContextFileOpener opener{*con.context};
  auto fs = FileSystem::CreateLocal();
  VirtualFileSystem vfs;
  TestOpenerFileSystem opened{vfs, opener};
  const auto path = (test_dir() / "streamed_read.bin").string();
  {
    auto handle = fs->OpenFile(path, FileFlags::FILE_FLAGS_WRITE |
                                       FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
    handle->Write(QueryContext{}, first.data(), first.size(), 0);
  }
  progress.counts.clear();
  FileSystem* systems[]{fs.get(), &vfs, &opened};
  for (auto* system : systems) {
    auto handle = system->OpenFile(path, FileFlags::FILE_FLAGS_READ);
    b.fill(0);
    system->ReadStreamed(*handle, targets, 0, progress);
    EXPECT_EQ(b, expected);
  }
  EXPECT_TRUE(progress.counts.empty());
  fs->RemoveFile(path);
}

}  // namespace
