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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#ifndef _WIN32
#include <sys/stat.h>
#include <unistd.h>
#endif

#include <array>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/runtime/query_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "tests/iresearch/io/files/file_system_test_utils.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::FileExistence;
using duckdb::FileFlags;
using duckdb::FileHandle;
using duckdb::FileSystem;
using duckdb::QueryContext;
using tests::CreateDummyFile;

class LocalPathTest : public TestBase {
 protected:
  std::unique_ptr<FileSystem> _fs = FileSystem::CreateLocal();

  std::string Directory(const char* name) {
    auto directory = (test_dir() / name).string();
    _fs->CreateDirectory(directory);
    return directory;
  }

  void Check(const std::string& path, const std::string& equivalent) const {
    SCOPED_TRACE(path);
    SCOPED_TRACE(equivalent);
    const auto canonical = _fs->CanonicalizePath(path);
    EXPECT_EQ(canonical, _fs->CanonicalizePath(equivalent));
    if (!_fs->IsPathAbsolute(path)) {
      const auto cwd = _fs->GetWorkingDirectory();
      const auto absolute = _fs->CanonicalizePath(_fs->JoinPath(cwd, path));
      EXPECT_EQ(absolute,
                _fs->CanonicalizePath(_fs->JoinPath(cwd, equivalent)));
      EXPECT_EQ(absolute, canonical);
    }
  }
};

TEST_F(LocalPathTest, Canonicalization) {
  Check("src/./common", "src/common");
  Check("src/../common", "common");
  Check("src/common/..", "src");
  Check("./src", "src");
  Check("src/.", "src");
  Check("src/common/../../CMakeLists.txt", "CMakeLists.txt");
  Check("src/./common/./CMakeLists.txt", "src/common/CMakeLists.txt");
  Check("./././src", "src");
  Check("src/common/../../../CMakeLists.txt", "../CMakeLists.txt");
  Check("src//common", "src/common");
  Check("src///common", "src/common");
  Check("src/common/", "src/common");
  Check("src/common//", "src/common");
  Check(".", ".");
  Check("..", "..");
  Check("", "");
  Check("/", "/");
  Check("src", "src");
  Check("src/./common/../CMakeLists.txt/./qux/..", "src/CMakeLists.txt");
  Check("./src/../common/./CMakeLists.txt", "common/CMakeLists.txt");
  Check("a/b/c/../../d/e/../f", "a/d/f");
#ifdef _WIN32
  const auto drive = _fs->GetWorkingDirectory().front();
  const auto check_drive = [&](std::string path, std::string equivalent) {
    for (auto* entry : {&path, &equivalent}) {
      const auto pos = entry->find("C:");
      if (pos != std::string::npos) {
        (*entry)[pos] = drive;
      }
    }
    Check(path, equivalent);
  };
  Check("src\\common", "src/common");
  Check("src\\..\\common", "common");
  Check("src/common\\CMakeLists.txt", "src\\common\\CMakeLists.txt");
  check_drive("C:\\src\\common", "C:\\src\\common");
  check_drive("C:\\src\\..\\common", "C:\\common");
  check_drive("C:src", "src");
  check_drive("C:src\\..\\file", "file");
  check_drive("C:", ".");
  check_drive("C:\\", "\\\\?\\C:\\");
  check_drive("C:\\..\\common", "C:\\common");
  Check("Z:file", "Z:\\file");
  Check("Z:\\src\\..\\common", "Z:\\common");
  Check("Z:\\..\\common", "Z:\\common");
  Check("\\\\server\\share", "\\\\server\\share");
  Check("\\\\server\\share\\src\\..\\common", "\\\\server\\share\\common");
#else
  Check("//src/common", "/src/common");
#endif
}

#ifndef _WIN32
TEST_F(LocalPathTest, CanonicalizesAPathWhoseRootFolderIsMissing) {
  struct Case {
    std::string_view input;
    std::string_view expected;
  };
  constexpr Case kCases[]{
    {"/serenedb_missing/a", "/serenedb_missing/a"},
    {"/serenedb_missing//a/./b/", "/serenedb_missing/a/b"},
    {"/serenedb_missing/a/../b", "/serenedb_missing/b"},
    {"/../../serenedb_missing", "/serenedb_missing"},
  };
  for (const auto& test : kCases) {
    EXPECT_EQ(_fs->CanonicalizePath(std::string{test.input}), test.expected);
  }
}

TEST_F(LocalPathTest, DistinguishesMissingFilesFromSymlinkLoops) {
  const auto dir = Directory("existence_checks");
  const auto file = _fs->JoinPath(dir, "file");
  CreateDummyFile(file);
  const auto missing = _fs->JoinPath(dir, "missing");
  EXPECT_EQ(_fs->TryFileExists(file), FileExistence::EXISTS);
  EXPECT_EQ(_fs->TryDirectoryExists(dir), FileExistence::EXISTS);
  EXPECT_EQ(_fs->TryFileExists(missing), FileExistence::MISSING);
  EXPECT_EQ(_fs->TryFileExists(_fs->JoinPath(file, "below_a_file")),
            FileExistence::MISSING);
  EXPECT_EQ(_fs->TryFileExists(dir), FileExistence::MISSING);
  EXPECT_EQ(_fs->TryDirectoryExists(file), FileExistence::MISSING);
  EXPECT_FALSE(_fs->IsPipe(missing));

  const auto loop = _fs->JoinPath(dir, "loop");
  std::filesystem::create_symlink("loop", loop);
  irs::pg::SqlErrorData error;
  ASSERT_EQ(_fs->TryFileExists(loop, nullptr, &error), FileExistence::UNKNOWN);
  EXPECT_TRUE(error.errmsg.contains(loop)) << error.errmsg;
  const auto expect_loop = [&](auto probe) {
    try {
      probe();
      FAIL() << "symlink loop accepted";
    } catch (const irs::SqlException& ex) {
      EXPECT_EQ(ex.Message(), error.errmsg);
      EXPECT_EQ(ex.Code(), irs::pg::ErrcodeForFileAccess(ELOOP));
    }
  };
  expect_loop([&] { _fs->FileExists(loop); });
  expect_loop([&] { _fs->DirectoryExists(loop); });
  expect_loop([&] { _fs->IsPipe(loop); });
  _fs->RemoveDirectory(dir);
  EXPECT_FALSE(_fs->DirectoryExists(dir));
}

TEST_F(LocalPathTest, CanonicalizesAPathAsTheSystemOpensIt) {
  const auto root = _fs->CanonicalizePath(Directory("canonicalize_links"));
  const std::filesystem::path allowed{root + "/allowed"};
  std::filesystem::create_directories(allowed / "a\\b");
  std::filesystem::create_directories(root + "/other/dir");
  std::filesystem::create_directory_symlink(root + "/other/dir",
                                            allowed / "link");
  CreateDummyFile(root + "/other/file");
  struct Case {
    std::string_view input;
    std::string_view expected;
  };
  constexpr Case kCases[]{
    {"/allowed/link/file", "/other/dir/file"},
    {"/allowed/link/../file", "/other/file"},
    {"/allowed/link/../missing", "/other/missing"},
    {"/allowed/link/../../missing", "/missing"},
    {"/allowed/link/missing/../file", "/other/dir/file"},
    {"/allowed/a\\b/../file", "/allowed/file"},
    {"/allowed/a\\b/../../file", "/file"},
    {"/allowed/missing/../file", "/allowed/file"},
  };
  for (const auto& test : kCases) {
    EXPECT_EQ(_fs->CanonicalizePath(absl::StrCat(root, test.input)),
              absl::StrCat(root, test.expected));
  }
  _fs->RemoveDirectory(root);
}

TEST_F(LocalPathTest, TryRemoveFileReportsWhetherItRemovedAFile) {
  const auto dir = Directory("try_remove_file");
  const auto file = _fs->JoinPath(dir, "file");
  CreateDummyFile(file);
  EXPECT_FALSE(_fs->TryRemoveFile(_fs->JoinPath(file, "below_a_file")));
  EXPECT_TRUE(_fs->TryRemoveFile(file));
  EXPECT_FALSE(_fs->FileExists(file));
  EXPECT_FALSE(_fs->TryRemoveFile(file));
  _fs->RemoveDirectory(dir);
}

TEST_F(LocalPathTest, RemovesSymlinksWithoutFollowingThem) {
  const auto target = Directory("remove_symlinks_target");
  const auto dir = Directory("remove_symlinks");
  const auto kept = _fs->JoinPath(target, "kept");
  CreateDummyFile(kept);
  std::filesystem::create_directory_symlink(std::filesystem::absolute(target),
                                            _fs->JoinPath(dir, "directory"));
  std::filesystem::create_symlink("missing", _fs->JoinPath(dir, "dangling"));
  std::filesystem::create_symlink("loop", _fs->JoinPath(dir, "loop"));
  _fs->RemoveDirectory(dir);
  EXPECT_FALSE(_fs->DirectoryExists(dir));
  EXPECT_TRUE(_fs->FileExists(kept));
  _fs->RemoveDirectory(target);
}

TEST_F(LocalPathTest, StrictListingReportsUnreadableEntries) {
  const auto root = Directory("list_files_strict");
  const auto file = _fs->JoinPath(root, "file");
  CreateDummyFile(file);
  const auto loop = _fs->JoinPath(root, "loop");
  std::filesystem::create_symlink("loop", loop);
  std::vector<std::string> listed;
  const auto list = [&](const std::string& directory, bool strict,
                        bool recursive) {
    duckdb::ListFilesOptions options;
    options.strict = strict;
    options.recursive = recursive;
    listed.clear();
    return _fs->ListFiles(
      directory,
      [&](duckdb::OpenFileInfo& info) { listed.push_back(info.path); }, nullptr,
      options);
  };
  ASSERT_TRUE(list(root, false, false));
  EXPECT_EQ(listed, std::vector<std::string>{"file"});
  EXPECT_THROW(list(root, true, false), irs::IoError);
  EXPECT_THROW(list(root, true, true), irs::IoError);
  EXPECT_FALSE(list(loop, false, false));
  EXPECT_THROW(list(loop, true, false), irs::IoError);
  EXPECT_FALSE(list(_fs->JoinPath(root, "missing"), true, false));
  EXPECT_FALSE(list(_fs->JoinPath(file, "below_a_file"), true, false));
  _fs->RemoveFile(loop);
  ASSERT_TRUE(list(root, true, true));
  EXPECT_EQ(listed, std::vector<std::string>{"file"});
  _fs->RemoveDirectory(root);
}

TEST_F(LocalPathTest, RemovesFilesAfterAnErrorBeforeReportingIt) {
  const auto dir = Directory("remove_files_past_a_failure");
  const auto first = _fs->JoinPath(dir, "first");
  const auto last = _fs->JoinPath(dir, "last");
  CreateDummyFile(first);
  CreateDummyFile(last);
  const auto loop = _fs->JoinPath(dir, "loop");
  std::filesystem::create_symlink("loop", loop);
  EXPECT_THROW(
    _fs->RemoveFiles({first, _fs->JoinPath(loop, "below_a_loop"), last}),
    irs::IoError);
  EXPECT_FALSE(_fs->FileExists(first));
  EXPECT_FALSE(_fs->FileExists(last));
  _fs->RemoveDirectory(dir);
}

TEST_F(LocalPathTest, StrictRecursiveRemovalReportsPermissionDenied) {
  const auto dir = (test_dir() / "remove_directory_strict").string();
  const auto sub = _fs->JoinPath(dir, "sub");
  _fs->CreateDirectoriesRecursive(sub);
  const auto file = _fs->JoinPath(sub, "file");
  CreateDummyFile(file);

  duckdb::RemoveDirectoryOptions options;
  options.mode = duckdb::RemoveDirectoryMode::RECURSIVE;
  // Root can unlink files in a read-only directory. The missing-path and
  // successful-removal checks apply to every user.
  if (geteuid() != 0) {
    ASSERT_EQ(chmod(sub.c_str(), 0500), 0);
    absl::Cleanup writable = [&] { EXPECT_EQ(chmod(sub.c_str(), 0700), 0); };
    ASSERT_FALSE(_fs->RemoveDirectoryExtended(dir, options));
    options.strict = true;
    try {
      _fs->RemoveDirectoryExtended(dir, options);
      FAIL() << "removed a file in a read-only directory";
    } catch (const irs::InsufficientPrivilege& error) {
      EXPECT_TRUE(error.Message().contains(std::strerror(EACCES)))
        << error.Message();
    }
    EXPECT_TRUE(_fs->FileExists(file));
  }
  options.strict = true;
  EXPECT_FALSE(
    _fs->RemoveDirectoryExtended(_fs->JoinPath(dir, "missing"), options));
  EXPECT_TRUE(_fs->RemoveDirectoryExtended(dir, options));
  EXPECT_FALSE(_fs->DirectoryExists(dir));
}
#endif

TEST_F(LocalPathTest, ResolvesDirectoryAndFileSymlinks) {
  const auto real_dir = Directory("real_dir");
  const auto fake_dir = test_dir() / "fake_dir";
  const auto real_file = _fs->JoinPath(real_dir, "real_file");
  tests::CreateDummyFile(real_file);
  ASSERT_TRUE(_fs->FileExists(real_file));
  std::filesystem::create_directory_symlink(std::filesystem::absolute(real_dir),
                                            fake_dir);
  std::filesystem::create_symlink(std::filesystem::absolute(real_file),
                                  fake_dir / "fake_file");

  const auto check = [&](const char* path, const char* equivalent) {
    Check((test_dir() / path).string(), (test_dir() / equivalent).string());
  };
  check("fake_dir", "real_dir");
  check("fake_dir/file", "real_dir/file");
  check("fake_dir/real_file", "real_dir/real_file");
  check("./real_dir/.././fake_dir/.//file", "real_dir/file");
  check("fake_dir/fake_file", "real_dir/real_file");
  check("real_dir/.././fake_dir/././fake_file", "././real_dir/././real_file");
}

TEST_F(LocalPathTest, OpenHandleSurvivesDeletion) {
  const auto path = (test_dir() / "concurrent_delete_test_file").string();
  char payload[] = "DELETE_WHILE_OPEN_CONTENT";
  constexpr size_t kSize = sizeof(payload) - 1;
  {
    auto writer = _fs->OpenFile(
      path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
    writer->Write(QueryContext{}, payload, kSize, 0);
    writer->Sync();
  }
  ASSERT_TRUE(_fs->FileExists(path));
  {
    auto reader = _fs->OpenFile(path, FileFlags::FILE_FLAGS_READ);
    _fs->RemoveFile(path);
    EXPECT_FALSE(_fs->FileExists(path));
    std::array<char, kSize> bytes;
    reader->Read(QueryContext{}, bytes.data(), bytes.size(), 0);
    EXPECT_EQ(std::string_view(bytes.data(), bytes.size()), payload);
  }
  EXPECT_FALSE(_fs->FileExists(path));
}

TEST_F(LocalPathTest, MoveOverOpenFilePreservesTheExistingHandle) {
  const auto source = (test_dir() / "move_over_open_file_source").string();
  const auto target = (test_dir() / "move_over_open_file_target").string();
  char source_data[] = "source";
  char target_data[] = "target";
  const auto write = [&](const std::string& path, auto& data) {
    auto handle = _fs->OpenFile(
      path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
    ASSERT_EQ(handle->Write(data, sizeof(data) - 1), sizeof(data) - 1);
  };
  const auto check = [](FileHandle& handle, const auto& data) {
    std::array<char, sizeof(data) - 1> bytes;
    ASSERT_EQ(handle.Read(bytes.data(), bytes.size()), bytes.size());
    EXPECT_EQ(std::string_view(bytes.data(), bytes.size()), data);
  };
  _fs->TryRemoveFile(source);
  _fs->TryRemoveFile(target);
  ASSERT_NO_FATAL_FAILURE(write(source, source_data));
  ASSERT_NO_FATAL_FAILURE(write(target, target_data));
  auto open_target = _fs->OpenFile(target, FileFlags::FILE_FLAGS_READ);
  _fs->MoveFile(source, target);
  EXPECT_FALSE(_fs->FileExists(source));
  ASSERT_TRUE(_fs->FileExists(target));
  check(*open_target, target_data);
  check(*_fs->OpenFile(target, FileFlags::FILE_FLAGS_READ), source_data);
  open_target.reset();
  _fs->RemoveFile(target);
}

}  // namespace
