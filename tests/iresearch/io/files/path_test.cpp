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
#include <absl/strings/str_replace.h>

#include <array>
#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/runtime/files.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::FileSystem;
using duckdb::Path;
using duckdb::RuntimeFileSystem;

class FilePathTest : public TestBase {};

void ExpectNativePath(std::string_view actual, std::string_view expected) {
#if defined(_WIN32)
  const auto native = [](std::string_view path) {
    return absl::StrReplaceAll(path, {{"/", "\\"}});
  };
  EXPECT_EQ(native(actual), native(expected));
#else
  EXPECT_EQ(actual, expected);
#endif
}

TEST_F(FilePathTest, ParsedFields) {
  struct Fields {
    std::string_view input;
    std::string_view scheme;
    std::string_view authority;
    std::string_view anchor;
    std::string_view path;
    bool absolute;
  };
  constexpr Fields kCases[]{
    {"a/b", "", "", "", "a/b", false},
    {"/..////a/./b/../c", "", "", "/", "a/c", true},
    {"file:/a/b", "file:", "", "/", "a/b", true},
    {"file://localhost/a/b", "file://", "localhost", "/", "a/b", true},
    {"file:///a/b", "file://", "", "/", "a/b", true},
    {"file://LOCALHOST/a/b", "file://", "LOCALHOST", "/", "a/b", true},
#if defined(_WIN32)
    {R"(c:..\foo)", "", "", "C:", R"(..\foo)", false},
    {R"(c:\..\foo)", "", "", R"(C:\)", "foo", true},
#endif
    {"az://container/b/c", "az://", "container", "/", "b/c", true},
#if defined(_WIN32)
    {R"(\\foo\bar)", R"(\\)", R"(foo\bar)", R"(\)", "", true},
#endif
  };
  for (const auto& test : kCases) {
    SCOPED_TRACE(test.input);
    const auto path = Path::FromString(test.input);
    EXPECT_EQ(path.GetScheme(), test.scheme);
    EXPECT_EQ(path.GetAuthority(), test.authority);
    EXPECT_EQ(path.GetAnchor(), test.anchor);
    EXPECT_EQ(path.GetPath(), test.path);
    EXPECT_EQ(path.IsAbsolute(), test.absolute);
  }
#if defined(_WIN32)
  EXPECT_ANY_THROW(Path::FromString(R"(\\\\ab)"));
  EXPECT_ANY_THROW(Path::FromString(R"(\\foo\)"));
  EXPECT_ANY_THROW(Path::FromString(R"(\\foo\\)"));
#endif
}

TEST_F(FilePathTest, FromStringRoundTrips) {
  struct RoundTrip {
    std::string_view input;
    std::string_view expected;
    bool fails = false;
  };
  constexpr RoundTrip kCases[]{
    {"", "."},
    {"a", "a"},
    {"a/b", "a/b"},
    {".", "."},
    {"..", ".."},
    {"/", "/"},
    {"/a", "/a"},
    {"/a/b", "/a/b"},
    {"/a/b/", "/a/b/"},
    {R"(a\b)", "a/b"},
    {R"(/a\b\c)", "/a/b/c"},
    {R"(/data\csv\*.csv)", "/data/csv/*.csv"},
    {"foo/bar://baz", "foo/bar:/baz"},
    {"/foo/bar://baz", "/foo/bar:/baz"},
#if defined(_WIN32)
    {"C:", "C:"},
    {"c:b", "C:b"},
    {"c:/b", "C:/b"},
#endif
    {"file:/", "file:/"},
    {"file:/a", "file:/a"},
    {"file:/a/b", "file:/a/b"},
    {"file://localhost", "file://localhost/"},
    {"file://localhost/", "file://localhost/"},
    {"file://localhost/a", "file://localhost/a"},
    {"file://localhost/a/b", "file://localhost/a/b"},
    {"file://otherhost/a/b", "", true},
    {"file://otherhost", "", true},
    {"file://", "", true},
    {"file:///", "file:///"},
    {"file:///a", "file:///a"},
    {"file:///a/b", "file:///a/b"},
#if defined(_WIN32)
    {"file:/c:/b", "file:/C:/b"},
    {"file://localhost/c://b", "file://localhost/C:/b"},
    {"file:///c:///b", "file:///C:/b"},
    {"file://localhost//c://b", "file://localhost/c:/b"},
    {"file://localhost/c://localhost/b", "file://localhost/C:/localhost/b"},
#endif
    {"S3://bucket/bar/baz", "s3://bucket/bar/baz"},
    {"s3://bucket/bar/baz", "s3://bucket/bar/baz"},
    {"s3://bucket/bar/../baz", "s3://bucket/baz"},
    {"s3://bucket/..", "s3://bucket/"},
    {"s3://bucket/../..", "s3://bucket/"},
    {"s3://bucket/c:/B/", "s3://bucket/c:/B/"},
  };
  for (const auto& test : kCases) {
    SCOPED_TRACE(test.input);
    if (test.fails) {
      EXPECT_ANY_THROW(Path::FromString(test.input).ToString());
    } else {
      ExpectNativePath(Path::FromString(test.input).ToString(), test.expected);
    }
  }
}

TEST_F(FilePathTest, JoinPaths) {
  struct Join {
    std::string_view base;
    std::string_view next;
    std::string_view expected;
    bool fails = false;
  };
  constexpr Join kCases[]{
    {"", "", "."},
    {"", ".", "."},
    {".", "", "."},
    {".", ".", "."},
    {"", "a", "a"},
    {"a", "", "a"},
    {"a", "b", "a/b"},
    {"/.", ".", "/"},
    {"/", "a", "/a"},
    {"/a", "", "/a"},
    {"/a", "b", "/a/b"},
    {"/", "/a", "/a"},
    {"/", "/a/b/c", "/a/b/c"},
    {"/a", "/a", "/a"},
    {"/a", "/a/b", "/a/b"},
    {"/a", "/", "", true},
    {"/a", "/b", "", true},
    {"dir//sub/", "./file", "dir/sub/file"},
    {"dir/sub", "../sibling", "dir/sibling"},
    {"dir///", "nested///child", "dir/nested/child"},
    {"/", "./..", "/"},
    {"", "./..", ".."},
    {"..", "a/..", ".."},
    {"..", "../a", "../../a"},
    {"./..", "./..", "../.."},
    {"a/bar", "..", "a"},
    {"a/bar", "../..", "."},
    {"a/bar", "../../..", ".."},
    {"./a/././b/./", "././c/././", "a/b/c/"},
    {"dir/sub/..", "sibling", "dir/sibling"},
    {"./dir/sub/..", "sibling", "dir/sibling"},
    {"./dir/sub/./..", "sibling", "dir/sibling"},
    {"dir/..", "../..", "../.."},
    {"/usr/local", "../..", "/"},
    {"/", "usr/local", "/usr/local"},
    {"/usr/local", "../../..", "/"},
    {"dir", "/abs/path", "", true},
    {"/fo", "/foobar", "", true},
    {"/foo/proto://bar", "a", "/foo/proto:/bar/a"},
    {"file:/", "", "file:/"},
    {"file:/", "../..", "file:/"},
    {"file:/", "bin", "file:/bin"},
    {"file:/usr", "", "file:/usr"},
    {"file:/usr", "bin", "file:/usr/bin"},
    {"file:/usr/local", "../bin", "file:/usr/bin"},
    {"file://localhost/usr", "../bin", "file://localhost/bin"},
    {"file://localhost/usr/local", "../bin", "file://localhost/usr/bin"},
    {"file:///usr/local", "../bin", "file:///usr/bin"},
    {"s3://host", "bar/baz", "s3://host/bar/baz"},
    {"s3://host", "..", "s3://host/"},
    {"s3://host", "../..", "s3://host/"},
    {"/usr/local", "/var/log", "", true},
    {"s3://foo", "/foo/bar/baz", "", true},
    {"s3://foo", "az://foo", "", true},
    {"s3://b/foo", "s3://b/foobar", "", true},
    {"s3://BUCKET/foo", "s3://bucket/foo/bar", "", true},
    {"s3://bucket/FOO", "s3://bucket/foo/bar", "", true},
    {"file:/usr", "file:/usr/local", "file:/usr/local"},
    {"file://localhost/usr", "file://localhost/usr/local",
     "file://localhost/usr/local"},
    {"file:///usr", "file:///usr/local", "file:///usr/local"},
    {"s3://bucket/a", "s3://bucket/a/b", "s3://bucket/a/b"},
    {"s3://bucket/a", "s3://bucket/a", "s3://bucket/a"},
    {"S3://bucket/a", "s3://bucket/a/b", "s3://bucket/a/b"},
#if defined(_WIN32)
    {R"(C:\)", R"(..)", R"(C:\)"},
    {R"(C:\)", R"(..\..)", R"(C:\)"},
    {R"(C:\)", "system32", R"(C:\system32)"},
    {"C:", "system32", "C:system32"},
    {"C:relpath", "sub", R"(C:relpath\sub)"},
    {"C:relpath", R"(..\sib)", "C:sib"},
    {R"(C:\foo)", R"(D:\bar)", "", true},
    {R"(C:\foo)", R"(D:bar)", "", true},
    {R"(C:foo)", R"(D:bar)", "", true},
    {R"(C:\foo)", R"(D:\foo\bar)", "", true},
    {R"(\\server\share)", R"(sub)", R"(\\server\share\sub)"},
    {R"(\\?\UNC\server\share)", R"(sub\.\dir)",
     R"(\\?\UNC\server\share\sub\dir)"},
    {R"(\\?\c:\sub)", R"(dir)", R"(\\?\C:\sub\dir)"},
    {R"(\\server\share)", R"(..\sibling)", R"(\\server\share\sibling)"},
    {R"(C:\FOO)", R"(C:\foo\bar)", R"(C:\foo\bar)"},
    {"C:/FOO", "C:/foo/bar", "C:/foo/bar"},
    {R"(\\Server\Share\foo)", R"(\\server\share\foo\bar)",
     R"(\\Server\Share\foo\bar)"},
#endif
  };
  for (const auto& test : kCases) {
    SCOPED_TRACE(test.base);
    SCOPED_TRACE(test.next);
    const auto joined = [&] {
      return Path::FromString(test.base)
        .Join(std::string{test.next})
        .ToString();
    };
    if (test.fails) {
      EXPECT_ANY_THROW(joined());
    } else {
      ExpectNativePath(joined(), test.expected);
    }
  }
}

TEST_F(FilePathTest, AttributesAndTrailingSeparators) {
  struct Attributes {
    std::string_view input;
    bool absolute;
    bool local;
  };
  constexpr Attributes kPaths[]{
    {"", false, true},
    {"a/b", false, true},
    {"/", true, true},
    {"/a/b", true, true},
    {"file:/a/b", true, true},
    {"file:///a/b", true, true},
    {"s3://bucket/foo", true, false},
    {"az://container/foo", true, false},
    {"http://host/path", true, false},
#if defined(_WIN32)
    {R"(C:\foo)", true, true},
    {R"(C:foo)", false, true},
    {R"(\\server\share)", true, false},
    {R"(\\?\C:\foo)", true, true},
#endif
  };
  for (const auto& test : kPaths) {
    SCOPED_TRACE(test.input);
    const auto path = Path::FromString(test.input);
    EXPECT_EQ(path.IsAbsolute(), test.absolute);
    EXPECT_EQ(path.IsLocal(), test.local);
  }

  struct Trailing {
    std::string_view input;
    bool expected;
  };
  constexpr Trailing kTrailing[]{
    {"", false},         {"foo/bar", false},   {"foo/bar/", true},
    {"/", true},         {"/a/b", false},      {"/a/b/", true},
    {"s3://b/p", false}, {"s3://b/p/", true},
#if defined(_WIN32)
    {"C:/", true},       {"C:/foo", false},    {"C:/foo/", true},
    {R"(C:\)", true},    {R"(C:\foo)", false}, {R"(C:\foo\)", true},
#endif
  };
  for (const auto& test : kTrailing) {
    SCOPED_TRACE(test.input);
    EXPECT_EQ(Path::FromString(test.input).HasTrailingSeparator(),
              test.expected);
  }

  for (const auto input : {"/", "/foo/bar/", "/foo/bar"}) {
    ExpectNativePath(Path::FromString(input).ToString(), input);
  }
  EXPECT_EQ(Path::FromString("s3://bucket/a/b/").ToString(),
            "s3://bucket/a/b/");
#if defined(_WIN32)
  EXPECT_EQ(Path::FromString("C:/").ToString(), "C:/");
  ExpectNativePath(Path::FromString("C:/foo/").ToString(), "C:/foo/");
#endif

  EXPECT_TRUE(Path::FromString("a/b").Join("c/").HasTrailingSeparator());
  EXPECT_FALSE(Path::FromString("a/b").Join("c").HasTrailingSeparator());
  ExpectNativePath(Path::FromString("a/b/").Join("c/").ToString(), "a/b/c/");
  ExpectNativePath(Path::FromString("a/b/").Join("c").ToString(), "a/b/c");

  for (const auto input : {"/foo/bar/", "foo/bar/", "s3://b/p/"}) {
    EXPECT_EQ(Path::FromString(input).GetTrailingSeparator(), "/") << input;
  }
  for (const auto input :
       {"/foo/bar", "foo/bar", "s3://b/p", "/", "", "s3://b/"}) {
    EXPECT_EQ(Path::FromString(input).GetTrailingSeparator(), "") << input;
  }
#if defined(_WIN32)
  ExpectNativePath(Path::FromString(R"(C:\foo\)").GetTrailingSeparator(), "/");
  EXPECT_EQ(Path::FromString(R"(C:\)").GetTrailingSeparator(), "");
#endif
}

TEST_F(FilePathTest, ParentAndMultiPartJoins) {
  const auto parent = Path::FromString("..");
  EXPECT_EQ(parent.Parent().ToString(), "../..");
  EXPECT_EQ(parent.Join("..").ToString(), "../..");

  const auto child = Path::FromString("../a");
  EXPECT_EQ(child.Parent().ToString(), "..");
  EXPECT_EQ(child.Join("..").ToString(), "..");

  const auto base = Path::FromString("a");
  EXPECT_EQ(base.Join("b").ToString(), "a/b");
  EXPECT_EQ(base.Join("b", "c").ToString(), "a/b/c");
  EXPECT_EQ(base.Join("b", "c", "d").ToString(), "a/b/c/d");
  EXPECT_EQ(base.Join(std::vector<std::string>{}).ToString(), "a");
  EXPECT_EQ(base.Join(std::vector<std::string>{"b"}).ToString(), "a/b");
  EXPECT_EQ(base.Join(std::vector<std::string>{"b", "c"}).ToString(), "a/b/c");
}

TEST_F(FilePathTest, FromStringStopsAtTheEndOfTheView) {
  constexpr std::string_view kText = "s3://bucket/a/b and more/";
  const auto remote = Path::FromString(kText.substr(0, 15));
  EXPECT_EQ(remote.ToString(), "s3://bucket/a/b");
  EXPECT_TRUE(remote.IsRemote());
  EXPECT_FALSE(remote.HasTrailingSeparator());

  constexpr std::string_view kLocal = "/x/y/../z/tail";
  EXPECT_EQ(Path::FromString(kLocal.substr(0, 9)).ToString(), "/x/z");
}

#if defined(_WIN32)
TEST_F(FilePathTest, CanonicalWindowsWorkingDirectory) {
  const auto fs = FileSystem::CreateLocal();
  const auto canonical =
    fs->CanonicalizePath(FileSystem::GetWorkingDirectory());
  ASSERT_FALSE(canonical.starts_with("\\\\"));
}

std::string GeneratedName(size_t length, bool directories = false) {
  std::string result;
  result.resize_and_overwrite(length, [length, directories](char* out, size_t) {
    for (size_t i = 0; i < length; ++i) {
      out[i] = directories && i > 0 && i % 16 == 0
                 ? '\\'
                 : static_cast<char>('a' + i % 26);
    }
    return length;
  });
  EXPECT_EQ(result.size(), length);
  return result;
}

TEST_F(FilePathTest, WindowsLongPaths) {
  using duckdb::FileFlags;

  constexpr size_t kMaxDirectoryLength = 247;
  constexpr size_t kWorkingDirectoryLength = 240;
  auto fs = FileSystem::CreateLocal();
  // TestBase already supplies an absolute path. It must leave space for
  // the generated suffix within the 240-byte working directory.
  const auto root = FileSystem::JoinPath(test_dir().string(), "test_long_path");
  ASSERT_LT(root.size(), kMaxDirectoryLength - 1);
  ASSERT_LT(root.size(), kWorkingDirectoryLength);
  fs->CreateDirectory(root);

  const auto work = FileSystem::JoinPath(
    root, GeneratedName(kWorkingDirectoryLength - root.size() - 1, true));
  ASSERT_EQ(work.size(), kWorkingDirectoryLength);
  fs->CreateDirectoriesRecursive(work);
  ASSERT_TRUE(fs->DirectoryExists(work));

  const auto write_foo = [&](const std::string& path) {
    std::array<char, 3> bytes{'f', 'o', 'o'};
    auto file = fs->OpenFile(path, FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
                                     FileFlags::FILE_FLAGS_WRITE);
    file->Write(bytes.data(), bytes.size());
    file->Close();
  };

  for (size_t i = 1; i < 32; ++i) {
    SCOPED_TRACE(i);
    const auto path =
      FileSystem::JoinPath(work, absl::StrCat("f_", GeneratedName(i)));
    write_foo(path);
    ASSERT_TRUE(fs->FileExists(path));
    fs->RemoveFile(path);
    ASSERT_FALSE(fs->FileExists(path));
  }
  for (size_t i = 1; i < 32; ++i) {
    SCOPED_TRACE(i);
    const auto path =
      FileSystem::JoinPath(work, absl::StrCat("d_", GeneratedName(i)));
    fs->CreateDirectory(path);
    ASSERT_TRUE(fs->DirectoryExists(path));
    fs->RemoveDirectory(path);
    ASSERT_FALSE(fs->DirectoryExists(path));
  }

  const auto source =
    FileSystem::JoinPath(work, absl::StrCat("move_src_", GeneratedName(32)));
  write_foo(source);
  ASSERT_TRUE(fs->FileExists(source));
  const auto destination =
    FileSystem::JoinPath(work, absl::StrCat("move_dest_", GeneratedName(32)));
  fs->MoveFile(source, destination);
  ASSERT_FALSE(fs->FileExists(source));
  ASSERT_TRUE(fs->FileExists(destination));
  {
    auto file = fs->OpenFile(destination, FileFlags::FILE_FLAGS_READ);
    std::array<char, 3> bytes;
    const auto read = file->Read(bytes.data(), bytes.size());
    file->Close();
    ASSERT_EQ(read, 3);
    ASSERT_EQ(std::string_view(bytes.data(), bytes.size()), "foo");
  }

  const auto long_dir =
    FileSystem::JoinPath(work, absl::StrCat("long_dir_", GeneratedName(32)));
  fs->CreateDirectory(long_dir);
  ASSERT_TRUE(fs->DirectoryExists(long_dir));
  const auto dir1 = absl::StrCat(long_dir, "/dir1");
  const auto dir2 = absl::StrCat(long_dir, "/dir1/.//..\\dir2");
  const auto clean = FileSystem::JoinPath(long_dir, "dir2");
  const auto file1 = absl::StrCat(dir2, "/file1");
  fs->CreateDirectory(dir1);
  ASSERT_TRUE(fs->DirectoryExists(dir1));
  fs->CreateDirectory(dir2);
  ASSERT_TRUE(fs->DirectoryExists(dir2));
  ASSERT_TRUE(fs->DirectoryExists(clean));
  write_foo(file1);
  ASSERT_TRUE(fs->FileExists(file1));

  const auto path =
    FileSystem::JoinPath(work, absl::StrCat("prefix_dir_", GeneratedName(32)));
  const auto prefixed = absl::StrCat("\\\\?\\", path);
  fs->CreateDirectory(prefixed);
  ASSERT_TRUE(fs->DirectoryExists(prefixed));
  ASSERT_TRUE(fs->DirectoryExists(path));
  fs->RemoveDirectory(work);
}
#endif

TEST_F(FilePathTest, JoinPathKeepsRemoteQueryAtTheEnd) {
  ASSERT_EQ(
    FileSystem::JoinPath("s3://bucket/dir?s3_sse_c_key=abc", "file.parquet"),
    "s3://bucket/dir/file.parquet?s3_sse_c_key=abc");
  const auto hive_dir =
    FileSystem::JoinPath("s3://bucket/dir?s3_sse_c_key=abc", "part=7");
  ASSERT_EQ(hive_dir, "s3://bucket/dir/part=7?s3_sse_c_key=abc");
  ASSERT_EQ(FileSystem::JoinPath(hive_dir, "data_0.parquet"),
            "s3://bucket/dir/part=7/data_0.parquet?s3_sse_c_key=abc");
  ASSERT_EQ(FileSystem::JoinPath("s3://bucket/dir", "file.parquet"),
            "s3://bucket/dir/file.parquet");
  ASSERT_EQ(FileSystem::JoinPath("/tmp/weird?name", "file.parquet"),
            "/tmp/weird?name/file.parquet");
}

TEST_F(FilePathTest, JoinPathMatchesParsingTheComponents) {
  constexpr std::string_view kBases[]{
    "/",           "/a",         "/a/b",        "/a/b/",      "a",
    "a/b",         "a/b/",       "s3://b",      "s3://b/",    "s3://b/dir",
    "s3://b/d/s/", "memory://i", "az://c/d",    "/a/.hidden", "/a/...",
    "~/.duckdb",   "",           ".",           "..",         "/a//b",
    "/a/./b",      "/a/../b",    "a/b//",       "S3://b/dir", "s3:///dir",
    "s3://",       "file:/a/b",  "file:///a/b", "/a\\b",      "x://y/z",
    "/a://b",      "./a",        "../a",        "/a/..",      "/a/.",
  };
  const std::string names[]{
    "file", "file.parquet", ".hidden", "...", "part=7", "a b", "name?x",
  };
  for (const auto base : kBases) {
    SCOPED_TRACE(base);
    const auto parsed = Path::FromString(base);
    for (const auto& name : names) {
      SCOPED_TRACE(name);
      ASSERT_EQ(FileSystem::JoinPath(base, name), parsed.Join(name).ToString());
    }
  }
  ASSERT_EQ(FileSystem::JoinPath("/a/b", "c"), "/a/b/c");
  ASSERT_EQ(FileSystem::JoinPath("s3://bucket", "c"), "s3://bucket/c");
  ASSERT_EQ(FileSystem::JoinPath("/a/b", "../c"), "/a/c");
  ASSERT_EQ(FileSystem::JoinPath("/a/b", "./c/d"), "/a/b/c/d");
  ASSERT_EQ(FileSystem::JoinPath("/a/b", ""), "/a/b");
  ASSERT_EQ(FileSystem::JoinPath("/a/b", "c", "d", "e"), "/a/b/c/d/e");
}

TEST_F(FilePathTest, RemotePathsMatchTheParserExceptInMemory) {
  for (const std::string_view remote :
       {"s3://bucket/key", "s3://bucket", "https://host/path",
        "az://container/blob", "abfss://fs@account.dfs.core.windows.net/dir",
        "hf://datasets/user/repo/file", "S3://bucket/key", "filex://host/a"}) {
    SCOPED_TRACE(remote);
    ASSERT_TRUE(duckdb::FileSystem::IsRemoteFile(remote));
    ASSERT_TRUE(Path::FromString(remote).IsRemote());
  }
  for (const std::string_view local :
       {"", "/", "/a/b", "a/b", "/a://b", "file:///a/b", "file://localhost/a/b",
        "FILE://localhost/a", "file:x://host/a", "x://y"}) {
    SCOPED_TRACE(local);
    ASSERT_FALSE(duckdb::FileSystem::IsRemoteFile(local));
    ASSERT_FALSE(Path::FromString(local).IsRemote());
  }
  ASSERT_FALSE(duckdb::FileSystem::IsRemoteFile("memory://index/file"));
}

}  // namespace
