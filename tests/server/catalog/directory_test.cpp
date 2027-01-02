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
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/app/async_runtime.hpp"
#include "server/catalog/directory.hpp"
#include "server/storage/backup/pg_control.hpp"
#include "tests/iresearch/io/files/simulated_object_store.hpp"
#include "tests/iresearch/tests_param.hpp"

namespace sdb::catalog {
namespace {

bool Eventually(const auto& done) {
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds{30};
  while (!done()) {
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds{5});
  }
  return true;
}

void Drain() { irs::AsyncRuntime::Get().Background().Drain(); }

class CatalogDirectoryTest : public ::testing::Test {
 protected:
  void SetUp() final {
    backup::PositionSource::Instance().Adopt({}, UniqueId::New(),
                                             backup::NewMockNonce());
    _root = std::filesystem::temp_directory_path() /
            absl::StrCat("directory_", ::getpid());
    std::filesystem::remove_all(_root);
    std::filesystem::create_directory(_root);
  }

  void TearDown() final {
    Drain();
    std::filesystem::remove_all(_root);
  }

  static Oid NextTablespace() {
    static constinit std::atomic<Oid> gNext{900'000};
    return gNext.fetch_add(1);
  }

  std::unique_ptr<Location> Claimed(Oid tablespace, const std::string& path) {
    std::filesystem::create_directories(StoreDirOf(path));
    auto location = std::make_unique<Location>(tablespace, path);
    location->Claim();
    return location;
  }

  static bool Gone(const std::filesystem::path& path) {
    return Eventually([&] { return !std::filesystem::exists(path); });
  }

  static void WriteFile(const std::filesystem::path& path,
                        std::string_view content) {
    std::ofstream{path, std::ios::binary | std::ios::trunc} << content;
  }

  static std::string ReadFile(const std::filesystem::path& path) {
    std::ifstream file{path, std::ios::binary};
    return {std::istreambuf_iterator<char>{file}, {}};
  }

  std::string Path(const std::filesystem::path& relative) const {
    return (_root / relative).string();
  }

  std::filesystem::path _root;
};

TEST(DirectoryOwnerTest, ALineSaysWhatADirectoryIsFor) {
  using Use = DirectoryOwner::Use;
  const auto server = UniqueId::New();
  const auto wal = UniqueId::New();
  for (const auto& [owner, line] :
       std::vector<std::pair<DirectoryOwner, std::string>>{
         {{.use = Use::Server, .server = server},
          absl::StrCat("server ", server.Hex())},
         {{.use = Use::Server, .server = server, .wal = wal},
          absl::StrCat("server ", server.Hex(), " ", wal.Hex())},
         {{.use = Use::Wal, .server = server, .wal = wal},
          absl::StrCat("wal ", server.Hex(), " ", wal.Hex())},
         {{.use = Use::Temporary, .server = server},
          absl::StrCat("temporary ", server.Hex())},
         {{.use = Use::Tablespace, .server = server, .tablespace = 16'402},
          absl::StrCat("tablespace ", server.Hex(), " 16402")},
       }) {
    EXPECT_EQ(owner.ToString(), line);
    EXPECT_EQ(DirectoryOwner::Parse(line), owner);
    EXPECT_EQ(DirectoryOwner::Parse(absl::StrCat(line, "\n")), owner);
  }
}

TEST(DirectoryOwnerTest, AnythingElseIsDamaged) {
  const auto server = UniqueId::New();
  const auto hex = server.Hex();
  for (const auto& content : std::vector<std::string>{
         "", "server", "server ", absl::StrCat("server  ", hex),
         absl::StrCat("SERVER ", hex), absl::StrCat("elsewhere ", hex),
         absl::StrCat("server ", hex.substr(1)), absl::StrCat("wal ", hex),
         absl::StrCat("wal ", hex, " ", hex, " ", hex),
         absl::StrCat("tablespace ", hex),
         absl::StrCat("tablespace ", hex, " x"),
         absl::StrCat("tablespace ", hex, " -1"), server.Bytes()}) {
    EXPECT_FALSE(DirectoryOwner::Parse(content)) << content;
  }
}

TEST_F(CatalogDirectoryTest, StoresSitInTheStoreDirectoryOfATablespace) {
  EXPECT_EQ(StoreDirOf(Path("ts")), Path("ts/segments"));
}

TEST_F(CatalogDirectoryTest, ARemovedStorageLeavesTheFilesOfOthers) {
  const auto store = _root / kStoreDir;
  std::filesystem::create_directory(store);
  WriteFile(store / "0000000000000007.col", "rows");
  WriteFile(store / "0000000000000008.col", "rows");
  BeginStorageWork();
  RemoveStorage(
    [&] { return std::filesystem::remove(store / "0000000000000007.col"); });
  EXPECT_TRUE(Gone(store / "0000000000000007.col"));
  Drain();
  EXPECT_TRUE(std::filesystem::exists(store / "0000000000000008.col"));
}

TEST_F(CatalogDirectoryTest, AStoreDirectoryOnAnObjectStore) {
  auto& objects = ::tests::ObjectStore();
  auto& fs = StorageFileSystem();
  const auto store = StoreDirOf(absl::StrCat(irs::SimulatedObjectStore::kPrefix,
                                             "bucket/directory_", ::getpid()));
  EXPECT_FALSE(fs.DirectoryExists(store));
  fs.CreateDirectoryExtended(store,
                             {.mode = duckdb::CreateDirectoryMode::SINGLE});
  EXPECT_TRUE(objects.Find(absl::StrCat(store, "/")));
  EXPECT_TRUE(fs.DirectoryExists(store));
  EXPECT_FALSE(HoldsFiles(fs, store));
  objects.Publish(absl::StrCat(store, "/0000000000000007.col"), "rows");
  objects.Publish(absl::StrCat(store, "/0000000000000008.doc"), "rows");
  EXPECT_TRUE(HoldsFiles(fs, store));
  EXPECT_EQ(8, StorageBytes(store));
  fs.RemoveDirectory(store);
  EXPECT_FALSE(fs.DirectoryExists(store));
}

TEST_F(CatalogDirectoryTest, RemoveTreeSaysWhetherTheTreeIsGone) {
  EXPECT_TRUE(RemoveTree(Path("missing")));
  std::filesystem::create_directories(_root / "tree" / "sub");
  WriteFile(_root / "tree" / "sub" / "file", "data");
  EXPECT_TRUE(RemoveTree(Path("tree")));
  EXPECT_FALSE(std::filesystem::exists(_root / "tree"));
}

TEST_F(CatalogDirectoryTest, ATreeThatCannotBeRemovedStays) {
  if (::geteuid() == 0) {
    GTEST_SKIP() << "root removes a file whatever the mode of its directory";
  }
  const auto sub = _root / "kept" / "sub";
  std::filesystem::create_directories(sub);
  WriteFile(sub / "file", "data");
  std::filesystem::permissions(sub, std::filesystem::perms::owner_read |
                                      std::filesystem::perms::owner_exec);
  absl::Cleanup writable = [&] {
    std::filesystem::permissions(sub, std::filesystem::perms::owner_all);
  };
  EXPECT_FALSE(RemoveTree(Path("kept")));
  EXPECT_TRUE(std::filesystem::exists(sub / "file"));
}

TEST_F(CatalogDirectoryTest, CountsTheBytesOfAStoreDirectory) {
  const auto store = _root / kStoreDir;
  std::filesystem::create_directory(store);
  WriteFile(store / "0000000000000007.col", "rows");
  WriteFile(store / "0000000000000008.col", "more");
  EXPECT_EQ(8, StorageBytes(store.string()));
}

TEST_F(CatalogDirectoryTest, ALocationBelongsToTheServerThatClaimedIt) {
  const auto path = Path("owned");
  const auto tablespace = NextTablespace();
  const auto location = Claimed(tablespace, path);
  const auto owner = _root / "owned" / kOwnerFile;
  EXPECT_EQ(DirectoryOwner::Parse(ReadFile(owner)),
            (DirectoryOwner{
              .use = DirectoryOwner::Use::Tablespace,
              .server = backup::PositionSource::Instance().ServerId(),
              .tablespace = tablespace,
            }));
  location->Claim();

  backup::PositionSource::Instance().Adopt({}, UniqueId::New(),
                                           backup::NewMockNonce());
  Location other{NextTablespace(), path};
  EXPECT_THROW(other.Claim(), irs::SqlException);
  WriteFile(owner, "another\n");
  EXPECT_THROW(other.Claim(), irs::SqlException);
}

TEST_F(CatalogDirectoryTest, ALocationHasOneTablespace) {
  const auto path = Path("shared");
  const auto location = Claimed(NextTablespace(), path);
  Location second{NextTablespace(), path};
  EXPECT_THROW(second.Claim(), irs::SqlException);
}

TEST_F(CatalogDirectoryTest, ADroppedLocationIsReleasedWithItsLastUse) {
  auto location = Claimed(NextTablespace(), Path("released"));
  const auto owner = _root / "released" / kOwnerFile;
  auto use = location->Use();
  location->Dropped();
  EXPECT_THROW(location->Use(), irs::SqlException);
  location.reset();
  Drain();
  EXPECT_TRUE(std::filesystem::exists(owner));
  use.reset();
  EXPECT_TRUE(Gone(owner));
  EXPECT_TRUE(std::filesystem::is_directory(StoreDirOf(Path("released"))));
}

TEST_F(CatalogDirectoryTest, AStoppedServerKeepsItsLocations) {
  auto location = Claimed(NextTablespace(), Path("kept"));
  location.reset();
  Drain();
  EXPECT_TRUE(std::filesystem::exists(_root / "kept" / kOwnerFile));
}

TEST_F(CatalogDirectoryTest, ALocationWithFilesIsReleasedOnceTheyAreGone) {
  const auto path = Path("held");
  const auto tablespace = NextTablespace();
  const auto owner = _root / "held" / kOwnerFile;
  const auto file =
    std::filesystem::path{StoreDirOf(path)} / "0000000000000007.col";
  {
    const auto location = Claimed(tablespace, path);
    WriteFile(file, "rows");
    location->Dropped();
  }
  Drain();
  EXPECT_TRUE(std::filesystem::exists(owner));
  const auto unreleased = UnreleasedLocations();
  EXPECT_TRUE(absl::c_any_of(unreleased, [&](const auto& location) {
    return location.tablespace == tablespace && location.path == path;
  }));
  std::vector<std::string> stores;
  EXPECT_TRUE(AddDroppedStores(stores));
  EXPECT_TRUE(absl::c_linear_search(stores, StoreDirOf(path)));
  std::filesystem::remove(file);
  ReleaseDroppedLocations();
  EXPECT_FALSE(std::filesystem::exists(owner));
  EXPECT_FALSE(absl::c_any_of(UnreleasedLocations(), [&](const auto& location) {
    return location.tablespace == tablespace;
  }));
}

TEST_F(CatalogDirectoryTest, ALocationIsTakenAgainAfterADrop) {
  const auto path = Path("again");
  auto first = Claimed(NextTablespace(), path);
  const auto use = first->Use();
  first->Dropped();
  const auto second = Claimed(NextTablespace(), path);
  first.reset();
  Drain();
  EXPECT_TRUE(std::filesystem::exists(_root / "again" / kOwnerFile));
  second->Claim();
}

TEST_F(CatalogDirectoryTest, ATablespaceNeedsAServerWithADirectory) {
  const Location location{NextTablespace(), Path("memory")};
  EXPECT_THROW(location.Create(), irs::SqlException);
  EXPECT_FALSE(std::filesystem::exists(_root / "memory"));
}

TEST_F(CatalogDirectoryTest, ALocationIsAnAbsolutePathOfItsOwn) {
  EXPECT_EQ(NormalizeLocation("/data/ts/"), "/data/ts");
  EXPECT_THROW(NormalizeLocation("data/ts"), irs::SqlException);
  EXPECT_THROW(NormalizeLocation("memory://ts"), irs::SqlException);
  EXPECT_THROW(NormalizeLocation("/data/segments/ts"), irs::SqlException);
}

}  // namespace
}  // namespace sdb::catalog
