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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <dlfcn.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <iresearch/duckdb.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/driver_loader.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <latch>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace irs {
namespace {

constexpr std::string_view kV1File = "libsdb_test_driver_v1.so";
constexpr std::string_view kV2File = "libsdb_test_driver_v2.so";

std::filesystem::path BinaryDir() {
  return std::filesystem::read_symlink("/proc/self/exe").parent_path();
}

std::string FixturePath(std::string_view file) {
  return (BinaryDir() / file).string();
}

template<int32_t Expected>
std::string VerifyAbi(const DriverLibrary& library, std::string_view) {
  auto* version = library.Symbol<int32_t()>("sdb_test_driver_abi_version");
  if (!version) {
    return "sdb_test_driver_abi_version symbol missing";
  }
  if (const auto found = version(); found != Expected) {
    return absl::StrCat("ABI version ", found, " found, ", Expected,
                        " required");
  }
  return {};
}

std::string InitDriver(const DriverLibrary& library, std::string_view) {
  auto* init = library.Symbol<void()>("sdb_test_driver_init");
  if (!init) {
    return "sdb_test_driver_init symbol missing";
  }
  init();
  return {};
}

int32_t InitCalls(const DriverLibrary& library) {
  auto* calls = library.Symbol<int32_t()>("sdb_test_driver_init_calls");
  return calls ? calls() : -1;
}

int32_t RawInitCalls(const std::string& path) {
  void* handle = ::dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL);
  if (!handle) {
    return -1;
  }
  auto* calls = reinterpret_cast<int32_t (*)()>(
    ::dlsym(handle, "sdb_test_driver_init_calls"));
  return calls ? calls() : -1;
}

std::optional<irs::pg::SqlErrorData> LoadError(
  const DriverSpec& spec, std::string_view configured_path = {}) {
  try {
    LoadDriver(spec, configured_path);
    return std::nullopt;
  } catch (const irs::SqlException& error) {
    return error.error();
  }
}

TEST(DriverLoaderTest, AbsentDriverReportsEveryCandidate) {
  constexpr std::string_view kDefaults[]{
    "libsdb_test_driver_none_a.so",
    "libsdb_test_driver_none_b.so",
  };
  const DriverSpec spec{
    .name = "loader_test_absent",
    .env_var = "SDB_LOADER_TEST_ABSENT_UNSET",
    .default_filenames = kDefaults,
    .install_hint = "Install the loader test driver.",
    .verify = VerifyAbi<2>,
  };
  const auto error = LoadError(spec);
  ASSERT_TRUE(error);
  EXPECT_EQ(error->errcode, ERRCODE_UNDEFINED_FILE);
  EXPECT_TRUE(absl::StrContains(error->errmsg, "was not found"))
    << error->errmsg;
  EXPECT_TRUE(absl::StrContains(error->errdetail, "via the default search"))
    << error->errdetail;
  EXPECT_TRUE(
    absl::StrContains(error->errdetail, "libsdb_test_driver_none_a.so"))
    << error->errdetail;
  EXPECT_TRUE(
    absl::StrContains(error->errdetail, "libsdb_test_driver_none_b.so"))
    << error->errdetail;
  EXPECT_TRUE(
    absl::StrContains(error->errhint, "Install the loader test driver."))
    << error->errhint;
  EXPECT_TRUE(absl::StrContains(error->errhint, "SDB_LOADER_TEST_ABSENT_UNSET"))
    << error->errhint;
}

TEST(DriverLoaderTest, MismatchedDriverFailsAndIsRetriable) {
  const DriverSpec spec{
    .name = "loader_test_mismatch",
    .verify = VerifyAbi<2>,
  };
  const auto error = LoadError(spec, FixturePath(kV1File));
  ASSERT_TRUE(error);
  EXPECT_EQ(error->errcode, ERRCODE_SYSTEM_ERROR);
  EXPECT_TRUE(absl::StrContains(error->errmsg, "is not usable"))
    << error->errmsg;
  EXPECT_TRUE(
    absl::StrContains(error->errmsg, "ABI version 1 found, 2 required"))
    << error->errmsg;
  EXPECT_TRUE(absl::StrContains(error->errmsg, kV1File)) << error->errmsg;
  const auto& library = LoadDriver(spec, FixturePath(kV2File));
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, LoadsBindsAndCachesOnce) {
  const DriverSpec spec{
    .name = "loader_test_v2",
    .verify = VerifyAbi<2>,
    .initialize = InitDriver,
  };
  const auto path = FixturePath(kV2File);
  const auto& library = LoadDriver(spec, path);
  auto* name = library.Symbol<const char*()>("sdb_test_driver_name");
  ASSERT_TRUE(name);
  EXPECT_STREQ(name(), "test driver v2");
  const auto calls = InitCalls(library);
  EXPECT_GE(calls, 1);
  const auto& again = LoadDriver(spec, path);
  EXPECT_EQ(&library, &again);
  EXPECT_EQ(InitCalls(library), calls);
}

TEST(DriverLoaderTest, ConfiguredPathBeatsEnvironmentAndDefaults) {
  const auto v1 = FixturePath(kV1File);
  const std::string_view defaults[]{v1};
  ASSERT_EQ(setenv("SDB_LOADER_TEST_SELECT", v1.c_str(), 1), 0);
  const absl::Cleanup unset = [] { unsetenv("SDB_LOADER_TEST_SELECT"); };
  const DriverSpec spec{
    .name = "loader_test_select",
    .env_var = "SDB_LOADER_TEST_SELECT",
    .default_filenames = defaults,
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec, FixturePath(kV2File));
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, EnvironmentBeatsDefaultSearch) {
  const auto v1 = FixturePath(kV1File);
  const auto v2 = FixturePath(kV2File);
  const std::string_view defaults[]{v1};
  ASSERT_EQ(setenv("SDB_LOADER_TEST_ENV", v2.c_str(), 1), 0);
  const absl::Cleanup unset = [] { unsetenv("SDB_LOADER_TEST_ENV"); };
  const DriverSpec spec{
    .name = "loader_test_env",
    .env_var = "SDB_LOADER_TEST_ENV",
    .default_filenames = defaults,
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec);
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, DirectoryPathSearchesDefaultFilenames) {
  const std::string_view defaults[]{kV2File};
  const DriverSpec spec{
    .name = "loader_test_dir",
    .default_filenames = defaults,
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec, BinaryDir().string());
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, LoadedDriverIsNeverReplaced) {
  const DriverSpec spec{
    .name = "loader_test_sticky",
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec, FixturePath(kV2File));
  const auto error = LoadError(spec, FixturePath(kV1File));
  ASSERT_TRUE(error);
  EXPECT_EQ(error->errcode, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE);
  EXPECT_TRUE(absl::StrContains(error->errmsg, "already loaded"))
    << error->errmsg;
  EXPECT_TRUE(absl::StrContains(error->errhint, "Restart")) << error->errhint;
  const auto& again = LoadDriver(spec, FixturePath(kV2File));
  EXPECT_EQ(&library, &again);
}

TEST(DriverLoaderTest, FailedInitializeIsRetriedOnNextUse) {
  static int32_t gFailuresLeft = 1;
  gFailuresLeft = 1;
  const DriverSpec spec{
    .name = "loader_test_init_retry",
    .verify = VerifyAbi<2>,
    .initialize =
      [](const DriverLibrary& library, std::string_view) {
        if (gFailuresLeft > 0) {
          --gFailuresLeft;
          return std::string{"first initialisation failed"};
        }
        return InitDriver(library, {});
      },
  };
  const auto error = LoadError(spec, FixturePath(kV2File));
  ASSERT_TRUE(error);
  EXPECT_EQ(error->errcode, ERRCODE_SYSTEM_ERROR);
  EXPECT_TRUE(absl::StrContains(error->errmsg, "failed to initialize"))
    << error->errmsg;
  const auto& library = LoadDriver(spec, FixturePath(kV2File));
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, ConcurrentFirstUseInitializesOnce) {
  const DriverSpec spec{
    .name = "loader_test_concurrent",
    .verify = VerifyAbi<2>,
    .initialize = InitDriver,
  };
  const auto path = FixturePath(kV2File);
  const auto baseline = RawInitCalls(path);
  ASSERT_GE(baseline, 0);
  constexpr int32_t kThreads = 8;
  std::vector<const DriverLibrary*> results(kThreads, nullptr);
  std::latch start{kThreads};
  {
    std::vector<std::jthread> threads;
    for (int32_t i = 0; i < kThreads; ++i) {
      threads.emplace_back([&, i] {
        start.arrive_and_wait();
        results[i] = &LoadDriver(spec, path);
      });
    }
  }
  for (const auto* result : results) {
    ASSERT_TRUE(result);
    EXPECT_EQ(result, results[0]);
  }
  EXPECT_EQ(InitCalls(*results[0]), baseline + 1);
}

TEST(DriverLoaderTest, EnvironmentFallsThroughToDefaultSearch) {
  const auto v2 = FixturePath(kV2File);
  const std::string_view defaults[]{v2};
  ASSERT_EQ(
    setenv("SDB_LOADER_TEST_FALLTHROUGH", FixturePath("gone.so").c_str(), 1),
    0);
  const absl::Cleanup unset = [] { unsetenv("SDB_LOADER_TEST_FALLTHROUGH"); };
  const DriverSpec spec{
    .name = "loader_test_env_fallthrough",
    .env_var = "SDB_LOADER_TEST_FALLTHROUGH",
    .default_filenames = defaults,
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec);
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, FilePinDoesNotFallThrough) {
  const auto v2 = FixturePath(kV2File);
  const std::string_view defaults[]{v2};
  ASSERT_EQ(setenv("SDB_LOADER_TEST_PINNED", v2.c_str(), 1), 0);
  const absl::Cleanup unset = [] { unsetenv("SDB_LOADER_TEST_PINNED"); };
  const DriverSpec spec{
    .name = "loader_test_pinned",
    .env_var = "SDB_LOADER_TEST_PINNED",
    .default_filenames = defaults,
    .verify = VerifyAbi<2>,
  };
  const auto pin = FixturePath("gone.so");
  const auto error = LoadError(spec, pin);
  ASSERT_TRUE(error);
  EXPECT_EQ(error->errcode, ERRCODE_UNDEFINED_FILE);
  EXPECT_TRUE(absl::StrContains(error->errdetail, pin)) << error->errdetail;
  EXPECT_FALSE(absl::StrContains(error->errdetail, v2)) << error->errdetail;
}

TEST(DriverLoaderTest, DirectoryPinFallsThroughWhenNothingMatches) {
  const auto v2 = FixturePath(kV2File);
  const auto empty_dir = std::filesystem::temp_directory_path() /
                         absl::StrCat("sdb_driver_loader_test_", ::getpid());
  std::filesystem::create_directories(empty_dir);
  const absl::Cleanup remove = [&] { std::filesystem::remove_all(empty_dir); };
  const std::string_view defaults[]{v2};
  const DriverSpec spec{
    .name = "loader_test_dir_fallthrough",
    .default_filenames = defaults,
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec, empty_dir.string());
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, EnvironmentListsSeveralPlaces) {
  const auto value =
    absl::StrCat(FixturePath("gone"), ":", BinaryDir().string());
  ASSERT_EQ(setenv("SDB_LOADER_TEST_LIST", value.c_str(), 1), 0);
  const absl::Cleanup unset = [] { unsetenv("SDB_LOADER_TEST_LIST"); };
  const std::string_view defaults[]{kV2File};
  const DriverSpec spec{
    .name = "loader_test_env_list",
    .env_var = "SDB_LOADER_TEST_LIST",
    .default_filenames = defaults,
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec);
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, SearchDirectoriesComeBeforeTheDefaultSearch) {
  const std::string directories[]{FixturePath("gone"), BinaryDir().string()};
  const std::string_view defaults[]{kV2File};
  const DriverSpec spec{
    .name = "loader_test_directories",
    .default_filenames = defaults,
    .search_directories = directories,
    .verify = VerifyAbi<2>,
  };
  const auto& library = LoadDriver(spec);
  EXPECT_TRUE(absl::StrContains(library.Path(), kV2File)) << library.Path();
}

TEST(DriverLoaderTest, CallbacksGetTheArgument) {
  const DriverSpec spec{
    .name = "loader_test_argument",
    .verify =
      [](const DriverLibrary&, std::string_view argument) {
        return argument == "expected" ? std::string{}
                                      : std::string{"no argument"};
      },
    .version = [](const DriverLibrary&,
                  std::string_view argument) { return std::string{argument}; },
    .argument = "expected",
  };
  LoadDriver(spec, FixturePath(kV2File));
  const auto drivers = LoadedDrivers();
  const auto it = absl::c_find_if(drivers, [](const DriverStatus& status) {
    return status.name == "loader_test_argument";
  });
  ASSERT_NE(it, drivers.end());
  EXPECT_EQ(it->version, "expected");
}

TEST(DriverLoaderTest, VersionIsReportedAndListed) {
  const DriverSpec spec{
    .name = "loader_test_version",
    .verify = VerifyAbi<2>,
    .version =
      [](const DriverLibrary& library, std::string_view) {
        return std::string{
          library.Symbol<const char*()>("sdb_test_driver_name")()};
      },
    .initialize = InitDriver,
  };
  LoadDriver(spec, FixturePath(kV2File));
  const auto drivers = LoadedDrivers();
  const auto it = absl::c_find_if(drivers, [](const DriverStatus& driver) {
    return driver.name == "loader_test_version";
  });
  ASSERT_NE(it, drivers.end());
  EXPECT_TRUE(absl::StrContains(it->path, kV2File)) << it->path;
  EXPECT_EQ(it->version, "test driver v2");
  EXPECT_TRUE(it->initialized);
}

TEST(DriverLoaderTest, SqlListsLoadedDrivers) {
  const DriverSpec spec{
    .name = "loader_test_sql",
    .verify = VerifyAbi<2>,
    .version =
      [](const DriverLibrary& library, std::string_view) {
        return std::string{
          library.Symbol<const char*()>("sdb_test_driver_name")()};
      },
  };
  LoadDriver(spec, FixturePath(kV2File));
  auto conn = Runtime::Get().CreateConnection();
  auto result = conn->Query(
    "SELECT path, version, initialized FROM sdb_loaded_drivers() "
    "WHERE driver_name = 'loader_test_sql'");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  auto chunk = result->Fetch();
  ASSERT_TRUE(chunk);
  ASSERT_EQ(chunk->size(), 1);
  EXPECT_TRUE(absl::StrContains(chunk->GetValue(0, 0).ToString(), kV2File));
  EXPECT_EQ(chunk->GetValue(1, 0).ToString(), "test driver v2");
  EXPECT_FALSE(chunk->GetValue(2, 0).GetValue<bool>());
}

}  // namespace
}  // namespace irs
