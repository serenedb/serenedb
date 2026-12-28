////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <algorithm>
#include <iterator>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/system/application_exit.hpp"

#if !defined(_WIN32)
#include <dlfcn.h>  // for RTLD_NEXT
#endif

#include <absl/strings/str_cat.h>
#include <signal.h>  // for signal(...)/raise(...)

#include <atomic>
#include <cerrno>
#include <ctime>
#include <filesystem>
#include <limits>
#include <vector>

#include "gtest_command.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/meta/attributes.hpp"
#include "server/app/command_registry.hpp"
#include "server/app/embedded.hpp"
#include "test_functions.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests_config.hpp"

#ifdef _WIN32
// +1 for \0 at end of string
#define mkdtemp(templ)                                                    \
  0 == _mkdir(0 == _mktemp_s(templ, strlen(templ) + 1) ? templ : nullptr) \
    ? templ                                                               \
    : nullptr
#endif

namespace {

std::string gOptionOutput;
std::string gOptionOutputPath;
std::string gOptionResourceDir = IRS_TEST_RESOURCE_DIR;

constexpr std::pair<std::string_view, std::string*> kOptions[] = {
  {"--ires_output=", &gOptionOutput},
  {"--ires_output_path=", &gOptionOutputPath},
  {"--ires_resource_dir=", &gOptionResourceDir},
};

int TakeOptions(int argc, char* argv[]) {
  int kept = 1;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg{argv[i]};
    const auto* option = std::ranges::find_if(
      kOptions, [&](const auto& o) { return arg.starts_with(o.first); });
    if (option == std::end(kOptions)) {
      argv[kept++] = argv[i];
    } else {
      *option->second = arg.substr(option->first.size());
    }
  }
  argv[kept] = nullptr;
  return kept;
}

struct IterationTracker final : ::testing::Environment {
  static uint32_t gSIteration;

  void SetUp() final { ++gSIteration; }
};

uint32_t IterationTracker::gSIteration = (std::numeric_limits<uint32_t>::max)();

const std::string kIresOutputPath("ires_output_path");
const std::string kIresResourceDir("ires_resource_dir");
constexpr std::string_view kTemporaryDir = "temporary";

}  // namespace

const std::string TestEnv::kTestResults("test_detail.xml");

std::filesystem::path TestEnv::gExecPath;
std::filesystem::path TestEnv::gExecDir;
std::filesystem::path TestEnv::gExecFile;
std::filesystem::path TestEnv::gOutDir;
std::filesystem::path TestEnv::gResourceDir;
std::filesystem::path TestEnv::gResDir;
std::filesystem::path TestEnv::gResPath;
std::string TestEnv::gTestName;
int TestEnv::gArgc;
char** TestEnv::gArgv;
decltype(TestEnv::gArgvIresOutput) TestEnv::gArgvIresOutput;

uint32_t TestEnv::iteration() { return IterationTracker::gSIteration; }

std::filesystem::path TestEnv::resource(const std::string& name) {
  return gResourceDir / name;
}

std::string TestEnv::MemoryRoot() {
  static constinit std::atomic<uint64_t> count{0};
  return absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "test/",
                      count.fetch_add(1, std::memory_order_relaxed));
}

bool TestEnv::prepare() {
  if (!make_directories()) {
    return false;
  }

  // NOTE: --ires_log_level is parsed but currently has no effect: SDB_*
  // levels are now driven by the duckdb LogManager config installed at
  // irs::Runtime construction (default: INFO with HTTP+SSL muted). Adjust
  // via SET logging_level inside the engine if needed.

  if (!gOptionOutput.empty()) {
    std::unique_ptr<char*[]> argv(new char*[2 + gArgc]);
    std::memcpy(argv.get(), gArgv, sizeof(char*) * (gArgc));
    gArgvIresOutput.append("--gtest_output=xml:").append(gResPath.string());
    argv[gArgc++] = &gArgvIresOutput[0];

    // let last argv equals to nullptr
    argv[gArgc] = nullptr;
    gArgv = argv.release();
  }
  return true;
}

bool TestEnv::make_directories() {
  std::filesystem::path exec_path(gArgv[0]);

  gExecPath = exec_path;
  gExecFile = exec_path.filename();
  gExecDir = exec_path.parent_path();
  gTestName = exec_path.stem().string();

  if (gOutDir.native().empty()) {
    gOutDir = gExecDir;
  }

  std::cout << "launching: " << gExecPath.string() << std::endl;
  std::cout << "options:" << std::endl;
  std::cout << "\t" << kIresOutputPath << ": " << gOutDir.string() << std::endl;
  std::cout << "\t" << kIresResourceDir << ": " << gResourceDir.string()
            << std::endl;

  gOutDir = std::filesystem::absolute(gOutDir);
  (gResDir = gOutDir) /= gTestName;

  // add timestamp to res_dir_
  {
    std::tm tinfo;
    const std::time_t now = std::time(nullptr);
    if (::localtime_r(&now, &tinfo) != nullptr) {
      char buf[21]{};

      strftime(buf, sizeof buf, "_%Y_%m_%d_%H_%M_%S", &tinfo);
      gResDir += std::string_view{buf, sizeof buf - 1};
    } else {
      gResDir += "_unknown";
    }
  }

  // add temporary string to res_dir_
  {
    char templ[] = "_XXXXXX";

    gResDir += std::string_view{templ, sizeof templ - 1};
  }

  auto res_dir_templ = gResDir.string();

  std::filesystem::create_directories(gOutDir);
  if (!mkdtemp(res_dir_templ.data())) {
    std::cerr << "cannot create " << res_dir_templ << ": "
              << std::strerror(errno) << std::endl;
    return false;
  }
  gResDir = res_dir_templ;
  (gResPath = gResDir) /= kTestResults;
  return true;
}

void TestEnv::parse_command_line() {
  gResourceDir = std::filesystem::path{gOptionResourceDir};
  gOutDir = std::filesystem::path{gOptionOutputPath};
}

int TestEnv::initialize(int argc, char* argv[],
                        bool (*mine)(std::string_view file)) {
  gArgc = TakeOptions(argc, argv);
  gArgv = argv;

  parse_command_line();
  if (!prepare()) {
    return -1;
  }
  irs::Runtime::Get().Config().SetOptionByName(
    "temp_directory", duckdb::Value{(gResDir / kTemporaryDir).string()});

  ::testing::AddGlobalTestEnvironment(new IterationTracker());
  ::testing::InitGoogleTest(&gArgc, gArgv);
  if (!sdb::test::SelectTests(mine)) {
    return -1;
  }

  return RUN_ALL_TESTS();
}

TestBase::TestBase()
  : _memory_limit{duckdb::BufferPool::Get().GetMaxMemory()} {}

TestBase::~TestBase() { duckdb::BufferPool::Get().SetLimit(_memory_limit, ""); }

void tests::EvictFor(uint64_t bytes,
                     const duckdb::GlobalObjectCache::Handle& requester) {
  auto& pool = duckdb::BufferPool::Get();
  EXPECT_TRUE(pool.Reclaim(
    [&] { return duckdb::SharedBudget::Failure{&pool.Root(), bytes}; },
    requester));
}

void tests::EvictEverything() { EvictFor(std::numeric_limits<int64_t>::max()); }

void TestBase::SetUp() {
  const auto* ti = ::testing::UnitTest::GetInstance()->current_test_info();

  if (!ti) {
    throw std::runtime_error("not a test suite");
  }

  _test_dir = test_results_dir();
  if (GTEST_FLAG_GET(repeat) < 0 || 1 < GTEST_FLAG_GET(repeat)) {
    _test_dir /= absl::StrCat("iteration ", iteration());
  }

  _test_dir /= ti->test_case_name();
  _test_dir /= ti->name();
  std::filesystem::create_directories(_test_dir);
}

void TestBase::TearDown() {
  if (!_test_dir.empty()) {
    auto path = _test_dir;
    if (!HasFailure()) {
      std::filesystem::remove_all(path);
    } else if (std::filesystem::is_empty(path)) {
      std::filesystem::remove(path);
    }
  }
}

namespace {

bool IsLoadTest(std::string_view file) {
  return file.find("tests/iresearch/search/load_test.cpp") !=
         std::string_view::npos;
}

int RunIResearchTests(int argc, char* argv[], const char* command,
                      bool (*mine)(std::string_view file)) {
  // SDB_* needs a Logger installed before it fires, and irs::Runtime
  // installs it. Tear it down before the command returns -- the
  // BlockAllocator dtor reads a thread_local cache that libc destroys
  // *before* static dtors, so a runtime whose lifetime extends to the
  // static-dtor phase trips heap-use-after-free.
  sdb::test::AddTestFunctions();
  sdb::app::StartEmbedded(true);

  auto args = sdb::test::CommandArgv(argc, argv, command);
  const int code =
    TestEnv::initialize(static_cast<int>(args.size()) - 1, args.data(), mine);
  tests::CloseEngineContext();
  std::filesystem::remove_all(TestEnv::test_results_dir() / kTemporaryDir);
  if (code < 0) {
    sdb::app::StopEmbedded();
    return EXIT_FAILURE;
  }

  SDB_INFO(IRESEARCH, "Path to test result directory: ",
           TestEnv::test_results_dir().string());

  size_t all_paths = 0;
  std::vector<std::filesystem::path> empty_paths;
  for (const auto& entry : std::filesystem::recursive_directory_iterator{
         TestEnv::test_results_dir()}) {
    ++all_paths;
    if (std::filesystem::is_empty(entry.path())) {
      empty_paths.emplace_back(entry.path());
    }
  }

  if (all_paths == 0) {
    std::filesystem::remove(TestEnv::test_results_dir());
  } else {
    const auto outside = TestEnv::test_results_dir().parent_path();
    for (auto& path : empty_paths) {
      do {
        std::filesystem::remove(path);
        path = path.parent_path();
      } while (path != outside && std::filesystem::is_empty(path));
    }
  }

  sdb::app::StopEmbedded();
  return code;
}

int RunUnitTests(int argc, char* argv[]) {
  return RunIResearchTests(
    argc, argv, "iresearch-test", [](std::string_view file) {
      return file.find("tests/iresearch/") != std::string_view::npos &&
             !IsLoadTest(file);
    });
}

int RunLoadTests(int argc, char* argv[]) {
  gOptionResourceDir = IRS_LOAD_TEST_RESOURCE_DIR;
  return RunIResearchTests(argc, argv, "iresearch-load-test", &IsLoadTest);
}

SDB_COMMAND kIResearchTest{"iresearch-test", &RunUnitTests};
SDB_COMMAND kIResearchLoadTest{"iresearch-load-test", &RunLoadTests};

}  // namespace
