////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include "tests_param.hpp"

#include <absl/strings/str_cat.h>

#include <atomic>
#include <filesystem>
#include <iresearch/utils/duckdb_engine.hpp>

#include "scripted_file_system.hpp"

namespace tests {
namespace {

constinit std::atomic<uint64_t> gLocalDirectories{0};

}  // namespace

std::shared_ptr<IndexDir> MemoryDirectory(const TestBase*) {
  return std::make_shared<IndexDir>(irs::DuckDBEngine::Instance().instance(),
                                    TestEnv::MemoryRoot());
}

std::shared_ptr<IndexDir> LocalDirectory(const TestBase* test) {
  auto path =
    test->test_dir() / absl::StrCat("index_", gLocalDirectories.fetch_add(
                                                1, std::memory_order_relaxed));
  std::filesystem::create_directories(path);
  auto* files =
    new IndexDir{irs::DuckDBEngine::Instance().instance(), path.string()};
  return {files, [path = std::move(path)](IndexDir* p) {
            delete p;
            std::filesystem::remove_all(path);
          }};
}

std::shared_ptr<IndexDir> ScriptedDirectory(const TestBase* test) {
  auto path = test->test_dir() /
              absl::StrCat("scripted_", gLocalDirectories.fetch_add(
                                          1, std::memory_order_relaxed));
  std::filesystem::create_directories(path);
  auto& db = irs::DuckDBEngine::Instance().instance();
  auto fs =
    std::make_shared<ScriptedFileSystem>(duckdb::FileSystem::GetFileSystem(db));
  auto* files = new IndexDir{db, *fs, path.string()};
  return {files, [path = std::move(path), fs = std::move(fs)](IndexDir* p) {
            delete p;
            std::filesystem::remove_all(path);
          }};
}

std::shared_ptr<IndexDir> ObjectStoreDirectory(const TestBase*) {
  ObjectStore();
  auto root =
    absl::StrCat(irs::SimulatedObjectStore::kPrefix, "tests/",
                 gLocalDirectories.fetch_add(1, std::memory_order_relaxed));
  auto* files = new IndexDir{irs::DuckDBEngine::Instance().instance(), root};
  return {files, [root = std::move(root)](IndexDir* p) {
            delete p;
            ObjectStore().RemoveDirectory(
              irs::DuckDBEngine::Instance().instance().GetContext(), root);
          }};
}

irs::SimulatedObjectStore& ObjectStore() {
  static auto& store = irs::SimulatedObjectStore::Register(
    irs::DuckDBEngine::Instance().instance());
  return store;
}

}  // namespace tests
