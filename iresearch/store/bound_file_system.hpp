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
#pragma once

#include <duckdb/common/file_system.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/main/database.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <memory>
#include <utility>

namespace irs {

class BoundFileSystem : public duckdb::FileSystem {
 public:
  BoundFileSystem(duckdb::DatabaseInstance& db,
                  std::unique_ptr<duckdb::BaseFileSystem> files)
    : _db{db}, _files{std::move(files)} {}

 protected:
  duckdb::BaseFileSystem& Files() const noexcept { return *_files; }

 private:
  duckdb::VirtualFileSystem& GetFileSystem() const final {
    return duckdb::VirtualFileSystem::Get(_db);
  }
  duckdb::Context& GetContext() const final { return _db.GetContext(); }
  duckdb::optional_ptr<duckdb::BaseFileSystem> GetFixedFileSystem()
    const final {
    return _files.get();
  }
  bool ChecksAccess() const final { return false; }

  duckdb::DatabaseInstance& _db;
  std::unique_ptr<duckdb::BaseFileSystem> _files;
};

class HeapFileSystem final : public BoundFileSystem {
 public:
  explicit HeapFileSystem(duckdb::DatabaseInstance& db)
    : BoundFileSystem{db, std::make_unique<duckdb::MemoryFileSystem>()} {}

  duckdb::MemoryFileSystem& Memory() const noexcept {
    return utils::downCast<duckdb::MemoryFileSystem>(Files());
  }
};

}  // namespace irs
