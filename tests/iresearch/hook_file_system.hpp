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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <duckdb/common/memory_mapped_file.hpp>
#include <iresearch/store/bound_file_system.hpp>
#include <set>
#include <string>
#include <string_view>
#include <utility>

namespace tests {

class HookFileSystem : public irs::BoundFileSystem {
 public:
  explicit HookFileSystem(duckdb::FileSystem& inner);

  virtual void OnCreate(std::string_view name) {}
  virtual void OnCreated(std::string_view name) {}
  virtual void OnOpen(std::string_view name) {}
  virtual void OnRemove(std::string_view name) {}
  virtual void OnClose(std::string_view name) {}
  virtual void OnAbort(std::string_view name) noexcept {}
  virtual void OnSync(std::string_view name) {}
  virtual duckdb::unique_ptr<duckdb::MemoryMappedFile> Map(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    const duckdb::MMapOptions& options);

 private:
  duckdb::FileSystem& _inner;
};

class OpenedFiles final : public HookFileSystem {
 public:
  using HookFileSystem::HookFileSystem;

  void OnOpen(std::string_view name) final {
    absl::MutexLock lock{&_mutex};
    _opened.emplace(name);
  }

  std::set<std::string> Take() {
    absl::MutexLock lock{&_mutex};
    return std::exchange(_opened, {});
  }

 private:
  absl::Mutex _mutex;
  std::set<std::string> _opened ABSL_GUARDED_BY(_mutex);
};

}  // namespace tests
