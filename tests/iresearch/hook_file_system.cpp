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

#include "hook_file_system.hpp"

#include <duckdb/common/helper.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <memory>

namespace tests {
namespace {

std::string_view Name(std::string_view path) noexcept {
  const auto slash = path.rfind('/');
  return slash == std::string_view::npos ? path : path.substr(slash + 1);
}

class HookFileHandle final : public duckdb::FileHandle {
 public:
  HookFileHandle(duckdb::BaseFileSystem& files, HookFileSystem& hooks,
                 duckdb::unique_ptr<duckdb::FileHandle> inner,
                 const std::string& path, duckdb::FileOpenFlags flags)
    : duckdb::FileHandle{files, path, flags},
      inner{std::move(inner)},
      _hooks{hooks} {}

  void Close() final {
    _hooks.OnClose(Name(path));
    inner->Close();
  }

  duckdb::unique_ptr<duckdb::FileHandle> inner;

 private:
  HookFileSystem& _hooks;
};

class HookFileWriter final : public duckdb::FileWriter {
 public:
  HookFileWriter(HookFileSystem& hooks,
                 duckdb::unique_ptr<duckdb::FileWriter> inner,
                 const std::string& path)
    : _hooks{hooks}, _inner{std::move(inner)}, _path{path} {}

  ~HookFileWriter() final { HookFileWriter::Abort(); }

  duckdb::FileWriteWindow Window() final { return _inner->Window(); }

  void Commit(duckdb::idx_t nr_bytes, uint32_t crc32c) final {
    _inner->Commit(nr_bytes, crc32c);
  }

  bool Append(duckdb::const_data_ptr_t data, duckdb::idx_t nr_bytes) final {
    return _inner->Append(data, nr_bytes);
  }

  void Close() final {
    _hooks.OnClose(Name(_path));
    _inner->Close();
    _settled = true;
  }

  void Abort() noexcept final {
    if (std::exchange(_settled, true)) {
      return;
    }
    _inner->Abort();
    _hooks.OnAbort(Name(_path));
  }

 private:
  HookFileSystem& _hooks;
  duckdb::unique_ptr<duckdb::FileWriter> _inner;
  std::string _path;
  bool _settled = false;
};

duckdb::FileHandle& Inner(duckdb::FileHandle& handle) {
  return *handle.Cast<HookFileHandle>().inner;
}

class HookedFiles final : public duckdb::BaseFileSystem {
 public:
  HookedFiles(HookFileSystem& hooks, duckdb::FileSystem& inner)
    : _hooks{hooks}, _inner{inner} {}

  std::string GetName() const final { return "HookFileSystem"; }

  duckdb::unique_ptr<duckdb::FileHandle> OpenFile(
    duckdb::Context&, const std::string& path,
    duckdb::FileOpenFlags flags) final {
    const bool create = flags.OpenForWriting();
    if (create) {
      _hooks.OnCreate(Name(path));
    } else {
      _hooks.OnOpen(Name(path));
    }
    auto inner = _inner.OpenFile(path, flags);
    if (!inner) {
      return nullptr;
    }
    auto handle = duckdb::make_uniq<HookFileHandle>(
      *this, _hooks, std::move(inner), path, flags);
    if (create) {
      _hooks.OnCreated(Name(path));
    }
    return handle;
  }

  duckdb::unique_ptr<duckdb::MemoryMappedFile> MemoryMapFile(
    duckdb::Context&, const duckdb::OpenFileInfo& file,
    duckdb::FileOpenFlags flags, const duckdb::MMapOptions& options) final {
    return _hooks.Map(file, flags, options);
  }

  duckdb::shared_ptr<duckdb::InputFile> OpenBlockFile(
    duckdb::Context&, const std::string& path) final {
    _hooks.OnOpen(Name(path));
    return _inner.OpenBlockFile(path);
  }

  duckdb::unique_ptr<duckdb::FileWriter> OpenFileWriter(
    duckdb::Context&, const std::string& path) final {
    _hooks.OnCreate(Name(path));
    auto writer = duckdb::make_uniq<HookFileWriter>(
      _hooks, _inner.OpenFileWriter(path), path);
    _hooks.OnCreated(Name(path));
    return writer;
  }

  void Compact(duckdb::Context&,
               const duckdb::vector<std::string>& paths) final {
    _inner.Compact(paths);
  }

  void Read(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
            duckdb::idx_t location) final {
    Inner(handle).Read(buffer, nr_bytes, location);
  }

  void Write(duckdb::FileHandle& handle, void* buffer, int64_t nr_bytes,
             duckdb::idx_t location) final {
    Inner(handle).Write(buffer, nr_bytes, location);
  }

  int64_t Read(duckdb::FileHandle& handle, void* buffer,
               int64_t nr_bytes) final {
    return Inner(handle).Read(buffer, nr_bytes);
  }

  int64_t Write(duckdb::FileHandle& handle, void* buffer,
                int64_t nr_bytes) final {
    return Inner(handle).Write(buffer, nr_bytes);
  }

  int64_t GetFileSize(duckdb::FileHandle& handle) final {
    return Inner(handle).GetFileSize();
  }

  duckdb::timestamp_t GetLastModifiedTime(duckdb::FileHandle& handle) final {
    return Inner(handle).Stats().last_modification_time;
  }

  duckdb::FileType GetFileType(duckdb::FileHandle& handle) final {
    return Inner(handle).GetType();
  }

  duckdb::FileMetadata Stats(duckdb::FileHandle& handle) final {
    return Inner(handle).Stats();
  }

  void Truncate(duckdb::FileHandle& handle, int64_t new_size) final {
    Inner(handle).Truncate(new_size);
  }

  void FileSync(duckdb::FileHandle& handle) final {
    _hooks.OnSync(Name(handle.GetPath()));
    Inner(handle).Sync();
  }

  void HintWriteback(duckdb::FileHandle& handle, duckdb::idx_t location,
                     duckdb::idx_t nr_bytes) final {
    Inner(handle).HintWriteback(location, nr_bytes);
  }

  void Seek(duckdb::FileHandle& handle, duckdb::idx_t location) final {
    Inner(handle).Seek(location);
  }

  duckdb::idx_t SeekPosition(duckdb::FileHandle& handle) final {
    return Inner(handle).SeekPosition();
  }

  bool CanSeek() final { return true; }

  bool OnDiskFile(duckdb::FileHandle& handle) final {
    return Inner(handle).OnDiskFile();
  }

  duckdb::FileExistence TryFileExists(
    duckdb::Context&, const std::string& filename,
    duckdb::optional_ptr<duckdb::ErrorData> error) final {
    return _inner.TryFileExists(filename, error);
  }

  duckdb::FileExistence TryDirectoryExists(
    duckdb::Context&, const std::string& directory,
    duckdb::optional_ptr<duckdb::ErrorData> error) final {
    return _inner.TryDirectoryExists(directory, error);
  }

  void CreateDirectory(duckdb::Context&, const std::string& directory) final {
    _inner.CreateDirectory(directory);
  }

  void RemoveDirectory(duckdb::Context&, const std::string& directory) final {
    _inner.RemoveDirectory(directory);
  }

  bool ListFiles(
    duckdb::Context&, const std::string& directory,
    const std::function<void(const std::string&, bool)>& callback) final {
    return _inner.ListFiles(directory, callback);
  }

  void MoveFile(duckdb::Context&, const std::string& source,
                const std::string& target) final {
    _inner.MoveFile(source, target);
  }

  void RemoveFile(duckdb::Context&, const std::string& filename) final {
    _hooks.OnRemove(Name(filename));
    _inner.RemoveFile(filename);
  }

  bool TryRemoveFile(duckdb::Context&, const std::string& filename) final {
    _hooks.OnRemove(Name(filename));
    return _inner.TryRemoveFile(filename);
  }

  void SyncDirectory(duckdb::Context&, const std::string& directory) final {
    _inner.SyncDirectory(directory);
  }

  void SyncFiles(duckdb::Context&,
                 const duckdb::vector<std::string>& paths) final {
    for (const auto& path : paths) {
      _hooks.OnSync(Name(path));
    }
    _inner.SyncFiles(paths);
  }

 private:
  HookFileSystem& _hooks;
  duckdb::FileSystem& _inner;
};

}  // namespace

HookFileSystem::HookFileSystem(duckdb::FileSystem& inner)
  : BoundFileSystem{irs::DuckDBEngine::Instance().instance(),
                    std::make_unique<HookedFiles>(*this, inner)},
    _inner{inner} {}

duckdb::unique_ptr<duckdb::MemoryMappedFile> HookFileSystem::Map(
  const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
  const duckdb::MMapOptions& options) {
  OnOpen(Name(file.path));
  return _inner.MemoryMapFile(file, flags, options);
}

}  // namespace tests
