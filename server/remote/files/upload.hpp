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

#include <absl/crc/crc32c.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>
#include <vector>

#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/utils/error/data.hpp"
#include "server/remote/files/file_system.hpp"
#include "server/remote/files/store.hpp"

namespace duckdb {

class BufferManager;

}  // namespace duckdb
namespace irs::httpfs {

struct UploadConfig {
  uint64_t max_file_size = 0;
  uint32_t max_parts = 0;
  uint32_t parts_in_flight = 20;
  uint64_t initial_part_size = 0;
  uint32_t growth_interval = 0;
  uint64_t maximum_part_size = 0;
  bool checksum = false;
  bool exclusive = false;
  bool incremental = false;
  uint32_t commit_every = 0;

  static UploadConfig Create(const UploadPolicy& policy, uint64_t max_file_size,
                             uint64_t max_parts);

  uint64_t TargetPartSize(size_t reserved) const noexcept;
  uint64_t DirectPartSize(size_t reserved, uint64_t remaining) const noexcept;
};

class Upload {
 public:
  class Claim {
   public:
    explicit Claim(Upload& upload) noexcept : _upload{&upload} {}
    Claim(Claim&& other) noexcept
      : _upload{std::exchange(other._upload, nullptr)} {}
    Claim& operator=(Claim&&) = delete;
    ~Claim();

    void Finish();

   private:
    friend class Upload;
    Upload* _upload;
  };

  Upload(std::shared_ptr<Store> store, std::string key,
         duckdb::BufferManager& buffers, UploadConfig config,
         std::shared_ptr<QueryState> query);
  ~Upload();

  Claim Write(duckdb::const_data_ptr_t data, uint64_t size, uint64_t location,
              absl::crc32c_t held_crc,
              std::unique_ptr<duckdb::FileWriteHold> hold);
  std::string Commit();
  std::string Finalize();
  bool Abort();

  static std::string EncodeChecksum(absl::crc32c_t crc);

 private:
  enum class Lifecycle : uint8_t {
    Active,
    Finalizing,
    Finalized,
    Aborting,
    Aborted,
  };
  enum class Start : uint8_t {
    NotStarted,
    Running,
    Started,
    Failed,
  };
  enum class Cleanup : uint8_t {
    None,
    Running,
    Done,
  };

  struct Buffered {
    duckdb::BufferHandle buffer;
    uint64_t capacity = 0;
    uint64_t size = 0;
    std::vector<std::span<const char>> pieces;
    std::vector<std::unique_ptr<duckdb::FileWriteHold>> holds;
    absl::crc32c_t crc{0};

    bool Held() const { return !buffer.IsValid(); }
    char* Data() { return reinterpret_cast<char*>(buffer.GetDataMutable()); }
    Body Pieces(std::span<const char>& whole);
  };

  struct Part {
    uint64_t offset = 0;
    std::unique_ptr<Buffered> buffered;
    duckdb::const_data_ptr_t data = nullptr;
    uint64_t size = 0;
    absl::crc32c_t crc{0};
    uint32_t number = 0;
  };

  struct Failure {
    std::shared_ptr<const duckdb::ErrorData> primary;
    std::shared_ptr<const duckdb::ErrorData> abort;
  };

  class PartTask;

  void BeginWrite();
  std::unique_ptr<Buffered> BeginFinalize(bool& done);
  void Release();
  void Latch(duckdb::ErrorData error, bool ambiguous)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void LatchLocked(std::shared_ptr<const duckdb::ErrorData> error,
                   bool ambiguous) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  [[noreturn]] void Fail(duckdb::ErrorData error, bool ambiguous);
  std::string ClaimCleanup() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::shared_ptr<const duckdb::ErrorData> SendAbort(
    const std::string& upload) noexcept;
  void RunCleanup(const std::string& upload) noexcept;
  [[noreturn]] static void Throw(const Failure& failure);
  void ThrowIfFailed();
  std::vector<Part> Prepare(duckdb::const_data_ptr_t data, uint64_t size,
                            uint64_t location, absl::crc32c_t held_crc,
                            std::unique_ptr<duckdb::FileWriteHold> hold);
  std::unique_ptr<Buffered> Allocate(uint64_t capacity);
  uint64_t Append(Buffered& buffered, duckdb::const_data_ptr_t data,
                  uint64_t size) const;
  void Reserve(std::vector<Part>& parts, duckdb::const_data_ptr_t data,
               uint64_t size) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Reserve(std::vector<Part>& parts, std::unique_ptr<Buffered> buffered)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  std::string EnsureStarted();
  void Send(Part& part);
  std::string Complete(bool last);
  bool InBackground() const;
  void Schedule(Part part);
  void SendInBackground(Part& part) noexcept;
  void FinishBackground() noexcept;
  void AwaitBackground() noexcept;
  void AwaitFailed() noexcept;

  std::shared_ptr<Store> _store;
  const std::string _key;
  duckdb::BufferManager& _buffers;
  const UploadConfig _config;
  const std::shared_ptr<QueryState> _query;

  absl::Mutex _mutex;
  Lifecycle _lifecycle ABSL_GUARDED_BY(_mutex) = Lifecycle::Active;
  Start _start ABSL_GUARDED_BY(_mutex) = Start::NotStarted;
  Cleanup _cleanup ABSL_GUARDED_BY(_mutex) = Cleanup::None;
  bool _ambiguous ABSL_GUARDED_BY(_mutex) = false;
  bool _abort_suppressed ABSL_GUARDED_BY(_mutex) = false;
  uint32_t _operations ABSL_GUARDED_BY(_mutex) = 0;
  uint32_t _in_flight ABSL_GUARDED_BY(_mutex) = 0;
  uint32_t _committed ABSL_GUARDED_BY(_mutex) = 0;
  absl::crc32c_t _crc ABSL_GUARDED_BY(_mutex){0};
  std::unique_ptr<duckdb::TaskExecutor> _executor ABSL_GUARDED_BY(_mutex);
  uint64_t _next_offset ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _reserved_bytes ABSL_GUARDED_BY(_mutex) = 0;
  std::unique_ptr<Buffered> _buffered ABSL_GUARDED_BY(_mutex);
  std::string _upload ABSL_GUARDED_BY(_mutex);
  std::vector<UploadPart> _parts ABSL_GUARDED_BY(_mutex);
  Failure _failure ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs::httpfs
