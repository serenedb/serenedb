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

#include "iresearch/httpfs/upload.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include <cstring>
#include <iresearch/common/exception.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/storage_info.hpp>

namespace irs::httpfs {
namespace {

constexpr uint32_t kTiers = 11;
constexpr uint64_t kBlock = duckdb::Storage::DEFAULT_BLOCK_SIZE +
                            duckdb::Storage::DEFAULT_BLOCK_HEADER_SIZE;

uint64_t PartSize(uint64_t initial, uint32_t interval, size_t completed,
                  uint64_t maximum) {
  auto result = initial;
  for (auto doublings = completed / interval;
       doublings != 0 && result < maximum; --doublings) {
    result = result > maximum / 2 ? maximum : result * 2;
  }
  return result;
}

bool Covers(uint64_t initial, uint64_t max_file_size, uint32_t max_parts,
            uint32_t interval, uint64_t maximum) {
  uint64_t capacity = 0;
  for (uint32_t completed = 0; completed < max_parts;) {
    const auto part = PartSize(initial, interval, completed, maximum);
    const auto count = std::min(interval, max_parts - completed);
    if (part > (max_file_size - std::min(capacity, max_file_size)) / count) {
      return true;
    }
    capacity += part * count;
    if (capacity >= max_file_size) {
      return true;
    }
    completed += count;
  }
  return false;
}

}  // namespace

UploadConfig UploadConfig::Create(const UploadPolicy& policy,
                                  uint64_t max_file_size, uint64_t max_parts) {
  if (policy.min_part == 0 || policy.max_part < policy.min_part ||
      policy.max_parts == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid multipart upload policy"));
  }
  if (policy.adaptive &&
      (policy.min_part % kBlock != 0 || policy.max_part % kBlock != 0)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Adaptive multipart upload part sizes must be block aligned"));
  }
  if (max_file_size == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("s3_uploader_max_filesize must be greater than zero"));
  }
  if (max_parts == 0 || max_parts > policy.max_parts) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("s3_uploader_max_parts_per_file must be between 1 and ",
              policy.max_parts));
  }
  const auto required =
    max_file_size / max_parts + (max_file_size % max_parts != 0);
  if (required > policy.max_part) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("s3_uploader_max_filesize exceeds the size "
                            "supported by s3_uploader_max_parts_per_file"));
  }
  if (policy.max_object != 0 && max_file_size > policy.max_object) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("s3_uploader_max_filesize exceeds the provider's "
                            "maximum object size"));
  }
  UploadConfig result{
    .max_file_size = max_file_size,
    .max_parts = static_cast<uint32_t>(max_parts),
    .maximum_part_size = policy.max_part,
    .checksum = policy.checksum,
    .incremental = policy.incremental,
    .commit_every = policy.commit_every,
  };
  if (!policy.adaptive) {
    auto size = policy.min_part;
    while (size < required && size <= policy.max_part / 2) {
      size *= 2;
    }
    result.initial_part_size = size >= required ? size : policy.max_part;
    return result;
  }
  result.growth_interval =
    result.max_parts / kTiers + (result.max_parts % kTiers != 0);
  auto lower = policy.min_part / kBlock;
  auto upper = policy.max_part / kBlock;
  while (lower < upper) {
    const auto middle = lower + (upper - lower) / 2;
    if (Covers(middle * kBlock, max_file_size, result.max_parts,
               result.growth_interval, policy.max_part)) {
      upper = middle;
    } else {
      lower = middle + 1;
    }
  }
  result.initial_part_size = lower * kBlock;
  return result;
}

uint64_t UploadConfig::TargetPartSize(size_t reserved) const noexcept {
  if (growth_interval == 0) {
    return initial_part_size;
  }
  return PartSize(initial_part_size, growth_interval, reserved,
                  maximum_part_size);
}

uint64_t UploadConfig::DirectPartSize(size_t reserved,
                                      uint64_t remaining) const noexcept {
  const auto target = TargetPartSize(reserved);
  return growth_interval == 0 ? target : std::min(remaining, maximum_part_size);
}

class Upload::PartTask final : public duckdb::BaseExecutorTask {
 public:
  PartTask(duckdb::TaskExecutor& executor, Upload& upload, Part part)
    : duckdb::BaseExecutorTask{executor},
      _upload{upload},
      _part{std::move(part)} {}

  void ExecuteTask() final { _upload.SendInBackground(_part); }

  void Cancel() final {
    try {
      _upload.Latch(duckdb::ErrorData{duckdb::IOException(
                      "Upload of part %llu of \"%s\" was dropped before it ran",
                      static_cast<unsigned long long>(_part.number),
                      _upload._store->Display(_upload._key))},
                    false);
    } catch (...) {
    }
    _upload.FinishBackground();
  }

  std::string TaskType() const final { return "UploadPartTask"; }

 private:
  Upload& _upload;
  Part _part;
};

Upload::Claim::~Claim() {
  if (_upload) {
    try {
      _upload->Release();
    } catch (...) {
    }
  }
}

void Upload::Claim::Finish() {
  if (auto* upload = std::exchange(_upload, nullptr)) {
    upload->Release();
  }
}

Upload::Upload(std::shared_ptr<Store> store, std::string key,
               duckdb::BufferManager& buffers, UploadConfig config)
  : _store{std::move(store)},
    _key{std::move(key)},
    _buffers{buffers},
    _config{config} {}

Upload::~Upload() = default;

std::string Upload::EncodeChecksum(absl::crc32c_t crc) {
  const auto value = static_cast<uint32_t>(crc);
  const char bytes[] = {
    static_cast<char>(value >> 24), static_cast<char>(value >> 16),
    static_cast<char>(value >> 8), static_cast<char>(value)};
  return absl::Base64Escape({bytes, sizeof(bytes)});
}

void Upload::Throw(const Failure& failure) {
  if (!failure.abort) {
    failure.primary->Throw();
  }
  throw duckdb::Exception(failure.primary->ExtraInfo(), failure.primary->Type(),
                          failure.primary->RawMessage() + "\n\nAdditionally, " +
                            failure.abort->RawMessage());
}

void Upload::AwaitFailed() noexcept {
  {
    absl::MutexLock lock{&_mutex};
    if (!_failure.primary || _cleanup == Cleanup::Done) {
      return;
    }
  }
  AwaitBackground();
}

void Upload::BeginWrite() {
  AwaitFailed();
  Failure failure;
  const char* message = nullptr;
  {
    absl::MutexLock lock{&_mutex};
    auto settled = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
      return !_failure.primary || _cleanup == Cleanup::Done;
    };
    if (!settled()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition{&settled});
    }
    if (_failure.primary) {
      failure = _failure;
    } else if (_lifecycle == Lifecycle::Aborting ||
               _lifecycle == Lifecycle::Aborted) {
      message = "Cannot write to an aborted upload";
    } else if (_lifecycle == Lifecycle::Finalizing) {
      message = "Concurrent upload operations are not supported";
    } else if (_lifecycle == Lifecycle::Finalized) {
      message = "Cannot write to a finalized upload";
    } else {
      ++_operations;
    }
  }
  if (failure.primary) {
    Throw(failure);
  }
  if (message) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG(message));
  }
}

std::unique_ptr<Upload::Buffered> Upload::BeginFinalize(bool& done) {
  AwaitFailed();
  done = false;
  Failure failure;
  const char* message = nullptr;
  std::unique_ptr<Buffered> result;
  {
    absl::MutexLock lock{&_mutex};
    auto settled = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
      return !_failure.primary || _cleanup == Cleanup::Done;
    };
    if (!settled()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition{&settled});
    }
    if (_failure.primary) {
      failure = _failure;
    } else if (_lifecycle == Lifecycle::Aborting ||
               _lifecycle == Lifecycle::Aborted) {
      message = "Cannot finalize an aborted upload";
    } else if (_lifecycle == Lifecycle::Finalizing || _operations != 0) {
      message = "Concurrent upload operations are not supported";
    } else if (_lifecycle == Lifecycle::Finalized) {
      done = true;
    } else {
      _lifecycle = Lifecycle::Finalizing;
      ++_operations;
      result = std::move(_buffered);
    }
  }
  if (failure.primary) {
    Throw(failure);
  }
  if (message) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG(message));
  }
  return result;
}

void Upload::LatchLocked(std::shared_ptr<const duckdb::ErrorData> error,
                         bool ambiguous) {
  if (!_failure.primary) {
    _failure.primary = std::move(error);
    _ambiguous = ambiguous;
  }
  if (ambiguous) {
    _abort_suppressed = true;
  }
  if (_lifecycle == Lifecycle::Finalizing) {
    _lifecycle = Lifecycle::Active;
  }
}

void Upload::Latch(duckdb::ErrorData error, bool ambiguous) {
  auto stored = std::make_shared<const duckdb::ErrorData>(std::move(error));
  absl::MutexLock lock{&_mutex};
  LatchLocked(std::move(stored), ambiguous);
}

std::string Upload::ClaimCleanup() {
  if (!_failure.primary || _operations != 0 || _in_flight != 0 ||
      _cleanup != Cleanup::None) {
    return {};
  }
  if (_ambiguous || _upload.empty() || _abort_suppressed) {
    _cleanup = Cleanup::Done;
    return {};
  }
  _cleanup = Cleanup::Running;
  return _upload;
}

void Upload::RunCleanup(const std::string& upload) noexcept {
  std::shared_ptr<const duckdb::ErrorData> error;
  try {
    duckdb::TaskScheduler::InterruptScope held;
    _store->UploadAbort(_key, upload);
  } catch (std::exception& ex) {
    duckdb::ErrorData data{ex};
    error = std::make_shared<const duckdb::ErrorData>(
      data.Type(), "Failed to abort the multipart upload of \"" +
                     _store->Display(_key) + "\": " + data.RawMessage());
  } catch (...) {
  }
  absl::MutexLock lock{&_mutex};
  if (error && !_failure.abort) {
    _failure.abort = std::move(error);
  }
  _cleanup = Cleanup::Done;
}

void Upload::Release() {
  {
    absl::MutexLock lock{&_mutex};
    if (!_failure.primary) {
      --_operations;
      return;
    }
  }
  AwaitBackground();
  std::string upload;
  Failure failure;
  {
    absl::MutexLock lock{&_mutex};
    --_operations;
    upload = ClaimCleanup();
    auto cleaned = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
      return !upload.empty() || _cleanup == Cleanup::Done;
    };
    if (!cleaned()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition{&cleaned});
    }
    failure = _failure;
  }
  if (!upload.empty()) {
    RunCleanup(upload);
    absl::MutexLock lock{&_mutex};
    failure = _failure;
  }
  Throw(failure);
}

void Upload::Fail(duckdb::ErrorData error, bool ambiguous) {
  Latch(std::move(error), ambiguous);
  Release();
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("A failed upload did not rethrow its error"));
}

void Upload::ThrowIfFailed() {
  Failure failure;
  {
    absl::MutexLock lock{&_mutex};
    failure = _failure;
  }
  if (failure.primary) {
    Throw(failure);
  }
}

Body Upload::Buffered::Pieces(std::span<const char>& whole) {
  if (Held()) {
    return pieces;
  }
  whole = {Data(), size};
  return {&whole, 1};
}

std::unique_ptr<Upload::Buffered> Upload::Allocate(uint64_t capacity) {
  auto result = std::make_unique<Buffered>();
  result->buffer = _buffers.Allocate(duckdb::MemoryTag::EXTENSION, capacity);
  result->capacity = capacity;
  return result;
}

uint64_t Upload::Append(Buffered& buffered, duckdb::const_data_ptr_t data,
                        uint64_t size) const {
  const auto copied = std::min(size, buffered.capacity - buffered.size);
  auto* target = buffered.Data() + buffered.size;
  if (_config.checksum) {
    buffered.crc = absl::MemcpyCrc32c(target, data, copied, buffered.crc);
  } else {
    std::memcpy(target, data, copied);
  }
  buffered.size += copied;
  return copied;
}

void Upload::Reserve(std::vector<Part>& parts, duckdb::const_data_ptr_t data,
                     uint64_t size) {
  if (_parts.size() >= _config.max_parts) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("Upload exceeds the configured maximum of ",
                            _config.max_parts, " multipart parts"));
  }
  absl::crc32c_t crc{0};
  if (_config.checksum) {
    crc = absl::ComputeCrc32c(
      {reinterpret_cast<const char*>(data), static_cast<size_t>(size)});
    _crc = absl::ConcatCrc32c(_crc, crc, size);
  }
  _parts.emplace_back();
  parts.push_back({.number = static_cast<uint32_t>(_parts.size()),
                   .offset = _reserved_bytes,
                   .data = data,
                   .size = size,
                   .crc = crc});
  _reserved_bytes += size;
}

void Upload::Reserve(std::vector<Part>& parts,
                     std::unique_ptr<Buffered> buffered) {
  if (_parts.size() >= _config.max_parts) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("Upload exceeds the configured maximum of ",
                            _config.max_parts, " multipart parts"));
  }
  if (_config.checksum) {
    _crc = absl::ConcatCrc32c(_crc, buffered->crc, buffered->size);
  }
  _parts.emplace_back();
  const auto size = buffered->size;
  const auto crc = buffered->crc;
  const auto* data =
    buffered->Held()
      ? nullptr
      : reinterpret_cast<duckdb::const_data_ptr_t>(buffered->Data());
  parts.push_back({.number = static_cast<uint32_t>(_parts.size()),
                   .offset = _reserved_bytes,
                   .buffered = std::move(buffered),
                   .data = data,
                   .size = size,
                   .crc = crc});
  _reserved_bytes += size;
}

std::vector<Upload::Part> Upload::Prepare(
  duckdb::const_data_ptr_t data, uint64_t size, uint64_t location,
  absl::crc32c_t held_crc, std::unique_ptr<duckdb::FileWriteHold> hold) {
  std::vector<Part> parts;
  Failure failure;
  {
    absl::MutexLock lock{&_mutex};
    auto ready = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
      return location <= _next_offset || _failure.primary;
    };
    if (!ready()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition{&ready});
    }
    if (_failure.primary) {
      failure = _failure;
    } else if (location != _next_offset) {
      throw duckdb::IOException(
        "Writes must be sequential: expected offset %llu, got %llu",
        static_cast<unsigned long long>(_next_offset),
        static_cast<unsigned long long>(location));
    } else if (size > _config.max_file_size - _next_offset) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("Upload exceeds the configured maximum file "
                              "size of ",
                              _config.max_file_size, " bytes"));
    } else if (hold && (!_buffered || _buffered->Held())) {
      if (size != 0) {
        if (_buffered &&
            _buffered->size >= _config.TargetPartSize(_parts.size())) {
          Reserve(parts, std::move(_buffered));
        }
        if (!_buffered) {
          _buffered = std::make_unique<Buffered>();
        }
        _buffered->pieces.emplace_back(reinterpret_cast<const char*>(data),
                                       size);
        _buffered->holds.push_back(std::move(hold));
        _buffered->crc = absl::ConcatCrc32c(_buffered->crc, held_crc, size);
        _buffered->size += size;
      }
      _next_offset += size;
    } else {
      if (_buffered && _buffered->Held()) {
        auto copy = Allocate(
          std::max(_buffered->size, _config.TargetPartSize(_parts.size())));
        for (const auto& piece : _buffered->pieces) {
          std::memcpy(copy->Data() + copy->size, piece.data(), piece.size());
          copy->size += piece.size();
        }
        copy->crc = _buffered->crc;
        _buffered = std::move(copy);
      }
      auto buffered = std::move(_buffered);
      uint64_t offset = 0;
      if (buffered && size != 0) {
        if (buffered->size == buffered->capacity) {
          Reserve(parts, std::move(buffered));
        } else {
          offset = Append(*buffered, data, size);
          if (buffered->size == buffered->capacity && offset < size) {
            Reserve(parts, std::move(buffered));
          }
        }
      }
      while (offset < size) {
        const auto remaining = size - offset;
        const auto target = _config.TargetPartSize(_parts.size());
        if (_parts.empty() ? remaining <= target : remaining < target) {
          buffered = Allocate(target);
          offset += Append(*buffered, data + offset, remaining);
          break;
        }
        const auto direct = _config.DirectPartSize(_parts.size(), remaining);
        Reserve(parts, data + offset, direct);
        offset += direct;
      }
      _buffered = std::move(buffered);
      _next_offset += size;
    }
  }
  if (failure.primary) {
    Throw(failure);
  }
  return parts;
}

std::string Upload::EnsureStarted() {
  Failure failure;
  {
    absl::MutexLock lock{&_mutex};
    auto started = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
      return _start != Start::Running || _failure.primary;
    };
    if (!started()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition{&started});
    }
    if (_failure.primary) {
      failure = _failure;
    } else if (_start == Start::Started) {
      return _upload;
    } else if (_start == Start::Failed) {
      failure = _failure;
    } else {
      _start = Start::Running;
    }
  }
  if (failure.primary) {
    Throw(failure);
  }
  std::string upload;
  try {
    upload = _store->UploadBegin(_key, _config.checksum, _config.exclusive);
  } catch (AmbiguousUpload& ex) {
    absl::MutexLock lock{&_mutex};
    _start = Start::Failed;
    LatchLocked(std::make_shared<const duckdb::ErrorData>(ex), true);
    throw;
  } catch (std::exception& ex) {
    absl::MutexLock lock{&_mutex};
    _start = Start::Failed;
    LatchLocked(std::make_shared<const duckdb::ErrorData>(ex), false);
    throw;
  }
  absl::MutexLock lock{&_mutex};
  _upload = upload;
  _start = Start::Started;
  if (_failure.primary) {
    failure = _failure;
  }
  if (failure.primary) {
    Throw(failure);
  }
  return upload;
}

void Upload::Send(Part& part) {
  const auto upload = EnsureStarted();
  ThrowIfFailed();
  std::span<const char> whole;
  if (!part.buffered) {
    whole = {reinterpret_cast<const char*>(part.data),
             static_cast<size_t>(part.size)};
  }
  const Body body =
    part.buffered ? part.buffered->Pieces(whole) : Body{&whole, 1};
  auto sent = _store->Upload(_key, upload, part.number, part.offset, body,
                             static_cast<uint32_t>(part.crc), _config.checksum);
  Failure failure;
  {
    absl::MutexLock lock{&_mutex};
    if (_failure.primary) {
      failure = _failure;
    } else {
      _parts[part.number - 1] = std::move(sent);
    }
  }
  if (failure.primary) {
    Throw(failure);
  }
}

std::string Upload::Complete(bool last) {
  std::string upload;
  std::vector<UploadPart> parts;
  absl::crc32c_t crc{0};
  uint64_t size = 0;
  {
    absl::MutexLock lock{&_mutex};
    for (const auto& part : _parts) {
      if (part.id.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("The multipart upload is missing a part"));
      }
    }
    upload = _upload;
    parts = _parts;
    crc = _crc;
    size = _reserved_bytes;
  }
  auto etag =
    _store->UploadComplete(_key, upload, parts, static_cast<uint32_t>(crc),
                           size, _config.checksum, _config.exclusive, last);
  absl::MutexLock lock{&_mutex};
  _committed = static_cast<uint32_t>(parts.size());
  return etag;
}

bool Upload::InBackground() const {
  if (_config.parts_in_flight <= 1) {
    return false;
  }
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(_buffers.GetDatabase());
  return scheduler.HasWorkers() && scheduler.NumberOfAsyncThreads() != 0;
}

void Upload::Schedule(Part part) {
  duckdb::TaskExecutor* executor = nullptr;
  Failure failure;
  {
    absl::MutexLock lock{&_mutex};
    if (_failure.primary) {
      failure = _failure;
    } else {
      if (!_executor) {
        _executor = std::make_unique<duckdb::TaskExecutor>(
          duckdb::TaskScheduler::GetScheduler(_buffers.GetDatabase()),
          duckdb::TaskScheduler::CurrentAccount(),
          duckdb::TaskSchedulerType::ASYNC);
      }
      executor = _executor.get();
    }
  }
  if (failure.primary) {
    Throw(failure);
  }
  auto task = std::make_unique<PartTask>(*executor, *this, std::move(part));
  {
    absl::MutexLock lock{&_mutex};
    ++_in_flight;
  }
  executor->ScheduleTask(std::move(task), _config.parts_in_flight);
}

void Upload::SendInBackground(Part& part) noexcept {
  try {
    try {
      Send(part);
    } catch (AmbiguousUpload& ex) {
      Latch(duckdb::ErrorData{ex}, true);
    } catch (std::exception& ex) {
      Latch(duckdb::ErrorData{ex}, false);
    }
  } catch (...) {
  }
  part.buffered.reset();
  FinishBackground();
}

void Upload::FinishBackground() noexcept {
  std::string upload;
  {
    absl::MutexLock lock{&_mutex};
    --_in_flight;
    upload = ClaimCleanup();
  }
  if (!upload.empty()) {
    RunCleanup(upload);
  }
}

void Upload::AwaitBackground() noexcept {
  duckdb::TaskExecutor* executor = nullptr;
  {
    absl::MutexLock lock{&_mutex};
    executor = _executor.get();
  }
  if (executor) {
    executor->Join();
  }
}

Upload::Claim Upload::Write(duckdb::const_data_ptr_t data, uint64_t size,
                            uint64_t location, absl::crc32c_t held_crc,
                            std::unique_ptr<duckdb::FileWriteHold> hold) {
  BeginWrite();
  Claim claim{*this};
  try {
    auto parts = Prepare(data, size, location, held_crc, std::move(hold));
    for (auto& part : parts) {
      ThrowIfFailed();
      if (part.buffered && InBackground()) {
        Schedule(std::move(part));
      } else {
        Send(part);
      }
    }
    if (_config.commit_every != 0) {
      bool due = false;
      {
        absl::MutexLock lock{&_mutex};
        due = _parts.size() - _committed >= _config.commit_every;
      }
      if (due) {
        AwaitBackground();
        ThrowIfFailed();
        Complete(false);
      }
    }
    return claim;
  } catch (AmbiguousUpload& ex) {
    claim._upload = nullptr;
    Fail(duckdb::ErrorData{ex}, true);
  } catch (std::exception& ex) {
    claim._upload = nullptr;
    Fail(duckdb::ErrorData{ex}, false);
  }
}

std::string Upload::Commit() {
  if (!_config.incremental) {
    return Finalize();
  }
  BeginWrite();
  Claim claim{*this};
  try {
    std::vector<Part> parts;
    {
      absl::MutexLock lock{&_mutex};
      if (_buffered && _buffered->size != 0) {
        Reserve(parts, std::move(_buffered));
      }
    }
    for (auto& part : parts) {
      Send(part);
    }
    AwaitBackground();
    ThrowIfFailed();
    bool pending = false;
    {
      absl::MutexLock lock{&_mutex};
      pending = _parts.size() != _committed || _parts.empty();
    }
    std::string etag;
    if (pending) {
      EnsureStarted();
      etag = Complete(false);
    }
    claim.Finish();
    return etag;
  } catch (AmbiguousUpload& ex) {
    claim._upload = nullptr;
    Fail(duckdb::ErrorData{ex}, true);
  } catch (std::exception& ex) {
    claim._upload = nullptr;
    Fail(duckdb::ErrorData{ex}, false);
  }
}

std::string Upload::Finalize() {
  bool done = false;
  auto buffered = BeginFinalize(done);
  if (done) {
    return {};
  }
  try {
    bool multipart = false;
    {
      absl::MutexLock lock{&_mutex};
      multipart = !_parts.empty() || _committed != 0;
    }
    std::string etag;
    if (!multipart) {
      std::span<const char> whole;
      const Body body = buffered ? buffered->Pieces(whole) : Body{};
      etag = _store->Put(_key, body,
                         buffered ? static_cast<uint32_t>(buffered->crc) : 0,
                         _config.checksum, _config.exclusive);
    } else {
      if (buffered && buffered->size != 0) {
        std::vector<Part> parts;
        {
          absl::MutexLock lock{&_mutex};
          Reserve(parts, std::move(buffered));
        }
        Send(parts.front());
      }
      AwaitBackground();
      ThrowIfFailed();
      etag = Complete(true);
    }
    absl::MutexLock lock{&_mutex};
    --_operations;
    _lifecycle = Lifecycle::Finalized;
    return etag;
  } catch (AmbiguousUpload& ex) {
    Fail(duckdb::ErrorData{ex}, true);
  } catch (std::exception& ex) {
    Fail(duckdb::ErrorData{ex}, false);
  }
}

bool Upload::Abort() {
  std::string upload;
  std::unique_ptr<Buffered> discarded;
  Failure failure;
  bool owner = false;
  {
    absl::MutexLock lock{&_mutex};
    auto settled = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
      return _lifecycle != Lifecycle::Finalizing &&
             _lifecycle != Lifecycle::Aborting;
    };
    if (!settled()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition{&settled});
    }
    if (_lifecycle == Lifecycle::Finalized) {
      return false;
    }
    if (_lifecycle == Lifecycle::Aborted) {
      return true;
    }
    _lifecycle = Lifecycle::Aborting;
    auto idle = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
      return _operations == 0;
    };
    if (!idle()) {
      duckdb::TaskScheduler::BlockingScope blocking;
      _mutex.Await(absl::Condition{&idle});
    }
  }
  AwaitBackground();
  {
    absl::MutexLock lock{&_mutex};
    discarded = std::move(_buffered);
    if (_failure.primary) {
      auto cleaned = [&]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
        return _cleanup == Cleanup::Done;
      };
      if (!cleaned()) {
        duckdb::TaskScheduler::BlockingScope blocking;
        _mutex.Await(absl::Condition{&cleaned});
      }
      failure = _failure;
    } else if (!_upload.empty() && !_abort_suppressed) {
      _cleanup = Cleanup::Running;
      upload = _upload;
      owner = true;
    } else {
      _cleanup = Cleanup::Done;
    }
    if (!owner) {
      _lifecycle = Lifecycle::Aborted;
    }
  }
  discarded.reset();
  std::shared_ptr<const duckdb::ErrorData> abort_error;
  if (owner) {
    try {
      duckdb::TaskScheduler::InterruptScope held;
      _store->UploadAbort(_key, upload);
    } catch (std::exception& ex) {
      abort_error = std::make_shared<const duckdb::ErrorData>(ex);
    }
    absl::MutexLock lock{&_mutex};
    _cleanup = Cleanup::Done;
    _lifecycle = Lifecycle::Aborted;
  }
  if (failure.primary) {
    Throw(failure);
  }
  if (abort_error) {
    abort_error->Throw();
  }
  return true;
}

}  // namespace irs::httpfs
