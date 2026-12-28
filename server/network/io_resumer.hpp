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

#include <atomic>
#include <coroutine>
#include <cstdint>
#include <memory>
#include <yaclib/exe/job.hpp>

#include "server/network/cpu_resumer.hpp"
#include "server/network/io/asio_ns.hpp"

namespace sdb::network {

class IoResumer final : public Resumable,
                        public std::enable_shared_from_this<IoResumer> {
 public:
  explicit IoResumer(asio_ns::any_io_executor executor)
    : _executor{std::move(executor)} {}

  class [[nodiscard]] Awaiter {
   public:
    explicit Awaiter(IoResumer& runner) noexcept : _runner{runner} {}
    bool await_ready() const noexcept { return false; }
    template<typename Promise>
    void await_suspend(std::coroutine_handle<Promise> handle) noexcept {
      _runner._job = &handle.promise();
    }
    void await_resume() const noexcept {}

   private:
    IoResumer& _runner;
  };

  Awaiter Park() noexcept { return Awaiter{*this}; }

  void Finish() noexcept { _finished = true; }

  void RequestRun() noexcept final {
    if (_run.fetch_add(2, std::memory_order_acq_rel) == 0) {
      Post();
    }
  }

  void Start() noexcept {
    _finished = false;
    _run.fetch_add(1, std::memory_order_acq_rel);
    Post();
  }

 private:
  void Post() noexcept {
    asio_ns::post(_executor, [self = shared_from_this()] { self->Run(); });
  }

  void Run() noexcept {
    _run.exchange(1, std::memory_order_acq_rel);
    _job->Call();
    if (_finished) {
      return;
    }
    if (_run.fetch_sub(1, std::memory_order_acq_rel) != 1) {
      Post();
    }
  }

  asio_ns::any_io_executor _executor;
  yaclib::Job* _job = nullptr;
  bool _finished = false;
  std::atomic<uint32_t> _run{1};
};

}  // namespace sdb::network
