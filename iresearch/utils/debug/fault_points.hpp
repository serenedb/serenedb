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

#include <optional>
#include <string>
#include <string_view>

#ifdef SDB_FAULT_INJECTION

#include <cstdint>
#include <vector>

#include "iresearch/parallel/task_scheduler_token.hpp"

namespace duckdb {

struct FaultScope {
  const SchedulerAccount* session = nullptr;
  uint32_t database = 0;
};

struct FaultPoints {
  static bool Armed(std::string_view name) noexcept;
  static std::optional<std::string> ArmedValue(std::string_view name);
  static bool Arm(std::string_view name, FaultScope scope = {});
  static bool Disarm(std::string_view name, FaultScope scope = {});
  static void Clear(FaultScope scope = {}) noexcept;
  static std::vector<std::string> List(FaultScope scope = {});
  static void WaitWhileArmed(std::string_view name);
  static void ParkOnce(std::string_view name);
};

}  // namespace duckdb

#define SDB_IF_FAILURE(name) if (::duckdb::FaultPoints::Armed(name))
#define SDB_WAIT_ON_FAILURE(name) ::duckdb::FaultPoints::WaitWhileArmed(name)
#define SDB_PARK_ONCE_ON_FAILURE(name) ::duckdb::FaultPoints::ParkOnce(name)
#define SDB_FAILURE_ARMED(name) ::duckdb::FaultPoints::Armed(name)
#define SDB_FAILURE_VALUE(name) ::duckdb::FaultPoints::ArmedValue(name)
#else
#define SDB_IF_FAILURE(name) if constexpr (false)
#define SDB_WAIT_ON_FAILURE(name)
#define SDB_PARK_ONCE_ON_FAILURE(name)
#define SDB_FAILURE_ARMED(name) false
#define SDB_FAILURE_VALUE(name) std::optional<std::string>()
#endif
