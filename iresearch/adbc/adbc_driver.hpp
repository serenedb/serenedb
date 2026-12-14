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

#include <adbc.h>

#include <string>
#include <string_view>
#include <vector>

#include "iresearch/common/arrow/arrow_wrapper.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/driver_loader.hpp"

namespace duckdb {

struct AdbcOption {
  std::string key;
  std::string value;
};

struct AdbcRequest {
  const irs::DriverLibrary* library = nullptr;
  std::string query;
  std::vector<AdbcOption> options;
};

// The name the ADBC specification derives from a driver's file name:
// libadbc_driver_sqlite.so.2 -> AdbcDriverSqliteInit.
std::string AdbcEntrypoint(std::string_view library_path);

// driver is a path to the driver library, which pins that file, or a driver
// name: sqlite names libadbc_driver_sqlite.so, searched for in
// SDB_ADBC_DRIVER_PATH and then by the platform.
const irs::DriverLibrary& LoadAdbcDriver(ClientContext& context,
                                         std::string_view driver);

// The result of one query. It owns the driver's database, connection and
// statement, which the ADBC specification requires to outlive the stream.
class AdbcStream final : public ArrowArrayStreamWrapper {
 public:
  explicit AdbcStream(const AdbcRequest& request);
  ~AdbcStream() final { Release(); }

 private:
  void Release() noexcept;

  AdbcDriver _driver{};
  AdbcDatabase _database{};
  AdbcConnection _connection{};
  AdbcStatement _statement{};
};

}  // namespace duckdb
