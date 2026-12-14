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

#include "iresearch/adbc/adbc_driver.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <array>
#include <type_traits>

#include "iresearch/common/enums/role_capability.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

#ifdef __APPLE__
constexpr std::string_view kLibrarySuffix = ".dylib";
#else
constexpr std::string_view kLibrarySuffix = ".so";
#endif

using AdbcInit = std::remove_pointer_t<AdbcDriverInitFunc>;

std::string_view FileName(std::string_view path) {
  const auto slash = path.rfind('/');
  return slash == std::string_view::npos ? path : path.substr(slash + 1);
}

std::string_view LibraryStem(std::string_view path) {
  auto stem = FileName(path);
  absl::ConsumePrefix(&stem, "lib");
  return stem.substr(0, stem.find('.'));
}

std::string_view StatusName(AdbcStatusCode status) {
  switch (status) {
    case ADBC_STATUS_NOT_IMPLEMENTED:
      return "not implemented";
    case ADBC_STATUS_NOT_FOUND:
      return "not found";
    case ADBC_STATUS_INVALID_ARGUMENT:
      return "invalid argument";
    case ADBC_STATUS_INVALID_STATE:
      return "invalid state";
    case ADBC_STATUS_IO:
      return "I/O error";
    case ADBC_STATUS_UNAUTHENTICATED:
      return "unauthenticated";
    case ADBC_STATUS_UNAUTHORIZED:
      return "unauthorized";
    default:
      return "unknown error";
  }
}

std::string ErrorText(AdbcStatusCode status, AdbcError& error) {
  absl::Cleanup release = [&] {
    if (error.release) {
      error.release(&error);
    }
  };
  if (error.message) {
    return error.message;
  }
  return absl::StrCat(StatusName(status), " (ADBC status ", status, ")");
}

// Fills driver and returns the ADBC version it was initialized with, or 0 and
// the reason in error.
int32_t InitDriver(const irs::DriverLibrary& library, AdbcDriver& driver,
                   std::string& error) {
  const auto entrypoint = AdbcEntrypoint(library.Path());
  auto* init = library.Symbol<AdbcInit>(entrypoint);
  if (!init) {
    init = library.Symbol<AdbcInit>("AdbcDriverInit");
  }
  if (!init) {
    error = absl::StrCat("it exports neither ", entrypoint,
                         " nor AdbcDriverInit, so it is not an ADBC driver");
    return 0;
  }
  for (const int32_t version : {ADBC_VERSION_1_1_0, ADBC_VERSION_1_0_0}) {
    driver = {};
    AdbcError adbc_error = ADBC_ERROR_INIT;
    const auto status = init(version, &driver, &adbc_error);
    if (status == ADBC_STATUS_OK) {
      error.clear();
      return version;
    }
    error = ErrorText(status, adbc_error);
    if (status != ADBC_STATUS_NOT_IMPLEMENTED) {
      error = absl::StrCat("its initialization failed: ", error);
      return 0;
    }
  }
  error = absl::StrCat(
    "it supports neither ADBC 1.1.0 nor ADBC 1.0.0, the versions this "
    "server speaks: ",
    error);
  return 0;
}

void ReleaseDriver(AdbcDriver& driver) noexcept {
  if (driver.release) {
    AdbcError error = ADBC_ERROR_INIT;
    driver.release(&driver, &error);
    if (error.release) {
      error.release(&error);
    }
  }
}

std::string VerifyDriver(const irs::DriverLibrary& library) {
  AdbcDriver driver{};
  std::string error;
  if (InitDriver(library, driver, error) != 0) {
    ReleaseDriver(driver);
  }
  return error;
}

std::string DriverVersion(const irs::DriverLibrary& library) {
  AdbcDriver driver{};
  std::string error;
  const auto version = InitDriver(library, driver, error);
  if (version == 0) {
    return {};
  }
  ReleaseDriver(driver);
  return absl::StrCat("ADBC ", version / 1000000, ".", version / 1000 % 1000,
                      ".", version % 1000);
}

void Check(AdbcStatusCode status, AdbcError& error, std::string_view action,
           std::string_view object = {}) {
  if (status != ADBC_STATUS_OK) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver could not ", action, object, ": ",
                            ErrorText(status, error)));
  }
}

}  // namespace

std::string AdbcEntrypoint(std::string_view library_path) {
  std::string entrypoint;
  for (const auto word : absl::StrSplit(
         LibraryStem(library_path), absl::ByAnyChar("_-"), absl::SkipEmpty{})) {
    entrypoint.push_back(absl::ascii_toupper(word.front()));
    entrypoint.append(word.substr(1));
  }
  if (!entrypoint.starts_with("Adbc")) {
    entrypoint.insert(0, "Adbc");
  }
  entrypoint.append("Init");
  return entrypoint;
}

const irs::DriverLibrary& LoadAdbcDriver(ClientContext& context,
                                         std::string_view driver) {
  if (driver.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the ADBC driver name is empty"));
  }
  const bool pinned = driver.contains('/');
  if (pinned) {
    context.CheckFileAccess(std::string{driver},
                            RoleCapability::ReadServerFiles);
  }
  const auto filename =
    pinned ? std::string{FileName(driver)}
           : absl::StrCat("libadbc_driver_", driver, kLibrarySuffix);
  const std::array<std::string_view, 1> filenames{filename};
  const irs::DriverSpec spec{
    .name = LibraryStem(filename),
    .env_var = "SDB_ADBC_DRIVER_PATH",
    .default_filenames = filenames,
    .install_hint =
      "Install the ADBC driver of the database, or pass the path of its "
      "library as the driver.",
    .verify = VerifyDriver,
    .version = DriverVersion,
  };
  return irs::LoadDriver(spec, pinned ? driver : std::string_view{});
}

AdbcStream::AdbcStream(const AdbcRequest& request) {
  absl::Cleanup release = [&] { Release(); };
  std::string init_error;
  if (InitDriver(*request.library, _driver, init_error) == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver at ", request.library->Path(),
                            " is not usable: ", init_error));
  }
  AdbcError error = ADBC_ERROR_INIT;
  Check(_driver.DatabaseNew(&_database, &error), error, "create a database");
  _database.private_driver = &_driver;
  for (const auto& option : request.options) {
    Check(_driver.DatabaseSetOption(&_database, option.key.c_str(),
                                    option.value.c_str(), &error),
          error, "set the option ", option.key);
  }
  Check(_driver.DatabaseInit(&_database, &error), error, "open the database");
  Check(_driver.ConnectionNew(&_connection, &error), error,
        "create a connection");
  _connection.private_driver = &_driver;
  Check(_driver.ConnectionInit(&_connection, &_database, &error), error,
        "connect");
  Check(_driver.StatementNew(&_connection, &_statement, &error), error,
        "create a statement");
  _statement.private_driver = &_driver;
  Check(
    _driver.StatementSetSqlQuery(&_statement, request.query.c_str(), &error),
    error, "prepare the query");
  Check(_driver.StatementExecuteQuery(&_statement, &arrow_array_stream, nullptr,
                                      &error),
        error, "run the query");
  std::move(release).Cancel();
}

void AdbcStream::Release() noexcept {
  if (arrow_array_stream.release) {
    arrow_array_stream.release(&arrow_array_stream);
  }
  AdbcError error = ADBC_ERROR_INIT;
  const auto drop = [&](AdbcStatusCode status) {
    if (status != ADBC_STATUS_OK && error.release) {
      error.release(&error);
    }
  };
  if (_statement.private_data) {
    drop(_driver.StatementRelease(&_statement, &error));
  }
  if (_connection.private_data) {
    drop(_driver.ConnectionRelease(&_connection, &error));
  }
  if (_database.private_data) {
    drop(_driver.DatabaseRelease(&_database, &error));
  }
  ReleaseDriver(_driver);
}

}  // namespace duckdb
