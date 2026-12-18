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

#include <cstdlib>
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
    case ADBC_STATUS_ALREADY_EXISTS:
      return "already exists";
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
    error = ADBC_ERROR_INIT;
  };
  if (error.message) {
    return error.message;
  }
  return absl::StrCat(StatusName(status), " (ADBC status ", status, ")");
}

// Fills driver and returns the ADBC version it was initialized with, or 0 and
// the reason in error. An entry point the caller names is the only one
// tried.
int32_t InitDriver(const irs::DriverLibrary& library,
                   std::string_view entrypoint, AdbcDriver& driver,
                   std::string& error) {
  AdbcInit* init = nullptr;
  if (!entrypoint.empty()) {
    init = library.Symbol<AdbcInit>(entrypoint);
    if (!init) {
      error = absl::StrCat("it does not export the entry point ", entrypoint);
      return 0;
    }
  } else {
    const auto derived = AdbcEntrypoint(library.Path());
    init = library.Symbol<AdbcInit>(derived);
    if (!init) {
      init = library.Symbol<AdbcInit>("AdbcDriverInit");
    }
    if (!init) {
      error = absl::StrCat("it exports neither ", derived,
                           " nor AdbcDriverInit, so it is not an ADBC driver");
      return 0;
    }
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

std::string VerifyDriver(const irs::DriverLibrary& library,
                         std::string_view entrypoint) {
  AdbcDriver driver{};
  std::string error;
  if (InitDriver(library, entrypoint, driver, error) != 0) {
    ReleaseDriver(driver);
  }
  return error;
}

std::string VersionText(int32_t version) {
  return absl::StrCat("ADBC ", version / 1000000, ".", version / 1000 % 1000,
                      ".", version % 1000);
}

std::string DriverVersion(const irs::DriverLibrary& library,
                          std::string_view entrypoint) {
  AdbcDriver driver{};
  std::string error;
  const auto version = InitDriver(library, entrypoint, driver, error);
  if (version == 0) {
    return {};
  }
  ReleaseDriver(driver);
  return VersionText(version);
}

std::vector<std::string> DriverDirectories() {
  std::vector<std::string> directories;
  if (const char* config = std::getenv("XDG_CONFIG_HOME"); config && *config) {
    directories.push_back(absl::StrCat(config, "/adbc/drivers"));
  } else if (const char* home = std::getenv("HOME"); home && *home) {
    directories.push_back(absl::StrCat(home, "/.config/adbc/drivers"));
  }
  directories.emplace_back("/etc/adbc/drivers");
  return directories;
}

const irs::DriverLibrary& LoadAdbcDriver(ClientContext& context,
                                         std::string_view driver,
                                         std::string_view entrypoint) {
  if (driver.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("no ADBC driver is named"),
      ERR_HINT("Start the uri with the driver's name, as in "
               "sqlite:file.db or postgresql://host/db, or name the driver."));
  }
  const bool pinned = driver.contains('/');
  if (pinned) {
    context.CheckFileAccess(std::string{driver},
                            RoleCapability::ReadServerFiles);
  }
  auto name = LibraryStem(driver);
  absl::ConsumePrefix(&name, "adbc_driver_");
  const auto spec_name = absl::StrCat("adbc_", name);
  std::vector<std::string> filenames;
  if (pinned || driver.ends_with(kLibrarySuffix)) {
    filenames.emplace_back(FileName(driver));
  } else {
    filenames.push_back(absl::StrCat("libadbc_driver_", name, kLibrarySuffix));
    filenames.push_back(absl::StrCat("lib", name, kLibrarySuffix));
  }
  const std::vector<std::string_view> filename_views{filenames.begin(),
                                                     filenames.end()};
  const auto directories = DriverDirectories();
  const irs::DriverSpec spec{
    .name = spec_name,
    .env_var = "ADBC_DRIVER_PATH",
    .default_filenames = filename_views,
    .search_directories = directories,
    .install_hint =
      "Install the ADBC driver of the database, or pass the path of its "
      "library as the driver.",
    .verify = VerifyDriver,
    .version = DriverVersion,
    .argument = entrypoint,
  };
  return irs::LoadDriver(spec, pinned ? driver : std::string_view{});
}

template<typename F, typename... Args>
AdbcStatusCode Call(F* function, AdbcError& error, Args&&... args) {
  if (!function) {
    return ADBC_STATUS_NOT_IMPLEMENTED;
  }
  return function(std::forward<Args>(args)..., &error);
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

void AdbcCheck(AdbcStatusCode status, AdbcError& error, std::string_view action,
               std::string_view object) {
  if (status != ADBC_STATUS_OK) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver could not ", action, object, ": ",
                            ErrorText(status, error)));
  }
}

AdbcSource OpenAdbcSource(ClientContext& context, AdbcAddress address) {
  if (address.uri.starts_with("profile://") ||
      address.driver.starts_with("profile://")) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ADBC connection profiles are not supported"),
      ERR_HINT("Pass the driver and its options instead of the profile."));
  }
  if (address.driver.empty()) {
    const auto colon = address.uri.find(':');
    if (colon != std::string::npos) {
      address.driver = address.uri.substr(0, colon);
      if (!address.uri.substr(colon + 1).starts_with('/')) {
        address.uri.erase(0, colon + 1);
      }
    }
  }
  AdbcSource source{
    .library = &LoadAdbcDriver(context, address.driver, address.entrypoint),
    .entrypoint = std::move(address.entrypoint),
  };
  if (!address.uri.empty()) {
    source.options.emplace_back(ADBC_OPTION_URI, std::move(address.uri));
  }
  for (auto& option : address.options) {
    source.options.push_back(std::move(option));
  }
  return source;
}

std::string AdbcDriverVersion(const AdbcSource& source) {
  AdbcDriver driver{};
  std::string error;
  const auto version =
    InitDriver(*source.library, source.entrypoint, driver, error);
  if (version == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver at ", source.library->Path(),
                            " is not usable: ", error));
  }
  ReleaseDriver(driver);
  return VersionText(version);
}

AdbcSession::AdbcSession(const AdbcSource& source) {
  absl::Cleanup release = [&] { Release(); };
  std::string init_error;
  if (InitDriver(*source.library, source.entrypoint, _driver, init_error) ==
      0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver at ", source.library->Path(),
                            " is not usable: ", init_error));
  }
  if (!_driver.DatabaseNew || !_driver.DatabaseInit ||
      !_driver.DatabaseRelease || !_driver.ConnectionNew ||
      !_driver.ConnectionInit || !_driver.ConnectionRelease ||
      !_driver.StatementNew || !_driver.StatementRelease) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver at ", source.library->Path(),
                            " is not usable: it lacks a function every ADBC "
                            "driver has"));
  }
  AdbcError error = ADBC_ERROR_INIT;
  AdbcCheck(_driver.DatabaseNew(&_database, &error), error,
            "create a database");
  _database.private_driver = &_driver;
  for (const auto& option : source.options) {
    AdbcCheck(Call(_driver.DatabaseSetOption, error, &_database,
                   option.key.c_str(), option.value.c_str()),
              error, "set the option ", option.key);
  }
  AdbcCheck(_driver.DatabaseInit(&_database, &error), error,
            "open the database");
  AdbcCheck(_driver.ConnectionNew(&_connection, &error), error,
            "create a connection");
  _connection.private_driver = &_driver;
  AdbcCheck(_driver.ConnectionInit(&_connection, &_database, &error), error,
            "connect");
  std::move(release).Cancel();
}

AdbcSession::~AdbcSession() { Release(); }

void AdbcSession::Release() noexcept {
  AdbcError error = ADBC_ERROR_INIT;
  const auto drop = [&](AdbcStatusCode status) {
    if (status != ADBC_STATUS_OK && error.release) {
      error.release(&error);
    }
    error = ADBC_ERROR_INIT;
  };
  if (_connection.private_data) {
    drop(_driver.ConnectionRelease(&_connection, &error));
  }
  if (_database.private_data) {
    drop(_driver.DatabaseRelease(&_database, &error));
  }
  ReleaseDriver(_driver);
}

std::optional<std::string> AdbcSession::Option(const char* key) {
  if (!_driver.ConnectionGetOption) {
    return std::nullopt;
  }
  std::string value(256, '\0');
  for (;;) {
    AdbcError error = ADBC_ERROR_INIT;
    size_t length = value.size();
    const auto status = _driver.ConnectionGetOption(
      &_connection, key, value.data(), &length, &error);
    if (status != ADBC_STATUS_OK) {
      if (error.release) {
        error.release(&error);
      }
      return std::nullopt;
    }
    if (length <= value.size()) {
      value.resize(length == 0 ? 0 : length - 1);
      return value;
    }
    value.assign(length, '\0');
  }
}

AdbcPool::Lease::~Lease() {
  if (_session && _pool) {
    _pool->Return(std::move(_session));
  }
}

AdbcPool::Lease AdbcPool::Acquire() {
  {
    absl::MutexLock lock{&_mutex};
    if (!_idle.empty()) {
      auto session = std::move(_idle.back());
      _idle.pop_back();
      return {shared_from_this(), std::move(session)};
    }
  }
  return {shared_from_this(), std::make_unique<AdbcSession>(_source)};
}

void AdbcPool::Return(std::unique_ptr<AdbcSession> session) {
  absl::MutexLock lock{&_mutex};
  if (_idle.size() < _max_idle) {
    _idle.push_back(std::move(session));
  }
}

AdbcQuery::AdbcQuery(AdbcSession& session) : _session{session} {
  AdbcError error = ADBC_ERROR_INIT;
  AdbcCheck(
    session.Driver().StatementNew(&session.Connection(), &_statement, &error),
    error, "create a statement");
  _statement.private_driver = &session.Driver();
}

AdbcQuery::~AdbcQuery() {
  if (_statement.private_data) {
    AdbcError error = ADBC_ERROR_INIT;
    _session.Driver().StatementRelease(&_statement, &error);
    if (error.release) {
      error.release(&error);
    }
  }
}

void AdbcQuery::SetSql(const std::string& sql) {
  AdbcError error = ADBC_ERROR_INIT;
  AdbcCheck(Call(_session.Driver().StatementSetSqlQuery, error, &_statement,
                 sql.c_str()),
            error, "prepare the query");
}

void AdbcQuery::SetOption(const char* key, const std::string& value) {
  AdbcError error = ADBC_ERROR_INIT;
  AdbcCheck(Call(_session.Driver().StatementSetOption, error, &_statement, key,
                 value.c_str()),
            error, "set the statement option ", key);
}

void AdbcQuery::Bind(ArrowArray& batch, ArrowSchema& schema) {
  AdbcError error = ADBC_ERROR_INIT;
  AdbcCheck(
    Call(_session.Driver().StatementBind, error, &_statement, &batch, &schema),
    error, "take the rows");
}

bool AdbcQuery::Describe(ArrowSchema& schema) {
  AdbcError error = ADBC_ERROR_INIT;
  const auto status =
    Call(_session.Driver().StatementExecuteSchema, error, &_statement, &schema);
  if (status == ADBC_STATUS_NOT_IMPLEMENTED) {
    if (error.release) {
      error.release(&error);
    }
    return false;
  }
  AdbcCheck(status, error, "describe the result");
  return true;
}

int64_t AdbcQuery::Execute(ArrowArrayStream* stream) {
  AdbcError error = ADBC_ERROR_INIT;
  int64_t rows = -1;
  AdbcCheck(Call(_session.Driver().StatementExecuteQuery, error, &_statement,
                 stream, &rows),
            error, "run the query");
  return rows;
}

AdbcStream::AdbcStream(AdbcPool::Lease session, const std::string& sql)
  : _session{std::move(session)}, _query{*_session} {
  _query.SetSql(sql);
  _query.Execute(&arrow_array_stream);
}

AdbcStream::~AdbcStream() {
  if (arrow_array_stream.release) {
    arrow_array_stream.release(&arrow_array_stream);
    arrow_array_stream.release = nullptr;
  }
}

void AdbcStream::Schema(ArrowSchema& schema) {
  if (arrow_array_stream.get_schema(&arrow_array_stream, &schema) != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("the ADBC driver could not describe the result: ",
                            absl::NullSafeStringView(GetError())));
  }
}

}  // namespace duckdb
