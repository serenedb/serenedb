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

#include <absl/synchronization/mutex.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/adbc/adbc.h"
#include "iresearch/common/arrow/arrow_wrapper.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/driver_loader.hpp"

namespace duckdb {

struct AdbcOption {
  std::string key;
  std::string value;
};

// What the caller asked for: where the data is and, when the uri does not say
// it, which driver reads it.
struct AdbcAddress {
  std::string uri;
  std::string driver;
  std::string entrypoint;
  std::vector<AdbcOption> options;
};

// A loaded driver and the options its databases are opened with.
struct AdbcSource {
  const irs::DriverLibrary* library = nullptr;
  std::string entrypoint;
  std::vector<AdbcOption> options;
};

// The name the ADBC specification derives from a driver's file name:
// libadbc_driver_sqlite.so.2 -> AdbcDriverSqliteInit.
std::string AdbcEntrypoint(std::string_view library_path);

// Loads the driver of an address, as the ADBC driver manager resolves it. A
// uri names its driver in its scheme: postgresql://host/db is read by the
// postgresql driver and keeps the whole uri, sqlite:file.db is read by the
// sqlite driver with the uri file.db. A driver given beside the uri wins and
// the uri is passed on unchanged. A driver is a path to its library, which
// pins that file, or a name: sqlite names libadbc_driver_sqlite.so, then
// libsqlite.so, searched for in ADBC_DRIVER_PATH, in the user's and the
// system's ADBC driver directories and then by the platform.
AdbcSource OpenAdbcSource(ClientContext& context, AdbcAddress address);

// The ADBC version the source's driver speaks, as "ADBC 1.1.0". It fails
// when the library is not a driver this server can use.
std::string AdbcDriverVersion(const AdbcSource& source);

void AdbcCheck(AdbcStatusCode status, AdbcError& error, std::string_view action,
               std::string_view object = {});

// One connection to a database of the source. The driver's objects keep
// pointers into it, so it never moves.
class AdbcSession final {
 public:
  explicit AdbcSession(const AdbcSource& source);
  ~AdbcSession();
  AdbcSession(const AdbcSession&) = delete;
  AdbcSession& operator=(const AdbcSession&) = delete;

  AdbcDriver& Driver() noexcept { return _driver; }
  AdbcConnection& Connection() noexcept { return _connection; }

  // A connection option of ADBC 1.1.0, nothing when the driver has none.
  std::optional<std::string> Option(const char* key);

 private:
  void Release() noexcept;

  AdbcDriver _driver{};
  AdbcDatabase _database{};
  AdbcConnection _connection{};
};

// The sessions of one source. An attached database keeps the ones a
// statement is done with for the next statement.
class AdbcPool final : public std::enable_shared_from_this<AdbcPool> {
 public:
  AdbcPool(AdbcSource source, size_t max_idle)
    : _source{std::move(source)}, _max_idle{max_idle} {}

  class Lease final {
   public:
    Lease(std::shared_ptr<AdbcPool> pool, std::unique_ptr<AdbcSession> session)
      : _pool{std::move(pool)}, _session{std::move(session)} {}
    Lease(Lease&&) noexcept = default;
    Lease& operator=(Lease&&) noexcept = delete;
    ~Lease();

    AdbcSession& operator*() const noexcept { return *_session; }
    AdbcSession* operator->() const noexcept { return _session.get(); }

   private:
    std::shared_ptr<AdbcPool> _pool;
    std::unique_ptr<AdbcSession> _session;
  };

  Lease Acquire();

 private:
  void Return(std::unique_ptr<AdbcSession> session);

  const AdbcSource _source;
  const size_t _max_idle;
  absl::Mutex _mutex;
  std::vector<std::unique_ptr<AdbcSession>> _idle ABSL_GUARDED_BY(_mutex);
};

// One statement on a session.
class AdbcQuery final {
 public:
  explicit AdbcQuery(AdbcSession& session);
  ~AdbcQuery();
  AdbcQuery(const AdbcQuery&) = delete;
  AdbcQuery& operator=(const AdbcQuery&) = delete;

  void SetSql(const std::string& sql);
  void SetOption(const char* key, const std::string& value);
  // The driver takes the batch and its schema over.
  void Bind(ArrowArray& batch, ArrowSchema& schema);
  // The schema of the result without running the query; false when the
  // driver cannot tell without running it.
  bool Describe(ArrowSchema& schema);
  // stream is null for a statement that returns no rows. Returns the number
  // of rows affected, -1 when the driver does not know it.
  int64_t Execute(ArrowArrayStream* stream);

 private:
  AdbcSession& _session;
  AdbcStatement _statement{};
};

// The rows of one query. It owns the session and the statement, which the
// ADBC specification requires to outlive the stream.
class AdbcStream final : public ArrowArrayStreamWrapper {
 public:
  AdbcStream(AdbcPool::Lease session, const std::string& sql);
  ~AdbcStream() final;

  void Schema(ArrowSchema& schema);

 private:
  AdbcPool::Lease _session;
  AdbcQuery _query;
};

}  // namespace duckdb
