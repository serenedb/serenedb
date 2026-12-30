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
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "server/network/pg/conninfo.hpp"
#include "server/remote/postgres/connection.hpp"
#include "server/remote/source.hpp"

namespace sdb::remote {

enum class PostgresIsolation : uint8_t {
  ReadCommitted,
  RepeatableRead,
  Serializable,
};

struct PostgresSettings {
  PostgresSettings(const catalog::Options& options, bool restricted);

  irs::pg::ConnInfo info;
  std::string token;
  std::vector<std::string> schemas;
  PoolLimits limits;
  std::optional<bool> remote;
  std::optional<bool> text_protocol;
  PostgresIsolation isolation = PostgresIsolation::RepeatableRead;
  bool binary_copy = true;
  bool information_schema = false;
};

class PostgresSource final : public catalog::Source {
 public:
  PostgresSource(const catalog::Options& options, bool restricted);

  void Connect(catalog::RemoteCall& call) final {
    Take(call.session, call.server);
  }
  std::unique_ptr<catalog::RemoteSession> Begin(catalog::RemoteCall& call,
                                                bool read_only) final;

  const PostgresSettings& Settings() const noexcept { return _settings; }
  int Version() const noexcept {
    return _version.load(std::memory_order_relaxed);
  }
  bool UsesText() const noexcept;
  bool SharesSnapshots() const noexcept;
  bool IsNear() const noexcept;

  PostgresPool::Lease Take(duckdb::ClientContext& context,
                           const catalog::Object& server);
  PostgresPool::Lease TryTake(duckdb::ClientContext& context,
                              const catalog::Object& server);

 private:
  std::unique_ptr<PostgresConnection> Open(duckdb::ClientContext& context,
                                           const catalog::Object& server);

  const PostgresSettings _settings;
  const std::shared_ptr<PostgresPool> _pool;
  std::atomic<int> _version{0};
  std::atomic<bool> _near{false};
};

}  // namespace sdb::remote

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<sdb::remote::PostgresIsolation>(
  sdb::remote::PostgresIsolation isolation) noexcept {
  switch (isolation) {
    case sdb::remote::PostgresIsolation::ReadCommitted:
      return "READ COMMITTED";
    case sdb::remote::PostgresIsolation::RepeatableRead:
      return "REPEATABLE READ";
    case sdb::remote::PostgresIsolation::Serializable:
      return "SERIALIZABLE";
  }
  return default_tag;
}
