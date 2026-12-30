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

#include "server/remote/adbc/source.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/driver_loader.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/table_function.hpp"
#include "server/network/pg/conninfo.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/remote/adbc/dialect.hpp"
#include "server/remote/register.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::remote {
namespace {

std::span<const catalog::SourceOption> AdbcOptions() {
  static const catalog::SourceOption kOptions[] = {
    {
      .name = "uri",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .in_secret = true,
    },
    {.name = "driver", .type = duckdb::LogicalType::VARCHAR},
    {.name = "entrypoint", .type = duckdb::LogicalType::VARCHAR},
    {.name = "schema", .type = duckdb::LogicalType::VARCHAR},
    {.name = "path", .type = duckdb::LogicalType::VARCHAR},
    {
      .name = "username",
      .alias = "user",
      .type = duckdb::LogicalType::VARCHAR,
      .in_secret = true,
    },
    {
      .name = "password",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .in_secret = true,
    },
    {
      .name = "options",
      .type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                       duckdb::LogicalType::VARCHAR),
    },
    {.name = "max_connections", .type = duckdb::LogicalType::UBIGINT},
  };
  return kOptions;
}

bool IsKeywordList(std::string_view text) noexcept {
  const auto name = text.substr(0, text.find('='));
  return name.size() != text.size() && !name.empty() &&
         absl::c_all_of(name, [](char c) {
           return absl::ascii_isalnum(static_cast<unsigned char>(c)) ||
                  c == '_';
         });
}

catalog::Options ParseAttached(std::string_view text) {
  catalog::Options options;
  if (!IsKeywordList(text)) {
    if (!text.empty()) {
      options.emplace("uri", duckdb::Value{std::string{text}});
    }
    return options;
  }
  irs::pg::ParseKeywordValues(
    text, [&](std::string_view name, std::string value) {
      options.insert_or_assign(name, duckdb::Value{std::move(value)});
    });
  return options;
}

std::optional<catalog::RemotePath> DefaultSchema(
  const catalog::Options& options) {
  const auto it = options.find("schema");
  return catalog::RemotePath{it == options.end() ? "main"
                                                 : it->second.ToString()};
}

std::unique_ptr<duckdb::Expression> Fill(
  duckdb::ClientContext& context, const catalog::RemoteObject& object,
  uint32_t column, std::unique_ptr<duckdb::Expression> given) {
  const auto& type = object.columns[column].type;
  return given ? duckdb::BoundCastExpression::AddCastToType(
                   context, std::move(given), type)
               : std::make_unique<duckdb::BoundConstantExpression>(
                   duckdb::Value{type});
}

std::shared_ptr<catalog::Source> MakeSource(const catalog::Options& options,
                                            bool restricted) {
  if (restricted) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("an ADBC server loads a driver library into SereneDB"),
      ERR_DETAIL("Only a server that a superuser owns may do that."));
  }
  return std::make_shared<AdbcSource>(options);
}

struct LoadedDriver final : duckdb::TableFunctionData {
  std::string driver;
  std::string entrypoint;
};

struct LoadState final : duckdb::GlobalTableFunctionState {
  bool done = false;
};

std::unique_ptr<duckdb::FunctionData> BindLoad(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& types,
  std::vector<duckdb::Identifier>& names) {
  if (input.inputs.front().IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("the driver must not be null"));
  }
  auto data = std::make_unique<LoadedDriver>();
  data->driver = duckdb::StringValue::Get(input.inputs.front());
  if (const auto it = input.named_parameters.find("entrypoint");
      it != input.named_parameters.end() && !it->second.IsNull()) {
    data->entrypoint = duckdb::StringValue::Get(it->second);
  }
  for (const auto name : {"path", "version"}) {
    types.push_back(duckdb::LogicalType::VARCHAR);
    names.emplace_back(name);
  }
  return data;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> InitLoad(
  duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
  return std::make_unique<LoadState>();
}

void Load(duckdb::ClientContext& context, duckdb::TableFunctionInput& input,
          duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<LoadState>(*input.global_state);
  if (std::exchange(state.done, true)) {
    return;
  }
  if (!duckdb::Settings::Get<duckdb::EnableExternalAccessSetting>(context)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    ERR_MSG("cannot load an ADBC driver"),
                    ERR_DETAIL("The setting enable_external_access is off."));
  }
  const auto& asked = irs::utils::downCast<LoadedDriver>(*input.bind_data);
  const auto& library = LoadAdbcDriver(context, asked.driver, asked.entrypoint);
  std::string version;
  for (auto& driver : irs::LoadedDrivers()) {
    if (driver.path == library.Path()) {
      version = std::move(driver.version);
    }
  }
  output.data[0].Append(duckdb::Value{library.Path()});
  output.data[1].Append(duckdb::Value{std::move(version)});
  output.SetChildCardinality(1);
}

}  // namespace

AdbcSource::AdbcSource(const catalog::Options& options)
  : _settings{options}, _pool{std::make_shared<AdbcPool>(_settings.limits)} {}

void AdbcSource::Connect(catalog::RemoteCall& call) {
  std::ignore = Take(call.session);
}

std::unique_ptr<catalog::RemoteSession> AdbcSource::Begin(catalog::RemoteCall&,
                                                          bool) {
  return BeginAdbc(*this);
}

AdbcPool::Lease AdbcSource::Take(duckdb::ClientContext& context) {
  const auto* library = _library.load(std::memory_order_relaxed);
  if (!library) {
    library = &LoadAdbcDriver(context, _settings.driver, _settings.entrypoint);
    _library.store(library, std::memory_order_relaxed);
  }
  return _pool->Take(
    [&] { return std::make_unique<AdbcLink>(*library, _settings); });
}

void AdbcSource::Declare(std::string_view table,
                         std::vector<duckdb::LogicalType> types) {
  absl::MutexLock lock{&_mutex};
  if (types.empty()) {
    _declared.erase(table);
  } else {
    _declared.insert_or_assign(table, std::move(types));
  }
}

std::vector<duckdb::LogicalType> AdbcSource::Declared(std::string_view table) {
  absl::MutexLock lock{&_mutex};
  const auto it = _declared.find(table);
  return it == _declared.end() ? std::vector<duckdb::LogicalType>{}
                               : it->second;
}

}  // namespace sdb::remote
namespace duckdb {

void RegisterAdbc(BuiltinFunctions& loader) {
  sdb::catalog::AddSource(loader,
                          {
                            .name = "adbc",
                            .secret_type = "adbc",
                            .options = sdb::remote::AdbcOptions(),
                            .default_namespace = sdb::remote::DefaultSchema,
                            .parse = sdb::remote::ParseAttached,
                            .make = sdb::remote::MakeSource,
                            .fill = sdb::remote::Fill,
                            .dialect = &sdb::remote::kAdbcDialect,
                          });
  FunctionSignature signature;
  signature.AddParameter("driver", LogicalType::VARCHAR)
    .WithTypedKwargs("options", [](TypedKwargs& options) {
      options.Add("entrypoint", LogicalType::VARCHAR);
    });
  TableFunction load{Identifier{"sdb_load_adbc_driver"}, std::move(signature),
                     sdb::remote::Load, sdb::remote::BindLoad,
                     sdb::remote::InitLoad};
  load.required_capability = RoleCapability::Superuser;
  loader.AddFunction(std::move(load));
}

}  // namespace duckdb
