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

#include <absl/base/internal/endian.h>

#include <iresearch/common/file_system.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/attach_info.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <optional>
#include <string>

#include "app/command.h"
#include "catalog/boot.h"
#include "docs/docs_shell_backend.h"
#include "iresearch/shell/duckdb_shell.hpp"
#include "jobs/scheduler.h"
#include "pg/serialize.h"
#include "query/server_engine.h"
#include "runtime/runtime.h"
#include "server/utils/message_buffer.h"
#include "storage/storage.h"

namespace sdb::app {
namespace {

struct ShellServices {
  explicit ShellServices(bool client)
    : storage{runtime, {.default_database = !client}} {}

  Runtime runtime{ReadIoThreads()};
  Storage storage;
  JobScheduler jobs{runtime};
};

std::optional<ShellServices> gShellServices;
duckdb::Identifier gShellFile;
duckdb_shell::ShellSubcommand gShellSubcommand =
  duckdb_shell::ShellSubcommand::SHELL;

duckdb::shared_ptr<duckdb::DatabaseInstance> OpenShellEngine(
  const std::string& path, bool read_only) {
  auto& engine = irs::DuckDBEngine::Instance();
  const bool client = gShellSubcommand == duckdb_shell::ShellSubcommand::PSQL;
  if (!gShellServices) {
    engine.Initialize(&server::query::ConfigureShellDBConfig);
    server::query::RegisterServerExtensions(engine.instance());
    gShellServices.emplace(client);
  }
  auto& db = engine.instance();
  auto& manager = duckdb::DatabaseManager::Get(db);
  if (const auto opened = std::exchange(gShellFile, {}); !opened.empty()) {
    const auto conn = engine.CreateConnection();
    auto& context = *conn->context;
    context.RunFunctionInTransaction([&] {
      manager.DetachDatabase(context, opened,
                             duckdb::OnEntryNotFound::RETURN_NULL, true);
    });
  }
  if (path.empty() || path == IN_MEMORY_PATH) {
    if (!client) {
      manager.SetDefaultDatabase(
        duckdb::Identifier{irs::StaticStrings::kDefaultDatabase});
    }
    return db.shared_from_this();
  }
  duckdb::AttachInfo info;
  info.path = path;
  info.name = duckdb::AttachedDatabase::ExtractDatabaseName(db, path);
  if (info.name == irs::StaticStrings::kDefaultDatabase) {
    info.name =
      duckdb::Identifier{absl::StrCat(info.name.GetIdentifierName(), "_db")};
  }
  const auto conn = engine.CreateConnection();
  auto& context = *conn->context;
  context.RunFunctionInTransaction([&] {
    catalog::Attach(context, info, "duckdb",
                    read_only ? duckdb::AccessMode::READ_ONLY
                              : duckdb::AccessMode::READ_WRITE,
                    duckdb::AttachVisibility::SHOWN, duckdb::optional_idx{});
  });
  manager.SetDefaultDatabase(info.name);
  gShellFile = info.name;
  return db.shared_from_this();
}

void CloseShellEngine() {
  if (!gShellServices) {
    return;
  }
  gShellServices.reset();
  irs::DuckDBEngine::Instance().Shutdown();
}

void RenderShellText(duckdb::ClientContext& client, duckdb::DataChunk& input,
                     duckdb::DataChunk& output) {
  constexpr size_t kChunkMin = 4 << 10;
  constexpr size_t kChunkMax = 1 << 20;
  pg::SerializationContext context;
  pg::FillContext(client, context);
  const auto rows = input.size();
  const auto columns = input.ColumnCount();
  const auto types = input.GetTypes();
  const std::vector<pg::VarFormat> formats(columns, pg::VarFormat::Text);
  pg::ChunkSerializer serializer{types, formats, context};
  message::Buffer buffer{kChunkMin, kChunkMax};
  serializer.Write(buffer, context, input, 0, rows, {});
  std::string bytes;
  const auto chain = buffer.ReleaseChain();
  for (auto* chunk = chain.head; chunk; chunk = chunk->Next()) {
    const auto data = chunk->Data(chunk->GetEnd());
    bytes.append(reinterpret_cast<const char*>(data.data()), data.size());
  }
  struct Cell {
    size_t at;
    int32_t length;
  };
  std::vector<Cell> cells(rows * columns);
  size_t at = 0;
  for (duckdb::idx_t row = 0; row < rows; ++row) {
    for (duckdb::idx_t column = 0; column < columns; ++column) {
      const auto length =
        static_cast<int32_t>(absl::big_endian::Load32(bytes.data() + at));
      at += sizeof(int32_t);
      cells[column * rows + row] = {at, length};
      at += length < 0 ? 0 : static_cast<size_t>(length);
    }
  }
  for (duckdb::idx_t column = 0; column < columns; ++column) {
    auto text =
      duckdb::FlatVector::Writer<duckdb::string_t>(output.data[column], rows);
    for (duckdb::idx_t row = 0; row < rows; ++row) {
      const auto& cell = cells[column * rows + row];
      if (cell.length < 0) {
        text.WriteNull();
        continue;
      }
      text.WriteValue(duckdb::string_t{bytes.data() + cell.at,
                                       static_cast<uint32_t>(cell.length)});
    }
  }
}

int RunCLI(int argc, char* argv[], duckdb_shell::ShellSubcommand subcommand) {
  gShellSubcommand = subcommand;
  docs::RegisterShellDocsBackend();
  return duckdb_shell::Run(argc, argv, subcommand,
                           {.open = &OpenShellEngine,
                            .close = &CloseShellEngine,
                            .name = "sdb",
                            .render_text = &RenderShellText});
}

int RunShell(int argc, char* argv[]) {
  return RunCLI(argc, argv, duckdb_shell::ShellSubcommand::SHELL);
}

int RunPsql(int argc, char* argv[]) {
  return RunCLI(argc, argv, duckdb_shell::ShellSubcommand::PSQL);
}

SDB_COMMAND kShell{"shell", &RunShell};
SDB_COMMAND kPsql{"psql", &RunPsql};

}  // namespace
}  // namespace sdb::app
