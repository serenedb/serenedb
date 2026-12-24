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

#include <memory>
#include <string>

#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class BufferManager;
class ClientContext;
class FileOpener;
class FileSystem;
class PreparedStatementEntry;
class QueryProfiler;
class RandomEngine;

struct ClientData {
  explicit ClientData(ClientContext& context);
  ~ClientData();

  static ClientData& Get(ClientContext& context);
  static const ClientData& Get(const ClientContext& context);

  std::shared_ptr<QueryProfiler> profiler;
  std::unique_ptr<RandomEngine> random_engine;
  std::unique_ptr<FileOpener> file_opener;
  std::unique_ptr<FileSystem> client_file_system;
  std::unique_ptr<BufferManager> client_buffer_manager;
  irs::containers::FlatHashMap<std::string,
                               std::shared_ptr<PreparedStatementEntry>>
    prepared_statements;
};

}  // namespace duckdb
