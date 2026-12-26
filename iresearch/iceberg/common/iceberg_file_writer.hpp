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
#include <string_view>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/parser/parsed_data/copy_info.hpp"

namespace duckdb {

const CopyFunction& WriterOf(std::string_view format);

class IcebergFileWriter final {
 public:
  IcebergFileWriter(ClientContext& context, const CopyInfo& info,
                    const std::vector<Identifier>& names,
                    const std::vector<LogicalType>& types);
  IcebergFileWriter(const IcebergFileWriter&) = delete;
  IcebergFileWriter& operator=(const IcebergFileWriter&) = delete;

  void Write(DataChunk& rows) {
    _function.copy_to_sink(_execution, *_bind_data, *_file, *_thread_state,
                           rows);
  }
  const CopyFunctionFileStatistics& Close();

 private:
  const CopyFunction& _function;
  ThreadContext _thread;
  ExecutionContext _execution;
  CopyFunctionFileStatistics _written;
  std::unique_ptr<FunctionData> _bind_data;
  std::unique_ptr<GlobalFunctionData> _file;
  std::unique_ptr<LocalFunctionData> _thread_state;
};

}  // namespace duckdb
