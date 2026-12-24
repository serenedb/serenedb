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

#include "iresearch/iceberg/common/iceberg_file_writer.hpp"

#include "catalog/builtin.h"

namespace duckdb {

const CopyFunction& WriterOf(const std::string& format) {
  return sdb::catalog::Builtins::Get()
    .Get<sdb::catalog::CopyFormatDefinition>(format)
    .function;
}

IcebergFileWriter::IcebergFileWriter(ClientContext& context,
                                     const CopyInfo& info,
                                     const std::vector<Identifier>& names,
                                     const std::vector<LogicalType>& types)
  : _function{WriterOf(info.format)},
    _thread{context},
    _execution{context, _thread, nullptr} {
  CopyFunctionBindInput input{.info = info, .file_extension = info.format};
  _bind_data = _function.copy_to_bind(context, input, names, types);
  _file = _function.copy_to_initialize_global(context, *_bind_data,
                                              info.file_path);
  _thread_state = _function.copy_to_initialize_local(_execution, *_bind_data);
  _function.copy_to_get_written_statistics(context, *_bind_data, *_file,
                                           _written);
}

const CopyFunctionFileStatistics& IcebergFileWriter::Close() {
  _function.copy_to_combine(_execution, *_bind_data, *_file, *_thread_state);
  _function.copy_to_finalize(_execution.client, *_bind_data, *_file);
  return _written;
}

}  // namespace duckdb
