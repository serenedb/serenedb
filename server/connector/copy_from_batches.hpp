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

#include <iresearch/common/open_file_info.hpp>
#include <iresearch/formats/row_input.hpp>
#include <iresearch/function/copy_function.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/pg/copy_in_batches.hpp>
#include <memory>
#include <string>

namespace sdb::connector {

std::unique_ptr<duckdb::ScanFile> OpenCopyFromFile(
  duckdb::ClientContext& context, const duckdb::OpenFileInfo& file);

double CopyFromProgress(const duckdb::GlobalTableFunctionState& state);

std::unique_ptr<duckdb::GlobalTableFunctionState> InitCopyFromGlobal(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input,
  std::unique_ptr<duckdb::ScanFile> file, irs::pg::CopyInTarget target);

std::unique_ptr<duckdb::LocalTableFunctionState> InitCopyFromLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState* global);

void ScanCopyFrom(duckdb::ClientContext& context,
                  duckdb::TableFunctionInput& input, duckdb::DataChunk& output);

bool ClaimCopyFromRange(duckdb::ClientContext& context,
                        duckdb::TableFunctionInput& input);

void LookupCopyFrom(duckdb::ClientContext& context,
                    duckdb::TableFunctionInput& input,
                    duckdb::DataChunk& output);

}  // namespace sdb::connector
