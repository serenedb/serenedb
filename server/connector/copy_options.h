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

#include <iresearch/common/enums/file_compression_type.hpp>
#include <iresearch/formats/copy_options.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_data/copy_info.hpp>

namespace sdb::connector {

std::unique_ptr<duckdb::CopyInfo> BindCopyOptions(
  duckdb::ClientContext& context, const duckdb::CopyInfo& info);

duckdb::FileCompressionType BindCopyFromStdin(
  duckdb::ClientContext& context, duckdb::CopyInfo& info,
  std::optional<duckdb::CopyFormat> native);

bool HasForeignCopyOption(const duckdb::CopyInfo& info);

bool HasEncodingOption(const duckdb::CopyInfo& info);

}  // namespace sdb::connector
