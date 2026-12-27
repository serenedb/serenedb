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

#include "connector/copy_options.hpp"

#include <absl/algorithm/container.h>

#include <iresearch/common/file_system.hpp>
#include <iresearch/common/multi_file/table_function_multi_file.hpp>
#include <iresearch/formats/copy_options.hpp>
#include <iresearch/function/copy_function.hpp>
#include <iresearch/planner/binder.hpp>

namespace sdb::connector {

std::unique_ptr<duckdb::CopyInfo> BindCopyOptions(
  duckdb::ClientContext& context, const duckdb::CopyInfo& info) {
  auto bound = info.Copy();
  context.RunFunctionInTransaction(
    [&] { duckdb::Binder::CreateBinder(context)->BindCopyOptions(*bound); });
  return bound;
}

duckdb::FileCompressionType BindCopyFromStdin(
  duckdb::ClientContext& context, duckdb::CopyInfo& info,
  std::optional<duckdb::CopyFormat> native) {
  bool alias = native && *native != duckdb::CopyFormat::BINARY;
  context.RunFunctionInTransaction([&] {
    auto binder = duckdb::Binder::CreateBinder(context);
    binder->BindCopyOptions(info);
    if (!native && info.options.contains("compression")) {
      alias = duckdb::TableFunctionMultiFileWrapper::UsesFileCompressionAlias(
        binder->ResolveCopyFunction(info));
    }
  });
  auto& fs = duckdb::FileSystem::GetFileSystem(context);
  auto compression = duckdb::TakeReadCompression(info.options, alias, fs);
  if (native) {
    auto options = duckdb::ParseCopyFormatOptions(*native, fs, info.options);
    duckdb::CheckCopyFormatOptions(options, true);
  }
  return std::move(compression)
    .value_or(duckdb::FileCompressionType::AUTO_DETECT);
}

bool HasEncodingOption(const duckdb::CopyInfo& info) {
  const auto encoding = [](const auto& option) {
    return option.first == "encoding";
  };
  return absl::c_any_of(info.parsed_options, encoding) ||
         absl::c_any_of(info.options, encoding);
}

bool HasForeignCopyOption(const duckdb::CopyInfo& info) {
  const auto foreign = [](const auto& option) {
    return !duckdb::IsCopyFormatOption(option.first);
  };
  return absl::c_any_of(info.parsed_options, foreign) ||
         absl::c_any_of(info.options, foreign);
}

}  // namespace sdb::connector
