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

#include "server/formats/copy/bind_options.hpp"

#include <absl/algorithm/container.h>

#include "server/formats/copy/options.hpp"
#include "server/planner/binder.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {

std::unique_ptr<duckdb::CopyInfo> BindCopyOptions(
  duckdb::ClientContext& context, const duckdb::CopyInfo& info) {
  auto bound = info.Copy();
  ConnectionContext::Get(context).RunFunctionInTransaction(
    [&] { duckdb::Binder::CreateBinder(context)->BindCopyOptions(*bound); });
  return bound;
}

bool WritesToWire(const duckdb::CopyInfo& info) {
  const auto written = [](const auto& option) {
    const auto known = duckdb::FindCsvOption(option.first);
    return known && (known->uses & duckdb::CsvOption::WIRE) != 0;
  };
  return absl::c_all_of(info.parsed_options, written) &&
         absl::c_all_of(info.options, written);
}

}  // namespace sdb::connector
