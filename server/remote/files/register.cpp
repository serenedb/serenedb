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

#include <memory>

#include "iresearch/runtime/runtime.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/remote/files/http_file_system.hpp"
#include "server/remote/files/s3/file_system.hpp"
#include "server/remote/files/secrets.hpp"
#include "server/remote/files/settings.hpp"

namespace duckdb {

void RegisterHttpfs(BuiltinFunctions& loader) {
  irs::httpfs::RegisterSecrets(loader);
}

void SetupHttpfs() {
  auto& runtime = irs::Runtime::Get();
  irs::httpfs::ApplyEnvironment(runtime.Config());
  auto& files = runtime.Files();
  files.RegisterSubSystem(std::make_unique<irs::httpfs::HttpFileSystem>());
  files.RegisterSubSystem(std::make_unique<irs::httpfs::HfFileSystem>());
  files.RegisterSubSystem(
    std::make_unique<irs::httpfs::s3::S3FileSystem>(runtime.Buffers()));
}

}  // namespace duckdb
