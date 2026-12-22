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

#include "server/remote/files/http_file_system.hpp"
#include "server/remote/files/s3/file_system.hpp"
#include "server/remote/files/secrets.hpp"
#include "server/remote/files/settings.hpp"
#include "server/database/builtins.hpp"
#include "server/database/database.hpp"

namespace duckdb {

void RegisterHttpfs(BuiltinFunctions& loader) {
  auto& instance = loader.GetDatabaseInstance();
  auto& config = DBConfig::GetConfig(instance);
  irs::httpfs::ApplyEnvironment(config);
  irs::httpfs::RegisterSecrets(loader);
  auto& fs = instance.GetFileSystem();
  fs.RegisterSubSystem(std::make_unique<irs::httpfs::HttpFileSystem>());
  fs.RegisterSubSystem(std::make_unique<irs::httpfs::HfFileSystem>());
  fs.RegisterSubSystem(
    std::make_unique<irs::httpfs::s3::S3FileSystem>(instance));
}

}  // namespace duckdb
