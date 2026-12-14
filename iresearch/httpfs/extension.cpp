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

#include <iresearch/httpfs/crypto.hpp>
#include <iresearch/httpfs/http_file_system.hpp>
#include <iresearch/httpfs/s3/file_system.hpp>
#include <iresearch/httpfs/secrets.hpp>
#include <iresearch/httpfs/settings.hpp>
#include <iresearch/main/builtin_extensions.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/storage/buffer_manager.hpp>

namespace duckdb {

void RegisterHttpfsExtension(ExtensionLoader& loader) {
  auto& instance = loader.GetDatabaseInstance();
  auto& config = DBConfig::GetConfig(instance);
  irs::httpfs::RegisterSettings(config);
  irs::httpfs::RegisterSecrets(loader);
  config.encryption_util = std::make_shared<AESStateSSLFactory>();
  auto& fs = instance.GetFileSystem();
  fs.RegisterSubSystem(std::make_unique<irs::httpfs::HttpFileSystem>());
  fs.RegisterSubSystem(std::make_unique<irs::httpfs::HfFileSystem>());
  fs.RegisterSubSystem(std::make_unique<irs::httpfs::s3::S3FileSystem>(
    BufferManager::GetBufferManager(instance)));
}

}  // namespace duckdb
