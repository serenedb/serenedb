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

#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>

#include "server/remote/files/azure/config.hpp"
#include "server/remote/files/session_opener.hpp"
#include "server/remote/files/store.hpp"

namespace irs::httpfs::azure {

struct Layout {
  uint64_t block_size = 0;
  uint32_t commit_every = 0;
};

class AzureStore final : public Store {
 public:
  AzureStore(Config config, Service service, Url url,
             duckdb::optional_ptr<duckdb::FileOpener> opener,
             std::string refresh_path, Layout layout);

  std::shared_ptr<const Config> Settings() const;
  const Url& Location() const noexcept { return _url; }

  std::string Display(std::string_view key) const final {
    return absl::StrCat(_root, key);
  }
  void Prepare(const Call& call, std::string& url, http::HeaderMap& headers,
               Attempts& attempts) final;
  Recovery Recover(const Call& call, const Failure& failure,
                   Attempts& attempts) final;
  std::string_view Verb(Op op) const final;
  std::string Explain(const Call& call, const Failure& failure) const final;
  bool Directory(std::string_view key,
                 const http::Headers& headers) const final;

  void List(std::string_view prefix, bool delimited, std::string_view token,
            uint32_t max_keys, ListPage& page) final;
  void Delete(std::string_view key) final;
  bool MakeDirectory(std::string_view key) final;
  bool TryDelete(std::string_view key, bool recursive);

  UploadPolicy Policy() const final;
  std::string UploadBegin(std::string_view key, bool checksum,
                          bool exclusive) final;
  UploadPart Upload(std::string_view key, std::string_view upload,
                    uint32_t number, uint64_t offset, Body body, uint32_t crc,
                    bool checksum) final;
  std::string UploadComplete(std::string_view key, std::string_view upload,
                             std::span<const UploadPart> parts, uint32_t crc,
                             uint64_t size, bool checksum, bool exclusive,
                             bool last) final;
  void UploadAbort(std::string_view key, std::string_view upload) final;
  std::string Put(std::string_view key, Body body, uint32_t crc, bool checksum,
                  bool exclusive) final;

 protected:
  bool AlreadyExists(const Failure& failure) const final {
    return failure.status == 409 || failure.status == 412;
  }

 private:
  void Sign(const Config& config, const Call& call, std::string_view path,
            std::string_view query, http::HeaderMap& headers) const;
  bool Refresh(const Config& failed, const void* used);
  std::string Create(std::string_view key, bool exclusive);
  std::string Flush(std::string_view key, uint64_t size, bool close);
  void ListBlobs(std::string_view prefix, bool delimited,
                 std::string_view token, uint32_t max_keys, ListPage& page);
  void ListPaths(std::string_view prefix, bool delimited,
                 std::string_view token, uint32_t max_keys, ListPage& page);

  mutable absl::Mutex _mutex;
  std::shared_ptr<const Config> _config ABSL_GUARDED_BY(_mutex);
  absl::Mutex _refresh;
  const Service _service;
  const Url _url;
  const std::string _root;
  const std::string _refresh_path;
  const std::string _unused_secret;
  const SessionOpener _session;
  const Layout _layout;
};

}  // namespace irs::httpfs::azure
