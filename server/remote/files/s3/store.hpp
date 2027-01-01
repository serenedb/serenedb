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

#include "server/remote/cloud/aws/sigv4.hpp"
#include "server/remote/files/s3/config.hpp"
#include "server/remote/files/session_opener.hpp"
#include "server/remote/files/store.hpp"

namespace irs::httpfs::s3 {

class S3Store final : public Store {
 public:
  S3Store(Config config, std::string bucket, http::Options options,
          duckdb::optional_ptr<duckdb::FileOpener> opener,
          std::string refresh_path);

  std::shared_ptr<const Config> Settings() const;
  bool Redirected() const;
  void SetRegion(std::string_view region);
  const std::string& Bucket() const noexcept { return _bucket; }
  std::span<const std::pair<std::string, std::string>> ExtraHeaders()
    const noexcept {
    return _extra;
  }

  std::string Display(std::string_view key) const final;
  void Annotate(duckdb::OpenFileInfo& file) const final;
  void Prepare(const Call& call, std::string& url, http::HeaderMap& headers,
               Attempts& attempts) final;
  Recovery Recover(const Call& call, const Failure& failure,
                   Attempts& attempts) final;
  std::string_view Verb(Op op) const final;
  std::string Explain(const Call& call, const Failure& failure) const final;

  void Select(Call& call, const ReadOptions& read) const final;
  Version VersionOf(const http::Headers& headers) const final;

  void List(std::string_view prefix, bool delimited, std::string_view token,
            uint32_t max_keys, ListPage& page) final;
  void Delete(std::string_view key) final;
  void DeleteMany(std::span<const std::string> keys) final;
  void Copy(std::string_view source, std::string_view target) final;
  bool MakeDirectory(std::string_view key) final;

  UploadPolicy Policy() const final { return Settings()->Policy(); }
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

 private:
  bool Refresh(const Config& failed, const void* used);
  void ApplyEncryption(const Config& config, Op op,
                       http::HeaderMap& headers) const;
  bool TryPostXml(Call& call, std::string_view xml, std::string& body,
                  Failure& failure);
  std::string PostXml(Call& call, std::string_view xml);

  mutable absl::Mutex _mutex;
  std::shared_ptr<const Config> _config ABSL_GUARDED_BY(_mutex);
  bool _redirected ABSL_GUARDED_BY(_mutex) = false;
  absl::Mutex _refresh;
  std::string _bucket;
  std::string _refresh_path;
  std::string _unused_secret;
  const SessionOpener _session;
  std::vector<std::pair<std::string, std::string>> _extra;
  aws::SigningKeys _keys;
};

}  // namespace irs::httpfs::s3
