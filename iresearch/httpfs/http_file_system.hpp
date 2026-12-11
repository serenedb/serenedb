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

#include <iresearch/httpfs/file_system.hpp>
#include <string>

namespace irs::httpfs {

class HttpStore final : public Store {
 public:
  HttpStore(std::string url, std::string display, http::Options options);

  std::string Display(std::string_view key) const final;
  void Prepare(const Call& call, std::string& url, http::HeaderMap& headers,
               Attempts& attempts) final;

 private:
  std::string _url;
  std::string _display;
};

class HttpFileSystem final : public RemoteFileSystem {
 public:
  std::string GetName() const final { return "HTTPFileSystem"; }
  bool CanHandleFile(const std::string& path) final;
  duckdb::vector<duckdb::OpenFileInfo> Glob(const std::string& path,
                                            duckdb::FileOpener* opener) final;

 protected:
  duckdb::unique_ptr<RemoteHandle> CreateHandle(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;
};

struct HfUrl {
  std::string repo_type = "datasets";
  std::string repository;
  std::string revision = "main";
  std::string endpoint = "https://huggingface.co";
  std::string path;

  bool Bucket() const noexcept { return repo_type == "buckets"; }

  static HfUrl Parse(std::string_view url);
  std::string Hf() const;
  std::string Tree(uint64_t limit) const;
  std::string File() const;
};

class HfFileSystem final : public RemoteFileSystem {
 public:
  std::string GetName() const final { return "HuggingFaceFileSystem"; }
  bool CanHandleFile(const std::string& path) final;
  duckdb::vector<duckdb::OpenFileInfo> Glob(const std::string& path,
                                            duckdb::FileOpener* opener) final;

  static void ParseListing(std::string_view body,
                           std::vector<std::string>& files,
                           std::vector<std::string>& directories);

 protected:
  duckdb::unique_ptr<RemoteHandle> CreateHandle(
    const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
    duckdb::optional_ptr<duckdb::FileOpener> opener) final;
};

}  // namespace irs::httpfs
