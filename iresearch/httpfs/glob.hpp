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

#include <exception>
#include <functional>
#include <iresearch/common/file_opener.hpp>
#include <iresearch/common/multi_file/multi_file_list.hpp>
#include <iresearch/common/open_file_info.hpp>
#include <iresearch/httpfs/store.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace irs::httpfs {

std::vector<std::string_view> SplitPath(std::string_view path);

bool MatchGlob(std::span<const std::string_view> key,
               std::span<const std::string_view> pattern, bool prefix);

duckdb::OpenFileInfo Describe(std::string path, const Listed& object);

struct ListTarget {
  std::shared_ptr<Store> store;
  std::string base;
  std::string suffix;
};

class ListingGlob final : public duckdb::LazyMultiFileList {
 public:
  ListingGlob(ListTarget target, std::string pattern,
              duckdb::optional_ptr<duckdb::FileOpener> opener);

 protected:
  bool ExpandNextPath() const final;
  double ListedShare() const final;

 private:
  struct Result {
    ListPage page;
    std::exception_ptr error;
  };
  struct Prefix {
    std::string token;
    std::optional<Result> result;
    bool reissued = false;
  };
  struct Entry {
    duckdb::OpenFileInfo file;
    std::unique_ptr<Prefix> prefix;
    double weight = 0;
  };
  enum class Mode : uint8_t {
    Unknown,
    Hierarchical,
    Listing,
  };
  class Task;

  uint64_t Concurrency() const;
  ListPage List(std::string_view prefix, bool delimited,
                std::string_view token) const;
  void ScanTop() const;
  void ScanPrefix() const;
  void Prefetch(uint64_t limit) const;
  void Adapt(std::span<const Result> results) const;
  void Append(ListPage& page, double weight) const;
  bool Dense(const ListPage& page) const;
  void Emit(std::span<duckdb::OpenFileInfo> files) const;

  ListTarget _target;
  std::string _pattern;
  std::vector<std::string_view> _parts;
  std::string _shared;
  bool _recursive = true;
  mutable bool _finished = false;
  mutable Mode _mode = Mode::Unknown;
  uint64_t _max_concurrency;
  mutable std::string _token;
  mutable std::vector<Entry> _entries;
  mutable uint64_t _prefetched = 0;
  mutable uint64_t _window = 0;
  mutable double _listed = 0;
  mutable double _pending = 0;
};

bool ListDirectory(Store& store, std::string_view prefix, bool recursive,
                   bool markers,
                   duckdb::optional_ptr<duckdb::FileOpener> opener,
                   const std::function<void(duckdb::OpenFileInfo&)>& callback);

}  // namespace irs::httpfs
