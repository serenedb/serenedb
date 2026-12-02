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

#include <cstddef>
#include <iresearch/utils/tracked.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "docs/docs_index_data.h"

namespace duckdb {

class DatabaseInstance;
}

namespace sdb::docs {

struct Entry {
  irs::TrackedString path;
  irs::TrackedString title;
  irs::TrackedString breadcrumb;
  irs::TrackedString content;
  double score = 0.0;
};

enum class Content : bool {
  Omit,
  Include,
};

struct Object {
  irs::TrackedString kind;
  irs::TrackedString name;
  irs::TrackedString signature;
  irs::TrackedString summary;
  irs::TrackedString aliases;
  irs::TrackedString path;
  irs::TrackedString page;
  irs::TrackedString category;
  irs::TrackedString breadcrumb;
};

std::size_t HeadingDepth(std::string_view path);

std::string_view CallName(std::string_view term);

std::string SiteRoute(std::string_view link);

std::string Markdown(const Entry& entry);

std::string Snippet(std::string_view text, size_t limit);

void CheckLayout(std::span<const IndexFile> files);

std::optional<Entry> EntryAt(duckdb::DatabaseInstance& db,
                             irs::TrackedAllocator<> alloc,
                             std::string_view path, Content content);

std::optional<Entry> FindByPath(duckdb::DatabaseInstance& db,
                                irs::TrackedAllocator<> alloc,
                                std::string_view path);

std::optional<Entry> ResolveLink(duckdb::DatabaseInstance& db,
                                 irs::TrackedAllocator<> alloc,
                                 std::string_view link,
                                 std::string_view base = {},
                                 Content content = Content::Omit);

irs::TrackedVector<Entry> Lookup(duckdb::DatabaseInstance& db,
                                 irs::TrackedAllocator<> alloc,
                                 std::string_view name,
                                 Content content = Content::Omit);

irs::TrackedVector<Object> Objects(duckdb::DatabaseInstance& db,
                                   irs::TrackedAllocator<> alloc,
                                   std::string_view kind = {});

irs::TrackedVector<Object> FindObjects(duckdb::DatabaseInstance& db,
                                       irs::TrackedAllocator<> alloc,
                                       std::string_view name,
                                       std::string_view kind);

std::vector<std::string> CompleteName(duckdb::DatabaseInstance& db,
                                      irs::TrackedAllocator<> alloc,
                                      std::string_view prefix,
                                      std::string_view kind, size_t limit,
                                      std::span<const std::string> extra = {});

irs::TrackedVector<Entry> ListPrefix(duckdb::DatabaseInstance& db,
                                     irs::TrackedAllocator<> alloc,
                                     std::string_view prefix, bool pages_only,
                                     Content content = Content::Omit);

irs::TrackedVector<Entry> Children(duckdb::DatabaseInstance& db,
                                   irs::TrackedAllocator<> alloc,
                                   std::string_view path);

irs::TrackedVector<irs::TrackedString> ListPaths(duckdb::DatabaseInstance& db,
                                                 irs::TrackedAllocator<> alloc,
                                                 std::string_view prefix);

irs::TrackedVector<irs::TrackedString> CompletePath(
  duckdb::DatabaseInstance& db, irs::TrackedAllocator<> alloc,
  std::string_view prefix, size_t limit);

irs::TrackedVector<Entry> Search(duckdb::DatabaseInstance& db,
                                 irs::TrackedAllocator<> alloc,
                                 std::string_view query, size_t limit,
                                 Content content, std::string& error);

irs::TrackedVector<Entry> Candidates(duckdb::DatabaseInstance& db,
                                     irs::TrackedAllocator<> alloc,
                                     std::string_view name, size_t limit);

}  // namespace sdb::docs
