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
#include <iresearch/utils/query_memory.hpp>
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
  std::string_view path;
  std::string_view title;
  std::string_view breadcrumb;
  std::string_view content;
  double score = 0.0;
};

enum class Content : bool {
  Omit,
  Include,
};

struct Object {
  std::string_view kind;
  std::string_view name;
  std::string_view signature;
  std::string_view summary;
  std::string_view aliases;
  std::string_view path;
  std::string_view page;
  std::string_view category;
  std::string_view breadcrumb;
};

std::size_t HeadingDepth(std::string_view path);

std::string_view CallName(std::string_view term);

std::string SiteRoute(std::string_view link);

std::string Markdown(const Entry& entry);

std::string Snippet(std::string_view text, size_t limit);

void CheckLayout(std::span<const IndexFile> files);

std::optional<Entry> EntryAt(duckdb::DatabaseInstance& db,
                             irs::MemoryArena& arena, std::string_view path,
                             Content content);

std::optional<Entry> FindByPath(duckdb::DatabaseInstance& db,
                                irs::MemoryArena& arena, std::string_view path);

std::optional<Entry> ResolveLink(duckdb::DatabaseInstance& db,
                                 irs::MemoryArena& arena, std::string_view link,
                                 std::string_view base = {},
                                 Content content = Content::Omit);

std::span<Entry> Lookup(duckdb::DatabaseInstance& db, irs::MemoryArena& arena,
                        std::string_view name, Content content = Content::Omit);

std::span<Object> Objects(duckdb::DatabaseInstance& db, irs::MemoryArena& arena,
                          std::string_view kind = {});

std::span<Object> FindObjects(duckdb::DatabaseInstance& db,
                              irs::MemoryArena& arena, std::string_view name,
                              std::string_view kind);

std::vector<std::string> CompleteName(duckdb::DatabaseInstance& db,
                                      irs::MemoryArena& arena,
                                      std::string_view prefix,
                                      std::string_view kind, size_t limit,
                                      std::span<const std::string> extra = {});

std::span<Entry> ListPrefix(duckdb::DatabaseInstance& db,
                            irs::MemoryArena& arena, std::string_view prefix,
                            bool pages_only, Content content = Content::Omit);

std::span<Entry> Children(duckdb::DatabaseInstance& db, irs::MemoryArena& arena,
                          std::string_view path);

std::span<std::string_view> ListPaths(duckdb::DatabaseInstance& db,
                                      irs::MemoryArena& arena,
                                      std::string_view prefix);

std::span<std::string_view> CompletePath(duckdb::DatabaseInstance& db,
                                         irs::MemoryArena& arena,
                                         std::string_view prefix, size_t limit);

std::span<Entry> Search(duckdb::DatabaseInstance& db, irs::MemoryArena& arena,
                        std::string_view query, size_t limit, Content content,
                        std::string& error);

std::span<Entry> Candidates(duckdb::DatabaseInstance& db,
                            irs::MemoryArena& arena, std::string_view name,
                            size_t limit);

}  // namespace sdb::docs
