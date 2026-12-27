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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/types.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/lookup.hpp"
#include "connector/functions/es_doc.hpp"

namespace sdb::network::http::es {

struct SourceFilter;

}  // namespace sdb::network::http::es
namespace sdb::connector {

// (_id, _source) -> the row that a write of the document into the index of the
// EsCopy stores.
inline constexpr std::string_view kEsDocumentFunction = "sdb_es_document";
// (_source) -> the part of it that the EsCopy copies.
inline constexpr std::string_view kEsFilterSourceFunction =
  "sdb_es_filter_source";
// (_source) -> the fields that such a write has to map first, and '' for an
// index that doesn't exist.
inline constexpr std::string_view kEsNewFieldsFunction = "sdb_es_new_fields";

struct EsDocumentFailure {
  std::string id;
  duckdb::ErrorData error;
};

// A statement of the Elasticsearch API that writes stored documents into an
// index. The functions above work for the connection's EsCopy alone.
class EsCopy {
 public:
  explicit EsCopy(std::string_view index,
                  const network::http::es::SourceFilter* filter = nullptr)
    : _index{index}, _filter{filter} {}

  std::string_view Index() const { return _index; }
  const network::http::es::SourceFilter& Filter() const { return *_filter; }
  // Null for an index that doesn't exist.
  std::shared_ptr<const EsWriteBindData> Target(duckdb::ClientContext& context,
                                                duckdb::Binder* binder);
  const duckdb::LogicalType& Row() const { return _row; }
  void Count(int64_t documents) {
    _documents.fetch_add(documents, std::memory_order_relaxed);
  }
  void Fail(std::string_view id, const std::exception& error);

  int64_t Documents() const {
    return _documents.load(std::memory_order_relaxed);
  }
  // Of the document that made the statement fail.
  std::optional<EsDocumentFailure> TakeFailure();

 private:
  std::string_view _index;
  const network::http::es::SourceFilter* _filter;
  std::shared_ptr<const EsWriteBindData> _target;
  duckdb::LogicalType _row;
  std::atomic<int64_t> _documents{0};
  absl::Mutex _mutex;
  std::optional<EsDocumentFailure> _failure ABSL_GUARDED_BY(_mutex);
};

// The columns that change when a document is written again as it is.
std::vector<std::string> EsDerivedColumns(const catalog::Lookup& lookup,
                                          std::string_view index);

struct EsDestination {
  std::string index;
  bool exists = true;
  bool empty = false;
};

EsDestination FindEsDestination(const catalog::Lookup& lookup,
                                std::string_view name, bool require_alias);

}  // namespace sdb::connector
