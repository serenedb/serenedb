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

#include <iresearch/common/json_document.hpp>

#include "connector/functions/es_bulk.h"

namespace sdb::connector {

class EsUpdateBatch {
 public:
  explicit EsUpdateBatch(size_t count);
  ~EsUpdateBatch();
  EsUpdateBatch(const EsUpdateBatch&) = delete;
  EsUpdateBatch& operator=(const EsUpdateBatch&) = delete;

  void Add(EsWriteItem& item, std::optional<std::string_view> source);
  EsBulkInput Input();

 private:
  struct Source {
    std::string_view original;
    size_t end;
  };

  duckdb::JSONTreeParser _request;
  duckdb::JSONTreeParser _previous;
  duckdb::JSONStringWriter _body;
  std::vector<Source> _sources;
  std::vector<EsWriteItem*> _items;
};

}  // namespace sdb::connector
