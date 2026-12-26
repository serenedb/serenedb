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

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "catalog/oid.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_error.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_file_scanner.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct RejectsTables {
  sdb::catalog::Oid scans = 0;
  sdb::catalog::Oid errors = 0;
};

std::string_view RejectedErrorName(CSVErrorType type) noexcept;

void StoreRejects(ClientContext& context, const RejectsTables& tables,
                  std::span<const RejectedRow> errors,
                  std::span<const Identifier> names, CSVFileScan& file,
                  uint64_t scan, uint64_t number);

class RejectedFiles final {
 public:
  static RejectedFiles& Of(ClientContext& context);

  RejectsTables Tables(ClientContext& context, std::string_view scans,
                       std::string_view errors) ABSL_LOCKS_EXCLUDED(_mutex);
  uint64_t FirstNumber(uint64_t query, const void* scan, uint64_t files)
    ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  absl::Mutex _mutex;
  uint64_t _query ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _next ABSL_GUARDED_BY(_mutex) = 0;
  irs::containers::FlatHashMap<const void*, uint64_t> _first
    ABSL_GUARDED_BY(_mutex);
  irs::containers::NodeHashSet<std::pair<std::string, std::string>> _made
    ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
