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

#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "server/formats/arrow/arrow.hpp"

namespace duckdb {

using ArrowMetadataPairs = std::vector<std::pair<std::string, std::string>>;

//! Makes out a schema node that owns its strings, children and dictionary; its
//! children are allocated with a null release for the caller to fill, and
//! releasing out releases every child and the dictionary that are set
void ArrowSchemaInitOwned(ArrowSchema& out, std::string format,
                          std::string name, idx_t n_children, int64_t flags = 0,
                          std::string metadata = std::string());
//! Allocates the dictionary of an owned schema node, with a null release for
//! the caller to fill
ArrowSchema& ArrowSchemaAddDictionary(ArrowSchema& owned);
//! Replaces the metadata of an owned schema node
void ArrowSchemaSetMetadata(ArrowSchema& owned, std::string metadata);
//! Replaces the name of an owned schema node
void ArrowSchemaSetName(ArrowSchema& owned, std::string name);
void ArrowSchemaSetFormat(ArrowSchema& owned, std::string format);
//! Copies a schema into an owned one
void ArrowSchemaCopy(const ArrowSchema& source, ArrowSchema& out);

//! The key-value pairs of the C data interface's metadata encoding, in order
ArrowMetadataPairs ArrowMetadataRead(const char* metadata);
inline idx_t ArrowMetadataReadLength(const char*& metadata) {
  int32_t value;
  memcpy(&value, metadata, sizeof(value));
  metadata += sizeof(value);
  if (value < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("Arrow metadata has a negative length"));
  }
  return static_cast<idx_t>(value);
}
template<typename COUNT, typename VISIT>
const char* ArrowMetadataWalk(const char* metadata, COUNT&& on_count,
                              VISIT&& visit) {
  const auto count = ArrowMetadataReadLength(metadata);
  on_count(count);
  for (idx_t i = 0; i < count; i++) {
    const auto key_size = ArrowMetadataReadLength(metadata);
    const std::string_view key(metadata, key_size);
    metadata += key_size;
    const auto value_size = ArrowMetadataReadLength(metadata);
    const std::string_view value(metadata, value_size);
    metadata += value_size;
    visit(key, value);
  }
  return metadata;
}
inline idx_t ArrowMetadataEntrySize(std::string_view key,
                                    std::string_view value) {
  return 2 * sizeof(int32_t) + key.size() + value.size();
}
inline char* ArrowMetadataWriteLength(char* out, idx_t value) {
  const auto encoded = NumericCast<int32_t>(value);
  memcpy(out, &encoded, sizeof(encoded));
  return out + sizeof(encoded);
}
inline char* ArrowMetadataWriteEntry(char* out, std::string_view key,
                                     std::string_view value) {
  out = ArrowMetadataWriteLength(out, key.size());
  memcpy(out, key.data(), key.size());
  out = ArrowMetadataWriteLength(out + key.size(), value.size());
  memcpy(out, value.data(), value.size());
  return out + value.size();
}
template<typename PAIRS>
idx_t ArrowMetadataSize(const PAIRS& pairs) {
  idx_t size = sizeof(int32_t);
  for (auto& entry : pairs) {
    size += ArrowMetadataEntrySize(entry.first, entry.second);
  }
  return size;
}
template<typename PAIRS>
char* ArrowMetadataWrite(const PAIRS& pairs, char* out) {
  out = ArrowMetadataWriteLength(out, pairs.size());
  for (auto& entry : pairs) {
    out = ArrowMetadataWriteEntry(out, entry.first, entry.second);
  }
  return out;
}
template<typename PAIRS>
std::string ArrowMetadataEncode(const PAIRS& pairs) {
  std::string result;
  if (pairs.empty()) {
    return result;
  }
  const auto size = ArrowMetadataSize(pairs);
  result.resize_and_overwrite(size, [&](char* out, size_t) {
    ArrowMetadataWrite(pairs, out);
    return size;
  });
  return result;
}

}  // namespace duckdb
