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

#include <iresearch/common/types.hpp>
#include <iresearch/common/types/vector.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "connector/functions/es_mapping.h"

namespace sdb::connector {

// `_source` of the row of an index with the vectors, which it is stored
// without.
inline constexpr std::string_view kEsWholeSourceFunction =
  "sdb_es_whole_source";
// What the row is called in a statement. No field has a dot in its name.
inline constexpr std::string_view kEsRow = "es.row";
// A vector as JSON, or only its values.
inline constexpr std::string_view kEsVectorTextFunction = "sdb_es_vector_text";

// Checks the parameters of a mapping, as given, and completes them.
void CompleteEsVector(std::string_view name, EsFieldMapping& field);

duckdb::LogicalType EsVectorColumn(const EsFieldMapping& field);

// The options of the operator class of the inverted index.
duckdb::case_insensitive_map_t<duckdb::Value> EsVectorOptions(
  const EsFieldMapping& field);

// Reads a JSON array or a Base64 text without its quotes. Not empty = why not.
std::string ReadEsVector(std::string_view json, std::span<float> out);

// Why a vector can't have the similarity, empty = it can.
std::string EsVectorProblem(std::string_view similarity,
                            std::span<const float> vector);

// Writes a value of a document. Not empty = why not.
std::string WriteEsVector(duckdb::Vector& vec, duckdb::idx_t row,
                          std::string_view json, std::string_view similarity);

// The document without the members at these places, which are in order.
std::string WithoutEsMembers(std::string_view source,
                             std::span<const std::string_view> members);

}  // namespace sdb::connector
