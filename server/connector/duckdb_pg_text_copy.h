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

#include <iresearch/common/identifier.hpp>
#include <iresearch/formats/copy_options.hpp>
#include <iresearch/formats/copy_rows_writer.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/parser/parsed_data/copy_info.hpp>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "connector/copy_options.h"
#include "pg/serialize.h"

namespace sdb::connector {

class PgCopyEncoder final : public duckdb::CopyRowsEncoder {
 public:
  PgCopyEncoder(sdb::pg::SerializationContext context,
                std::span<const duckdb::LogicalType> types,
                std::span<const sdb::pg::VarFormat> formats,
                sdb::pg::RowShape shape,
                std::optional<bool> newline_before = std::nullopt)
    : _ctx{std::move(context)},
      _serializer{types, formats, _ctx},
      _shape{shape} {
    if (newline_before) {
      (*newline_before ? _shape.before : _shape.after) = _ctx.copy_newline;
    }
  }

  void Encode(duckdb::DataChunk& chunk, message::Buffer& out) final {
    _serializer.Write(out, _ctx, chunk, 0, chunk.size(), _shape);
  }

 private:
  sdb::pg::SerializationContext _ctx;
  sdb::pg::ChunkSerializer _serializer;
  sdb::pg::RowShape _shape;
};

void RegisterPgTextCopyFunctions(duckdb::DatabaseInstance& db);

void SetCopyFormat(sdb::pg::SerializationContext& context,
                   const duckdb::CopyFormatOptions& options, size_t columns);

std::vector<sdb::pg::VarFormat> CopyFieldFormats(
  const duckdb::CopyFormatOptions& options, const duckdb::CopyInfo& info,
  const std::vector<duckdb::Identifier>& names);

void SerializeCopyHeader(sdb::pg::SerializationContext& context,
                         const duckdb::CopyFormatOptions& options,
                         std::span<const duckdb::Identifier> names);

std::vector<std::string> CopyNames(std::span<const duckdb::Identifier> names);

}  // namespace sdb::connector
