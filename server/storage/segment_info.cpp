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

#include "server/storage/segment_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <optional>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/column_id.hpp"

namespace sdb::connector {
namespace {

std::string_view NameOf(const irs::codecs::Codec* codec) noexcept {
  return codec && codec->kind != irs::codecs::Kind::Plain
           ? magic_enum::enum_name(codec->kind)
           : "Uncompressed";
}

struct ColumnWalk {
  std::vector<duckdb::ColumnSegmentInfo>& out;
  std::vector<duckdb::idx_t> path;
  irs::ReadContext* read = nullptr;
  duckdb::idx_t column = 0;
  size_t segment = 0;

  void AddBlocks(const irs::ColumnReader& node, uint64_t first_row) {
    const auto blocks = node.DataBlocks();
    const auto type_name = node.Type().ToString();
    const auto path_name = absl::StrCat("[", absl::StrJoin(path, ", "), "]");
    for (size_t block = 0; block != blocks.size(); ++block) {
      const auto& meta = blocks[block];
      auto& info = out.emplace_back();
      info.row_group_index = segment;
      info.column_id = column;
      info.column_path = path_name;
      info.segment_idx = segment;
      info.segment_type = type_name;
      info.segment_start = first_row + node.DataBlockFirstRow(block);
      info.segment_count = meta.tuple_count;
      info.compression_type = NameOf(meta.codec);
      info.segment_stats = meta.statistics.ToStruct();
      info.has_updates = false;
      info.persistent = true;
      info.block_offset = meta.file_offset;
      info.segment_info = absl::StrCat("byte_size: ", meta.byte_size);
      if (meta.shared_size != 0) {
        absl::StrAppend(&info.segment_info,
                        ", shared_offset: ", meta.shared_offset,
                        ", shared_size: ", meta.shared_size);
      }
      if (!read || meta.byte_size == 0) {
        continue;
      }
      const auto opened = node.OpenSegment(block, *read);
      if (opened->function.describe) {
        absl::StrAppend(&info.segment_info, ", encoding: ");
        opened->function.describe(*opened, info.segment_info);
      }
    }
  }

  void Visit(const irs::ColumnReader& node, uint64_t first_row) {
    AddBlocks(node, first_row);
    node.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
      path.push_back(sub.index);
      Visit(sub.column, first_row + sub.first_row);
      path.pop_back();
    });
  }
};

}  // namespace

std::vector<duckdb::ColumnSegmentInfo> SegmentsOf(
  const search::StoreVersion& version, std::span<const RelationColumn> columns,
  bool details) {
  std::vector<duckdb::ColumnSegmentInfo> result;
  uint64_t first_row = 0;
  const auto segments = version.Segments();
  for (size_t segment = 0; segment != segments.size(); ++segment) {
    const auto& view = segments[segment];
    std::optional<irs::ReadContext> read;
    if (details) {
      read.emplace(view.Base().Reader());
    }
    for (const auto* reader : view.Columns()) {
      const auto id = reader->Id();
      const auto column =
        absl::c_find_if(columns, [&](const RelationColumn& column) {
          return column.storage == id &&
                 column.in_row != RelationColumn::kNotInRow;
        });
      if (column == columns.end() && id != kGeneratedPKId) {
        continue;
      }
      const auto position = column == columns.end()
                              ? kColumnIdentifierGeneratedPk
                              : duckdb::idx_t{column->in_row};
      ColumnWalk{
        .out = result,
        .path = {position},
        .read = read ? &*read : nullptr,
        .column = position,
        .segment = segment,
      }
        .Visit(*reader, first_row);
    }
    first_row += view.Docs();
  }
  return result;
}

}  // namespace sdb::connector
