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

#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/norm_column_reader.hpp"
#include "iresearch/formats/column/norm_reader.hpp"
#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/formats/index/field_groups.hpp"
#include "iresearch/utils/lazy.hpp"

namespace irs {

inline constexpr std::string_view kNormExt = "nrm";

inline constexpr duckdb::field_id_t kNormGroupColumns = 0;

class SegmentNorms final {
 public:
  SegmentNorms() = default;
  SegmentNorms(std::shared_ptr<duckdb::InputFile> file,
               std::span<const NormColumnSpec> specs);
  SegmentNorms(std::shared_ptr<duckdb::InputFile> file, FieldIds&& ids,
               StoredGroups&& groups);
  SegmentNorms(SegmentNorms&&) noexcept = default;
  SegmentNorms& operator=(SegmentNorms&&) noexcept = default;

  const NormColumnReader* Column(field_id id) const;
  NormReader::ptr Reader(field_id id) const;

 private:
  struct LazyColumn {
    NormColumnMeta meta;
    Lazy<NormColumnReader> reader;
  };
  struct ColumnGroup {
    uint64_t MemoryBytes() const noexcept;

    std::vector<std::unique_ptr<LazyColumn>> columns;
  };

  ColumnGroup Load(duckdb::BinaryDeserializer& in, size_t first) const;

  std::shared_ptr<duckdb::InputFile> _file;
  FieldGroups<ColumnGroup> _columns;
};

}  // namespace irs
