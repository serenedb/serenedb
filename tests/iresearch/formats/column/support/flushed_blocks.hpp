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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/list_ingest.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "index_dir.hpp"

namespace tests::flushed_blocks {

inline constexpr irs::field_id kField = 1;

class FlushedBlocks {
 public:
  explicit FlushedBlocks(const duckdb::LogicalType& type) {
    _meta.id = kField;
    _meta.type = type;
  }

  void Add(const irs::codecs::Codec& codec, duckdb::BaseStatistics stats,
           uint64_t rows, std::string_view bytes, std::string_view shared) {
    if (rows == 0) {
      return;
    }
    if (!shared.empty() && shared != _shared) {
      _shared_offset = Append(shared);
      _shared = shared;
    }
    auto& block = _meta.data.emplace_back(irs::ColumnBlockMeta{
      .statistics = std::move(stats),
      .tuple_count = rows,
      .codec = &codec,
    });
    if (!bytes.empty()) {
      block.file_offset = Append(bytes);
      block.byte_size = bytes.size();
      if (!shared.empty()) {
        block.shared_offset = _shared_offset;
        block.shared_size = shared.size();
      }
    }
  }

  template<typename Self>
  auto& Blocks(this Self& self) noexcept {
    return self._meta.data;
  }

  irs::SegmentReader Open(const tests::IndexDir& dir) {
    constexpr std::string_view kFile = "blocks";
    {
      auto out = dir.Create(kFile);
      out->WriteData(reinterpret_cast<const irs::byte_type*>(_file.data()),
                     _file.size());
      out->Close();
    }
    irs::SegmentMeta footer;
    footer.columns.push_back(std::move(_meta));
    return irs::SegmentReader{
      dir.Buffers(), dir.Open(kFile, duckdb::MappedFileAccess::SEQUENTIAL),
      std::move(footer)};
  }

 private:
  uint64_t Append(std::string_view bytes) {
    _file.resize(duckdb::AlignValue<size_t, 8>(_file.size()), '\0');
    const auto at = _file.size();
    _file.append(bytes);
    return at;
  }

  irs::ColumnMeta _meta;
  std::string _file;
  std::string _shared;
  uint64_t _shared_offset = 0;
};

class Rows {
 public:
  Rows(const duckdb::LogicalType& type, std::vector<duckdb::Value> values)
    : _type{type}, _values{std::move(values)} {
    for (uint64_t pos = 0; pos < _values.size();) {
      const auto take =
        std::min<duckdb::idx_t>(_values.size() - pos, STANDARD_VECTOR_SIZE);
      auto& v = _vectors.emplace_back(type, STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        v.SetValue(k, _values[pos + k]);
      }
      duckdb::FlatVector::SetSize(v, take);
      pos += take;
    }
    for (const auto& v : _vectors) {
      _chunks.push_back(irs::RefChunk(v, v.size()));
    }
  }

  const duckdb::LogicalType& Type() const noexcept { return _type; }
  std::span<const irs::WriteChunk> Chunks() const noexcept { return _chunks; }
  uint64_t Count() const noexcept { return _values.size(); }

  void ExpectReadBack(irs::SegmentReader& r) const {
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), _values.size());
    auto state = col->InitScan(r.Ctx());
    for (uint64_t pos = 0; pos < _values.size();) {
      const auto take =
        std::min<duckdb::idx_t>(_values.size() - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{col->Type(), STANDARD_VECTOR_SIZE};
      col->Scan(state, out, take);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(out.GetValue(k), _values[pos + k]))
          << "row " << pos + k << ": " << out.GetValue(k).ToString()
          << " != " << _values[pos + k].ToString();
      }
      pos += take;
    }
    irs::ColumnReader::PointReader reader{r, *col};
    duckdb::Vector one{col->Type(), 1};
    for (uint64_t g = _values.size(); g-- > 0;) {
      if (g % 37 != 0 && g + 1 != _values.size()) {
        continue;
      }
      duckdb::FlatVector::ValidityMutable(one).Reset();
      ASSERT_EQ(reader.FetchRow(g, one, 0), !_values[g].IsNull()) << g;
      if (!_values[g].IsNull()) {
        ASSERT_TRUE(duckdb::Value::NotDistinctFrom(one.GetValue(0), _values[g]))
          << "row " << g;
      }
    }
  }

 private:
  duckdb::LogicalType _type;
  std::vector<duckdb::Value> _values;
  std::vector<duckdb::Vector> _vectors;
  std::vector<irs::WriteChunk> _chunks;
};

}  // namespace tests::flushed_blocks
