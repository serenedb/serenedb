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

#include "network/http/result_texts.hpp"

#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/common/types/string_copy.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/formats/value_text.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <optional>
#include <type_traits>

#include "connector/functions/es_ip.hpp"

namespace sdb::network::http {
namespace {

template<typename T>
duckdb::LogicalType TypeOf() {
  if constexpr (std::is_same_v<T, bool>) {
    return duckdb::LogicalType::BOOLEAN;
  } else if constexpr (std::is_same_v<T, int64_t>) {
    return duckdb::LogicalType::BIGINT;
  } else if constexpr (std::is_same_v<T, float>) {
    return duckdb::LogicalType::FLOAT;
  } else {
    static_assert(std::is_same_v<T, double>);
    return duckdb::LogicalType::DOUBLE;
  }
}

std::string_view NullText(CellText kind) {
  switch (kind) {
    case CellText::kText:
      return {};
    case CellText::kSqlText:
      return "NULL";
    case CellText::kEsJson:
      return "null";
  }
  return {};
}

}  // namespace

ColumnTexts::ColumnTexts(duckdb::QueryResult& result, duckdb::idx_t column,
                         CellText text, duckdb::LogicalTypeId as)
  : _kind{text} {
  auto& rows = result.Collection();
  _offsets.reserve(rows.Count() + 1);
  _nulls.reserve(rows.Count());
  for (auto& chunk : rows.Chunks(std::vector<duckdb::column_t>{column})) {
    const auto count = chunk.size();
    if (count == 0) {
      continue;
    }
    auto& vector = chunk.data[0];
    if (as != duckdb::LogicalTypeId::INVALID && vector.GetType().id() != as) {
      AppendCast(vector, count, duckdb::LogicalType{as});
    } else if (as == duckdb::LogicalTypeId::FLOAT) {
      AppendValueTexts<duckdb::TextForm::Json>(vector, count);
    } else {
      AppendChunk(vector, count);
    }
  }
}

void ColumnTexts::EndRow(bool null) {
  _offsets.push_back(_text.Size());
  _nulls.push_back(null);
}

void ColumnTexts::AppendCast(duckdb::Vector& vector, duckdb::idx_t count,
                             const duckdb::LogicalType& type) {
  duckdb::Vector cast{type, count};
  duckdb::VectorOperations::DefaultCast(vector, cast, count);
  AppendChunk(cast, count);
}

void ColumnTexts::AppendChunk(duckdb::Vector& vector, duckdb::idx_t count) {
  const auto id = vector.GetType().id();
  if (_kind != CellText::kEsJson) {
    switch (duckdb::ValueTextColumn::Source(vector.GetType())) {
      case duckdb::ValueTextSource::STRING:
        AppendStrings(vector, count);
        return;
      case duckdb::ValueTextSource::VALUE:
        AppendValueTexts<duckdb::TextForm::DuckDB>(vector, count);
        return;
      case duckdb::ValueTextSource::CAST:
        AppendCast(vector, count, duckdb::LogicalType::VARCHAR);
        return;
    }
  }
  switch (id) {
    case duckdb::LogicalTypeId::VARCHAR:
      AppendStrings(vector, count);
      return;
    case duckdb::LogicalTypeId::BOOLEAN:
    case duckdb::LogicalTypeId::TINYINT:
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
    case duckdb::LogicalTypeId::UBIGINT:
    case duckdb::LogicalTypeId::DOUBLE:
      AppendValueTexts<duckdb::TextForm::Json>(vector, count);
      return;
    case duckdb::LogicalTypeId::FLOAT:
      AppendCast(vector, count, duckdb::LogicalType::DOUBLE);
      return;
    case duckdb::LogicalTypeId::TIMESTAMP:
      AppendEach<int64_t>(vector, count, [&](int64_t micros) {
        _text.Append(micros / 1000 - (micros % 1000 < 0));
      });
      return;
    case duckdb::LogicalTypeId::TIMESTAMP_NS:
      AppendEach<int64_t>(vector, count,
                          [&](int64_t nanos) { _text.Append(nanos); });
      return;
    // The key of an ip.
    case duckdb::LogicalTypeId::UHUGEINT:
      AppendEach<duckdb::uhugeint_t>(
        vector, count, [&](duckdb::uhugeint_t address) {
          _text.AppendQuoted(std::string_view{connector::EsIpText(
            absl::MakeUint128(address.upper, address.lower))});
        });
      return;
    default:
      AppendCast(vector, count, duckdb::LogicalType::VARCHAR);
      return;
  }
}

void ColumnTexts::AppendStrings(const duckdb::Vector& vector,
                                duckdb::idx_t count) {
  duckdb::UnifiedVectorFormat data;
  vector.ToUnifiedFormat(data);
  const auto* strings =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(data);
  const auto null_text = NullText(_kind);
  const bool quoted =
    _kind == CellText::kEsJson && !vector.GetType().IsJSONType();
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto idx = data.sel->get_index(row);
    if (!data.validity.RowIsValid(idx)) {
      _text.AppendRaw(null_text);
      EndRow(true);
      continue;
    }
    const std::string_view value{strings[idx].GetData(),
                                 strings[idx].GetSize()};
    if (quoted) {
      _text.AppendQuoted(value);
    } else {
      _text.AppendRaw(value);
    }
    EndRow(false);
  }
}

template<typename Form>
void ColumnTexts::AppendValueTexts(const duckdb::Vector& vector,
                                   duckdb::idx_t count) {
  duckdb::UnifiedVectorFormat data;
  vector.ToUnifiedFormat(data);
  duckdb::ValueTextFraming framing;
  framing.null_text = NullText(_kind);
  const auto column = _writer.Bind<Form>(vector.GetType(), data, framing);
  _sizes.resize(count);
  column.size(column, 0, count, _sizes.data());
  size_t total = 0;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    total += _sizes[row];
  }
  _cursors.resize(count);
  auto at = _text.Size();
  _text.Write(total + duckdb::STRING_COPY_SLACK, [&](char* out) {
    for (duckdb::idx_t row = 0; row < count; ++row) {
      _cursors[row] = out;
      out += _sizes[row];
    }
    column.write(column, 0, count, _cursors.data());
    return out;
  });
  irs::containers::ReserveMore(_nulls, count);
  irs::containers::ReserveMore(_offsets, count);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    at += _sizes[row];
    _offsets.push_back(at);
    _nulls.push_back(!data.validity.RowIsValid(data.sel->get_index(row)));
  }
}

template<typename T, typename Append>
void ColumnTexts::AppendEach(const duckdb::Vector& vector, duckdb::idx_t count,
                             Append append) {
  duckdb::UnifiedVectorFormat data;
  vector.ToUnifiedFormat(data);
  const auto* values = duckdb::UnifiedVectorFormat::GetData<T>(data);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto idx = data.sel->get_index(row);
    if (!data.validity.RowIsValid(idx)) {
      _text.AppendRaw(NullText(_kind));
      EndRow(true);
      continue;
    }
    append(values[idx]);
    EndRow(false);
  }
}

template<typename T>
std::vector<T> ColumnValues(duckdb::QueryResult& result, duckdb::idx_t column) {
  auto& rows = result.Collection();
  std::vector<T> values;
  values.reserve(rows.Count());
  const auto type = TypeOf<T>();
  for (auto& chunk : rows.Chunks(std::vector<duckdb::column_t>{column})) {
    const auto count = chunk.size();
    if (count == 0) {
      continue;
    }
    const duckdb::Vector* vector = &chunk.data[0];
    std::optional<duckdb::Vector> cast;
    if (vector->GetType() != type) {
      cast.emplace(type, count);
      duckdb::VectorOperations::DefaultCast(chunk.data[0], *cast, count);
      vector = &*cast;
    }
    duckdb::UnifiedVectorFormat data;
    vector->ToUnifiedFormat(data);
    const auto* typed = duckdb::UnifiedVectorFormat::GetData<T>(data);
    for (duckdb::idx_t row = 0; row < count; ++row) {
      const auto idx = data.sel->get_index(row);
      values.push_back(data.validity.RowIsValid(idx) ? typed[idx] : T{});
    }
  }
  return values;
}

template std::vector<bool> ColumnValues<bool>(duckdb::QueryResult&,
                                              duckdb::idx_t);
template std::vector<int64_t> ColumnValues<int64_t>(duckdb::QueryResult&,
                                                    duckdb::idx_t);
template std::vector<float> ColumnValues<float>(duckdb::QueryResult&,
                                                duckdb::idx_t);
template std::vector<double> ColumnValues<double>(duckdb::QueryResult&,
                                                  duckdb::idx_t);

}  // namespace sdb::network::http
