////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/vector/flat.hpp"
#include "server/formats/arrow/appender.hpp"
#include "server/formats/arrow/appender/append_data.hpp"
#include "server/formats/arrow/appender/scalar_data.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Enums
//===--------------------------------------------------------------------===//

// FIXME: support Large offsets (int64_t), this does not currently respect the
// 'arrow_large_buffer_size' setting

template<typename TGT>
struct ArrowEnumData : public ArrowScalarBaseData<TGT> {
  static void Initialize(ArrowAppendData& result, const LogicalType& type,
                         idx_t capacity) {
    result.GetMainBuffer().reserve(capacity * sizeof(TGT));
    ClientProperties dict_options = result.options;
    dict_options.arrow_offset_size = ArrowOffsetSize::REGULAR;
    auto enum_data = ArrowAppender::InitializeChild(
      LogicalType::VARCHAR, EnumType::GetSize(type), dict_options);
    enum_data->append_vector(*enum_data, EnumType::GetValuesInsertOrder(type),
                             0, EnumType::GetSize(type));
    result.child_data.push_back(std::move(enum_data));
  }

  static void Finalize(ArrowAppendData& append_data, const LogicalType& type,
                       ArrowArray* result) {
    result->n_buffers = 2;
    result->buffers[1] = append_data.GetMainBuffer().data();
    // finalize the enum child data, and assign it to the dictionary
    result->dictionary = &append_data.dictionary;
    append_data.dictionary = *ArrowAppender::FinalizeChild(
      LogicalType::VARCHAR, std::move(append_data.child_data[0]));
  }
};

}  // namespace duckdb
