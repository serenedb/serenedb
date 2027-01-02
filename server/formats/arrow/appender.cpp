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

#include "server/formats/arrow/appender.hpp"

#include <array>
#include <vector>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uuid.hpp"
#include "server/formats/arrow/appender/append_data.hpp"
#include "server/formats/arrow/appender/bool_data.hpp"
#include "server/formats/arrow/appender/enum_data.hpp"
#include "server/formats/arrow/appender/fixed_size_list_data.hpp"
#include "server/formats/arrow/appender/list_data.hpp"
#include "server/formats/arrow/appender/map_data.hpp"
#include "server/formats/arrow/appender/null_data.hpp"
#include "server/formats/arrow/appender/scalar_data.hpp"
#include "server/formats/arrow/appender/struct_data.hpp"
#include "server/formats/arrow/appender/union_data.hpp"
#include "server/formats/arrow/appender/varchar_data.hpp"
#include "server/formats/arrow/appender/variant_data.hpp"
#include "server/formats/arrow/buffer.hpp"
#include "server/formats/arrow/scan.hpp"
#include "server/formats/arrow/table_schema.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// ArrowAppender
//===--------------------------------------------------------------------===//

ArrowAppender::ArrowAppender(std::vector<LogicalType> types_p,
                             const idx_t initial_capacity,
                             ClientProperties options)
  : types(std::move(types_p)), options(options) {
  root_data.reserve(types.size());
  for (const auto& type : types) {
    root_data.push_back(InitializeChild(type, initial_capacity, options));
  }
}

ArrowAppender::~ArrowAppender() = default;

//! Append a data chunk to the underlying arrow array
void ArrowAppender::Append(DataChunk& input, idx_t from, idx_t to) {
  D_ASSERT(types == input.GetTypes());
  D_ASSERT(to >= from);
  for (idx_t i = 0; i < input.ColumnCount(); i++) {
    root_data[i]->append_vector(*root_data[i], input.data[i], from, to);
  }
  row_count += to - from;
}

std::vector<idx_t> ArrowAppender::AuxSizes() const {
  std::vector<idx_t> sizes;
  sizes.reserve(root_data.size());
  for (auto& data : root_data) {
    sizes.push_back(data->GetAuxBuffer().size());
  }
  return sizes;
}

void ArrowAppender::ReserveAux(std::span<const idx_t> sizes) {
  for (idx_t i = 0; i < sizes.size() && i < root_data.size(); i++) {
    root_data[i]->GetAuxBuffer().reserve(sizes[i]);
  }
}

void ArrowAppender::ReleaseArray(ArrowArray* array) {
  if (!array || !array->release) {
    return;
  }
  auto holder = static_cast<ArrowAppendData*>(array->private_data);
  for (int64_t i = 0; i < array->n_children; i++) {
    auto child = array->children[i];
    if (!child->release) {
      // Child was moved out of the array
      continue;
    }
    child->release(child);
    D_ASSERT(!child->release);
  }
  if (array->dictionary && array->dictionary->release) {
    array->dictionary->release(array->dictionary);
  }
  array->release = nullptr;
  delete holder;
}

//===--------------------------------------------------------------------===//
// Finalize Arrow Child
//===--------------------------------------------------------------------===//
ArrowArray* ArrowAppender::FinalizeChild(
  const LogicalType& type, std::unique_ptr<ArrowAppendData> append_data_p) {
  auto result = std::make_unique<ArrowArray>();

  auto& append_data = *append_data_p;
  result->private_data = append_data_p.release();
  result->release = ReleaseArray;
  result->n_children = 0;
  result->null_count = 0;
  result->offset = 0;
  result->dictionary = nullptr;
  result->buffers = append_data.buffers.data();
  result->null_count = NumericCast<int64_t>(append_data.null_count);
  result->length = NumericCast<int64_t>(append_data.row_count);
  result->buffers[0] = append_data.GetValidityBuffer().data();

  if (append_data.finalize) {
    append_data.finalize(append_data, type, result.get());
  }

  append_data.array = std::move(result);
  return append_data.array.get();
}

//! Returns the underlying arrow array
ArrowArray ArrowAppender::Finalize() {
  D_ASSERT(root_data.size() == types.size());
  auto root_holder = std::make_unique<ArrowAppendData>(options);

  ArrowArray result;
  // Configure root array
  result.length = NumericCast<int64_t>(row_count);
  result.n_buffers = 1;
  result.buffers =
    root_holder->buffers
      .data();  // there is no actual buffer there since we don't have NULLs
  result.offset = 0;
  result.null_count = 0;  // needs to be 0
  result.dictionary = nullptr;
  root_holder->child_data = std::move(root_data);

  root_holder->FinalizeChildren(
    result, [&](idx_t i) -> const LogicalType& { return types[i]; });

  // Release ownership to caller
  result.private_data = root_holder.release();
  result.release = ArrowAppender::ReleaseArray;
  return result;
}

//===--------------------------------------------------------------------===//
// Initialize Arrow Child
//===--------------------------------------------------------------------===//

template<typename OP>
static void InitializeAppenderForType(ArrowAppendData& append_data) {
  append_data.initialize = OP::Initialize;
  append_data.append_vector = OP::Append;
  append_data.finalize = OP::Finalize;
}

static void InitializeFunctionPointers(ArrowAppendData& append_data,
                                       const LogicalType& type) {
  // handle special logical types
  switch (type.id()) {
    case LogicalTypeId::SQLNULL:
      InitializeAppenderForType<ArrowNullData>(append_data);
      break;
    case LogicalTypeId::BOOLEAN:
      if (append_data.options.arrow_lossless_conversion) {
        InitializeAppenderForType<ArrowScalarData<int8_t, bool>>(append_data);
      } else {
        InitializeAppenderForType<ArrowBoolData>(append_data);
      }
      break;
    case LogicalTypeId::TINYINT:
      InitializeAppenderForType<ArrowScalarData<int8_t>>(append_data);
      break;
    case LogicalTypeId::SMALLINT:
      InitializeAppenderForType<ArrowScalarData<int16_t>>(append_data);
      break;
    case LogicalTypeId::DATE:
    case LogicalTypeId::INTEGER:
      InitializeAppenderForType<ArrowScalarData<int32_t>>(append_data);
      break;
    case LogicalTypeId::TIME_TZ: {
      if (append_data.options.arrow_lossless_conversion) {
        InitializeAppenderForType<ArrowScalarData<int64_t>>(append_data);
      } else {
        InitializeAppenderForType<
          ArrowScalarData<int64_t, dtime_tz_t, ArrowTimeTzConverter>>(
          append_data);
      }
      break;
    }
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::BIGINT:
      InitializeAppenderForType<ArrowScalarData<int64_t>>(append_data);
      break;
    case LogicalTypeId::UUID:
      if (append_data.options.arrow_lossless_conversion) {
        InitializeAppenderForType<
          ArrowScalarData<hugeint_t, hugeint_t, ArrowUUIDBlobConverter>>(
          append_data);
      } else {
        if (append_data.options.arrow_offset_size == ArrowOffsetSize::LARGE) {
          InitializeAppenderForType<
            ArrowVarcharData<hugeint_t, ArrowUUIDConverter>>(append_data);
        } else {
          InitializeAppenderForType<
            ArrowVarcharData<hugeint_t, ArrowUUIDConverter, int32_t>>(
            append_data);
        }
      }
      break;
    case LogicalTypeId::HUGEINT:
      InitializeAppenderForType<ArrowScalarData<hugeint_t>>(append_data);
      break;
    case LogicalTypeId::UHUGEINT:
      InitializeAppenderForType<ArrowScalarData<uhugeint_t>>(append_data);
      break;
    case LogicalTypeId::UTINYINT:
      InitializeAppenderForType<ArrowScalarData<uint8_t>>(append_data);
      break;
    case LogicalTypeId::USMALLINT:
      InitializeAppenderForType<ArrowScalarData<uint16_t>>(append_data);
      break;
    case LogicalTypeId::UINTEGER:
      InitializeAppenderForType<ArrowScalarData<uint32_t>>(append_data);
      break;
    case LogicalTypeId::UBIGINT:
      InitializeAppenderForType<ArrowScalarData<uint64_t>>(append_data);
      break;
    case LogicalTypeId::FLOAT:
      InitializeAppenderForType<ArrowScalarData<float>>(append_data);
      break;
    case LogicalTypeId::DOUBLE:
      InitializeAppenderForType<ArrowScalarData<double>>(append_data);
      break;
    case LogicalTypeId::DECIMAL:
      switch (type.InternalType()) {
        case PhysicalType::INT16:
          if (append_data.options.arrow_output_version >
              ArrowFormatVersion::V1_4) {
            InitializeAppenderForType<ArrowScalarData<int32_t, int16_t>>(
              append_data);
          } else {
            InitializeAppenderForType<ArrowScalarData<hugeint_t, int16_t>>(
              append_data);
          }
          break;
        case PhysicalType::INT32:
          if (append_data.options.arrow_output_version >
              ArrowFormatVersion::V1_4) {
            InitializeAppenderForType<ArrowScalarData<int32_t>>(append_data);
          } else {
            InitializeAppenderForType<ArrowScalarData<hugeint_t, int32_t>>(
              append_data);
          }
          break;
        case PhysicalType::INT64:
          if (append_data.options.arrow_output_version >
              ArrowFormatVersion::V1_4) {
            InitializeAppenderForType<ArrowScalarData<int64_t>>(append_data);
          } else {
            InitializeAppenderForType<ArrowScalarData<hugeint_t, int64_t>>(
              append_data);
          }
          break;
        case PhysicalType::INT128:
          InitializeAppenderForType<ArrowScalarData<hugeint_t>>(append_data);
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unsupported internal decimal type"));
      }
      break;
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::BIT:
    case LogicalTypeId::BIGNUM:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      if (type.id() != LogicalTypeId::VARCHAR &&
          append_data.options.arrow_output_version >=
            ArrowFormatVersion::V1_4) {
        InitializeAppenderForType<ArrowVarcharToStringViewData>(append_data);
      } else {
        if (append_data.options.arrow_offset_size == ArrowOffsetSize::LARGE) {
          InitializeAppenderForType<ArrowVarcharData<>>(append_data);
        } else {
          InitializeAppenderForType<
            ArrowVarcharData<string_t, ArrowVarcharConverter, int32_t>>(
            append_data);
        }
      }
      break;
    case LogicalTypeId::ENUM:
      irs::Resolve<EnumTypes>(type.InternalType(), [&]<typename T> {
        InitializeAppenderForType<ArrowEnumData<T>>(append_data);
      });
      break;
    case LogicalTypeId::INTERVAL:
      InitializeAppenderForType<
        ArrowScalarData<ArrowInterval, interval_t, ArrowIntervalConverter>>(
        append_data);
      break;
    case LogicalTypeId::UNION:
      InitializeAppenderForType<ArrowUnionData>(append_data);
      break;
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      InitializeAppenderForType<ArrowStructData>(append_data);
      break;
    case LogicalTypeId::ARRAY:
      InitializeAppenderForType<ArrowFixedSizeListData>(append_data);
      break;
    case LogicalTypeId::LIST: {
      if (append_data.options.arrow_use_list_view &&
          append_data.options.arrow_output_version >=
            ArrowFormatVersion::V1_4) {
        if (append_data.options.arrow_offset_size == ArrowOffsetSize::LARGE) {
          InitializeAppenderForType<ArrowListData<int64_t, true>>(append_data);
        } else {
          InitializeAppenderForType<ArrowListData<int32_t, true>>(append_data);
        }
      } else {
        if (append_data.options.arrow_offset_size == ArrowOffsetSize::LARGE) {
          InitializeAppenderForType<ArrowListData<int64_t>>(append_data);
        } else {
          InitializeAppenderForType<ArrowListData<int32_t>>(append_data);
        }
      }
      break;
    }
    case LogicalTypeId::MAP:
      InitializeAppenderForType<ArrowMapData>(append_data);
      break;
    case LogicalTypeId::VARIANT:
      InitializeAppenderForType<ArrowVariantData>(append_data);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unsupported type in Arrow Conversion: ",
                              type.ToString(), "\n"));
  }
}

std::unique_ptr<ArrowAppendData> ArrowAppender::InitializeChild(
  const LogicalType& type, const idx_t capacity,
  const ClientProperties& options) {
  auto result = std::make_unique<ArrowAppendData>(options);
  InitializeFunctionPointers(*result, type);
  result->initialize(*result, type, capacity);
  return result;
}

}  // namespace duckdb
