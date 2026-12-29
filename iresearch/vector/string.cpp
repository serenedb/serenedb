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

#include "iresearch/vector/string.hpp"

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bit.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/immutable_strings.hpp"

namespace duckdb {

void VectorWriter<string_t>::InitializeHeap() {
  heap = StringVector::GetStringHeap(vector);
}

VectorScatterWriter<string_t>::VectorScatterWriter(Vector& vector)
  : vector(vector),
    data(FlatVector::GetDataMutable<string_t>(vector)),
    validity(FlatVector::ValidityMutable(vector)) {}

void VectorScatterWriter<string_t>::InitializeHeap() {
  heap = StringVector::GetStringHeap(vector);
}

VectorStringBuffer::VectorStringBuffer(Allocator& allocator,
                                       capacity_t capacity)
  : StandardVectorBuffer(allocator, capacity, sizeof(string_t)) {
  buffer_type = VectorBufferType::STRING_BUFFER;
}

VectorStringBuffer::VectorStringBuffer(capacity_t capacity)
  : StandardVectorBuffer(capacity, sizeof(string_t)) {
  buffer_type = VectorBufferType::STRING_BUFFER;
}

VectorStringBuffer::VectorStringBuffer(data_ptr_t data_ptr_p, count_t count)
  : StandardVectorBuffer(data_ptr_p, count, sizeof(string_t)) {
  buffer_type = VectorBufferType::STRING_BUFFER;
}

VectorStringBuffer::VectorStringBuffer(AllocatedData&& data_p, count_t count,
                                       const VectorStringBuffer& other)
  : StandardVectorBuffer(std::move(data_p), count, sizeof(string_t)) {
  auto auxiliary_data = other.GetAuxiliaryData();
  if (auxiliary_data) {
    AddAuxiliaryData(
      std::make_unique<AuxiliaryDataSetHolder>(std::move(auxiliary_data)));
  }
  buffer_type = VectorBufferType::STRING_BUFFER;
}

IRS_NO_INLINE StringHeap& VectorStringBuffer::AllocateHeap() {
  auto allocator = allocated_data.GetAllocator();
  auto data = std::make_unique<StringHeapHolder>(allocator);
  auto& result = data->heap;
  AddAuxiliaryData(std::move(data));
  return result;
}

idx_t StringHeapHolder::GetAllocationSize() const {
  return heap.AllocationSize();
}

void VectorStringBuffer::CopyInternal(const Vector& source,
                                      const SelectionVector& source_sel,
                                      idx_t source_offset, idx_t target_offset,
                                      idx_t copy_count) {
  const auto* input = FlatVector::GetData<string_t>(source);
  const auto* selection = source_sel.data();
  D_ASSERT(!selection || source_offset + copy_count <= source_sel.Capacity());
  auto* output = reinterpret_cast<string_t*>(data_ptr);
  const auto copy = [&](const auto text_of) {
    for (idx_t i = 0; i < copy_count; ++i) {
      const auto target_idx = target_offset + i;
      if (!validity.RowIsValid(target_idx)) {
        continue;
      }
      const auto source_idx = source_offset + i;
      output[target_idx] =
        text_of(input[selection ? selection[source_idx] : source_idx]);
    }
  };
  if (borrows_texts) {
    copy([](const string_t text) { return text; });
  } else {
    auto& append_heap = GetHeap();
    copy([&](const string_t text) { return append_heap.CopyBlob(text); });
  }
}

void VectorStringBuffer::SetValue(const LogicalType& type, idx_t index,
                                  const Value& val) {
  if (!val.IsNull() && val.type() != type) {
    SetValue(type, index, val.DefaultCastAs(type));
    return;
  }
  validity.Set(index, !val.IsNull());
  if (!val.IsNull()) {
    reinterpret_cast<string_t*>(data_ptr)[index] =
      GetHeap().AddBlob(StringValue::Get(val));
  }
}

void VectorStringBuffer::VerifyInternal(const LogicalType& type,
                                        const SelectionVector& sel,
                                        idx_t count) const {
  StandardVectorBuffer::VerifyInternal(type, sel, count);

  D_ASSERT(type.InternalType() == PhysicalType::VARCHAR);
  auto data = reinterpret_cast<const string_t*>(data_ptr);
  for (idx_t i = 0; i < count; i++) {
    auto idx = sel.get_index(i);
    if (!validity.RowIsValid(idx)) {
      // NULL
      continue;
    }
    auto& str = data[idx];
    switch (type.id()) {
      case LogicalTypeId::BIT: {
        auto buf = str.GetData();
        if (idx_t(*buf) >= 8) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Internal bit type inconsistency - padding "
                                  "bits should be < 8 but got ",
                                  idx_t(*buf)));
        }
        Bit::Verify(str);
        break;
      }
      case LogicalTypeId::BIGNUM:
        Bignum::Verify(static_cast<bignum_t>(str));
        break;
      case LogicalTypeId::VARCHAR:
        // verify that the string is correct unicode
        str.ForceVerify();
        break;
      default:
        break;
    }
  }
}

std::shared_ptr<VectorBuffer> VectorStringBuffer::SliceInternal(
  const LogicalType& type, idx_t offset, idx_t end) {
  auto type_size = GetTypeIdSize(type.InternalType());
  auto offset_ptr = data_ptr + type_size * offset;
  auto count = count_t(end - offset);
  auto result = std::make_shared<VectorStringBuffer>(offset_ptr, count);
  result->GetValidityMask().Slice(validity, offset, count);
  result->AddAuxiliaryData(
    std::make_unique<VectorBufferHolder>(shared_from_this()));
  return result;
}

std::shared_ptr<VectorBuffer> VectorStringBuffer::ConstantSliceInternal(
  const LogicalType& type, count_t count) {
  auto result = std::make_shared<VectorStringBuffer>(data_ptr, count);
  result->GetValidityMask().Set(0, validity.RowIsValid(0));
  result->SetVectorType(VectorType::CONSTANT_VECTOR);
  result->AddAuxiliaryData(
    std::make_unique<VectorBufferHolder>(shared_from_this()));
  return result;
}

std::shared_ptr<VectorBuffer> VectorStringBuffer::CreateBuffer(
  AllocatedData&& new_data, count_t count) const {
  return std::make_shared<VectorStringBuffer>(std::move(new_data), count,
                                              *this);
}

std::shared_ptr<VectorBuffer> VectorStringBuffer::FlattenSliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) const {
  auto result = StandardVectorBuffer::FlattenSliceInternal(type, sel, count);
  if (!result) {
    // already flat - bail
    return nullptr;
  }
  // add heap reference from source to result
  if (auxiliary_data) {
    result->AddAuxiliaryData(ImmutableStrings::Reference(auxiliary_data));
  }
  return result;
}

static IRS_NO_INLINE void InitializeStringBuffer(Vector& vector) {
  if (vector.GetType().InternalType() != PhysicalType::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("StringVector::GetStringBuffer - vector is not of "
                            "internal type VARCHAR but of type ",
                            vector.GetType().ToString()));
  }
  if (vector.GetBufferRef()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("StringVector::GetStringBuffer called on a vector "
                            "- but that vector does NOT have a string buffer"));
  }
  vector.SetBuffer(std::make_shared<VectorStringBuffer>(nullptr, count_t(0)));
}

VectorStringBuffer& StringVector::GetStringBuffer(Vector& vector) {
  if (vector.GetType().InternalType() != PhysicalType::VARCHAR ||
      !vector.GetBufferRef() ||
      vector.Buffer().GetBufferType() != VectorBufferType::STRING_BUFFER)
    [[unlikely]] {
    InitializeStringBuffer(vector);
  }
  return downCast<VectorStringBuffer>(vector.BufferMutable());
}

ArenaAllocator& StringVector::GetStringAllocator(Vector& vector) {
  return GetStringBuffer(vector).GetStringAllocator();
}

StringHeap& StringVector::GetStringHeap(Vector& vector) {
  return GetStringBuffer(vector).GetHeap();
}

string_t StringVector::AddStringOrBlob(Vector& vector, std::string_view data) {
  auto& buffer = GetStringBuffer(vector);
  return data.size() <= string_t::INLINE_LENGTH
           ? string_t{data}
           : buffer.GetHeap().AddBlob(data);
}

string_t StringVector::CopyBlob(Vector& vector, string_t data) {
  auto& buffer = GetStringBuffer(vector);
  return data.IsInlined() ? data
                          : buffer.GetStringAllocator().CopyLongString(data);
}

string_t StringVector::EmptyString(Vector& vector, idx_t len) {
  auto& buffer = GetStringBuffer(vector);
  return len <= string_t::INLINE_LENGTH
           ? string_t{UnsafeNumericCast<uint32_t>(len)}
           : buffer.GetHeap().EmptyString(len);
}

void StringVector::AddAuxiliaryData(Vector& vector,
                                    std::unique_ptr<AuxiliaryDataHolder> data) {
  vector.AddAuxiliaryData(std::move(data));
}

void StringVector::AddHeapReference(Vector& vector, const Vector& other) {
  vector.AddHeapReference(other);
}

}  // namespace duckdb
