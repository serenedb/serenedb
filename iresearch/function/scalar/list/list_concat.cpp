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

#include "iresearch/function/scalar/list/list_concat.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

constexpr idx_t kBlockSize = 64;
constexpr idx_t kMaxBlocks = 32;
constexpr idx_t kBits = ValidityMask::BITS_PER_VALUE;
constexpr idx_t kFewValues = 4;
constexpr idx_t kShortConstant = kBlockSize / 16;

struct ValueSizeAxis
  : irs::Axis<idx_t{8}, idx_t{16}, idx_t{4}, idx_t{1}, idx_t{2}> {
  static constexpr idx_t Of(idx_t size) noexcept { return size; }
};

using Ranges = irs::ScratchVector<list_entry_t>;

struct ListConcatState final : public FunctionLocalState {
  explicit ListConcatState(idx_t parts) : ranges(parts) {}

  std::vector<Ranges> ranges;
};

struct TakenRows {
  list_entry_t RangeOf(idx_t row) const {
    return ranges ? ranges[is_constant ? 0 : row]
                  : list_entry_t{rows ? rows[row] : row, 1};
  }

  const list_entry_t* ranges = nullptr;
  const sel_t* rows = nullptr;
  idx_t total = 0;
  bool is_constant = false;
};

struct Part {
  const Vector& Elements() const { return owned ? *owned : *borrowed; }

  void Borrow(const Vector& elements, idx_t readable, bool may_be_constant) {
    const auto type = elements.GetVectorType();
    borrowed = &elements;
    size = readable;
    if (type != VectorType::FLAT_VECTOR &&
        !(may_be_constant && type == VectorType::CONSTANT_VECTOR)) {
      owned.emplace(Vector::Ref(elements)).Flatten();
    }
  }

  TakenRows taken;
  idx_t size = 0;
  uint64_t shift = 0;
  const Vector* borrowed = nullptr;
  std::optional<Vector> owned;
  Ranges owned_ranges;
  UnifiedVectorFormat format;
  std::array<data_t, 2 * kBlockSize> padded;
};

using Parts = absl::InlinedVector<Part, 4>;

template<idx_t kSize, bool kShifts>
IRS_FORCE_INLINE void CopyValues(data_ptr_t IRS_RESTRICT target,
                                 const data_t* IRS_RESTRICT source, idx_t count,
                                 [[maybe_unused]] uint64_t shift) {
  if constexpr (kShifts) {
    for (idx_t i = 0; i < count; ++i) {
      auto list = Load<list_entry_t>(source + i * kSize);
      list.offset += shift;
      Store(list, target + i * kSize);
    }
  } else {
    memcpy(target, source, count * kSize);
  }
}

template<idx_t kSize, bool kShifts>
struct RangeSource {
  static constexpr idx_t kBlock = kBlockSize / kSize;

  explicit RangeSource(Part& part)
    : ranges(part.taken.ranges), shift(part.shift) {
    if (part.taken.total == 0) {
      data = part.padded.data();
      return;
    }
    data = FlatVector::GetData(part.Elements());
    if (part.size >= kBlock) {
      block_end = part.size - kBlock + 1;
      return;
    }
    memcpy(part.padded.data(), data, part.size * kSize);
    data = part.padded.data();
    block_end = kBlock;
  }

  IRS_FORCE_INLINE idx_t Copy(idx_t row, data_ptr_t target) const {
    const auto [offset, length] = ranges[row];
    const auto* const source = data + offset * kSize;
    if (offset >= block_end) [[unlikely]] {
      CopyValues<kSize, kShifts>(target, source, length, shift);
      return length;
    }
    CopyValues<kSize, kShifts>(target, source, kBlock, shift);
    if (length > kBlock) [[unlikely]] {
      if (offset + length >= block_end || length > kBlock * kMaxBlocks) {
        CopyValues<kSize, kShifts>(target + kBlockSize, source + kBlockSize,
                                   length - kBlock, shift);
        return length;
      }
      for (idx_t at = kBlockSize; at < length * kSize; at += kBlockSize) {
        CopyValues<kSize, kShifts>(target + at, source + at, kBlock, shift);
      }
    }
    return length;
  }

  const list_entry_t* ranges;
  uint64_t shift;
  const_data_ptr_t data;
  idx_t block_end = 0;
};

template<idx_t kSize, bool kShifts, bool kSelected>
struct ValueSource {
  explicit ValueSource(const Part& part)
    : rows(part.taken.rows),
      data(FlatVector::GetData(part.Elements())),
      shift(part.shift) {}

  IRS_FORCE_INLINE idx_t Copy(idx_t row, data_ptr_t target) const {
    const auto value = kSelected ? idx_t{rows[row]} : row;
    CopyValues<kSize, kShifts>(target, data + value * kSize, 1, shift);
    return 1;
  }

  const sel_t* rows;
  const_data_ptr_t data;
  uint64_t shift;
};

template<idx_t kSize, bool kShifts>
struct ConstantSource {
  static constexpr idx_t kBlock = kBlockSize / kSize;

  explicit ConstantSource(const Part& part)
    : length(part.taken.ranges->length), shift(part.shift) {
    if (length != 0) {
      memcpy(block.data(),
             FlatVector::GetData(part.Elements()) +
               part.taken.ranges->offset * kSize,
             length * kSize);
    }
  }

  IRS_FORCE_INLINE idx_t Copy(idx_t, data_ptr_t target) const {
    CopyValues<kSize, kShifts>(target, block.data(), kBlock, shift);
    return length;
  }

  idx_t length;
  uint64_t shift;
  alignas(kBlockSize) std::array<data_t, kBlockSize> block;
};

template<idx_t kSize, bool kShifts>
struct ManySources {
  explicit ManySources(std::span<Part> parts) {
    sources.reserve(parts.size());
    for (auto& part : parts) {
      sources.emplace_back(part);
    }
  }

  IRS_FORCE_INLINE idx_t Copy(idx_t row, data_ptr_t target) const {
    idx_t length = 0;
    for (const auto& source : sources) {
      length += source.Copy(row, target + length * kSize);
    }
    return length;
  }

  absl::InlinedVector<RangeSource<kSize, kShifts>, 4> sources;
};

template<idx_t kSize, typename... Sources>
IRS_NO_INLINE void CopyRows(idx_t count, idx_t offset, list_entry_t* lists,
                            data_ptr_t target, const Sources... sources) {
  for (idx_t row = 0; row < count; ++row) {
    const auto begin = offset;
    ((offset += sources.Copy(row, target + offset * kSize)), ...);
    lists[row] = {begin, offset - begin};
  }
}

template<idx_t kSize, bool kShifts>
void CopyFixedSize(std::span<Part> parts, idx_t count, idx_t begin,
                   list_entry_t* lists, Vector& target_vector) {
  auto* const target = FlatVector::GetDataMutable(target_vector);
  const auto copy = [&](auto&&... sources) {
    CopyRows<kSize>(count, begin, lists, target,
                    std::forward<decltype(sources)>(sources)...);
  };
  using Range = RangeSource<kSize, kShifts>;
  if (parts.size() == 3) {
    return copy(Range{parts[0]}, Range{parts[1]}, Range{parts[2]});
  }
  if (parts.size() != 2) {
    return copy(ManySources<kSize, kShifts>{parts});
  }
  using Constant = ConstantSource<kSize, kShifts>;
  using Value = ValueSource<kSize, kShifts, false>;
  using Selected = ValueSource<kSize, kShifts, true>;
  auto& first = parts[0];
  auto& second = parts[1];
  if (first.taken.ranges && second.taken.ranges) {
    first.taken.is_constant    ? copy(Constant{first}, Range{second})
    : second.taken.is_constant ? copy(Range{first}, Constant{second})
                               : copy(Range{first}, Range{second});
  } else if (first.taken.ranges) {
    second.taken.rows ? copy(Range{first}, Selected{second})
                      : copy(Range{first}, Value{second});
  } else {
    first.taken.rows ? copy(Selected{first}, Range{second})
                     : copy(Value{first}, Range{second});
  }
}

void CopyNulls(std::span<const Part> parts, idx_t count,
               const list_entry_t* lists, Vector& target) {
  auto& nulls = FlatVector::ValidityMutable(target);
  for (idx_t i = 0; i < parts.size(); ++i) {
    const auto& part = parts[i];
    if (part.taken.total == 0) {
      continue;
    }
    const auto taken = part.taken;
    const auto& validity = part.Elements().Buffer().GetValidityMask();
    if (validity.CannotHaveNull() ||
        (!taken.rows && validity.CheckAllValid(part.size))) {
      continue;
    }
    nulls.EnsureWritable();
    auto* const target_words = nulls.GetData();
    const auto* const words = validity.GetData();
    const auto position_of = [&](idx_t row) {
      auto position = lists[row].offset;
      for (const auto& before : parts.first(i)) {
        position += before.taken.RangeOf(row).length;
      }
      return position;
    };
    if (!taken.ranges && !taken.rows) {
      for (idx_t row = 0; row < count; row += kBits) {
        irs::ForEachSetBit(
          ~words[row / kBits] & irs::TailMask(std::min(count - row, kBits)),
          [&](uint32_t bit) {
            nulls.SetInvalidUnsafe(position_of(row + bit));
          });
      }
      continue;
    }
    for (idx_t row = 0; row < count; ++row) {
      const auto [offset, length] = taken.RangeOf(row);
      for (idx_t at = 0; at < length; at += kBits) {
        const auto from = offset + at;
        const auto size = std::min(length - at, kBits);
        auto valid = words[from / kBits] >> (from % kBits);
        if (from % kBits + size > kBits) {
          valid |= words[from / kBits + 1] << (kBits - from % kBits);
        }
        const auto invalid = ~valid & irs::TailMask(size);
        if (invalid == 0) {
          continue;
        }
        const auto to = position_of(row) + at;
        target_words[to / kBits] &= ~(invalid << (to % kBits));
        if (to % kBits + size > kBits) {
          target_words[to / kBits + 1] &= ~(invalid >> (kBits - to % kBits));
        }
      }
    }
  }
}

template<typename Visit>
void ForEachElement(const TakenRows taken, idx_t count, Visit&& visit) {
  for (idx_t row = 0; row < count; ++row) {
    const auto [offset, length] = taken.RangeOf(row);
    for (idx_t i = 0; i < length; ++i) {
      visit(offset + i);
    }
  }
}

bool TakesFewValues(const Part& part, idx_t count) {
  const auto& elements = part.Elements();
  const auto size = ListVector::GetListSize(elements);
  if (size <= kFewValues * part.taken.total) {
    return false;
  }
  const auto* const lists = FlatVector::GetData<list_entry_t>(elements);
  const auto& validity = elements.Buffer().GetValidityMask();
  idx_t taken = 0;
  ForEachElement(part.taken, count, [&](idx_t element) {
    taken += validity.RowIsValid(element) ? lists[element].length : 0;
  });
  return kFewValues * taken < size;
}

void PickOut(Part& part, idx_t count) {
  const auto& elements = part.Elements();
  SelectionVector taken{part.taken.total};
  idx_t size = 0;
  ForEachElement(part.taken, count,
                 [&](idx_t element) { taken.set_index(size++, element); });
  Vector picked{elements.GetType(), size};
  VectorOperations::Copy(elements, picked, taken, size, 0, 0);
  FlatVector::SetSize(picked, size);
  if (part.taken.ranges) {
    auto* const ranges = irs::RoomFor(part.owned_ranges, count);
    idx_t offset = 0;
    for (idx_t row = 0; row < count; ++row) {
      ranges[row] = {offset, part.taken.RangeOf(row).length};
      offset += ranges[row].length;
    }
    part.taken.ranges = ranges;
    part.taken.is_constant = false;
  }
  part.taken.rows = nullptr;
  part.size = size;
  part.owned.emplace(std::move(picked));
}

void WriteLists(std::span<const Part> parts, idx_t count, idx_t offset,
                list_entry_t* lists) {
  for (idx_t row = 0; row < count; ++row) {
    idx_t length = 0;
    for (const auto& part : parts) {
      length += part.taken.RangeOf(row).length;
    }
    lists[row] = {offset, length};
    offset += length;
  }
}

void CopyElements(std::span<Part> parts, idx_t count, idx_t begin,
                  list_entry_t* lists, Vector& target);

void CopyFields(std::span<Part> parts, idx_t count, idx_t begin,
                list_entry_t* lists, Vector& target) {
  auto& fields = StructVector::GetEntries(target);
  if (fields.empty()) {
    return WriteLists(parts, count, begin, lists);
  }
  for (idx_t i = 0; i < fields.size(); ++i) {
    Parts columns(parts.size());
    for (idx_t k = 0; k < parts.size(); ++k) {
      columns[k].taken = parts[k].taken;
      if (parts[k].taken.total != 0) {
        const auto& elements = parts[k].Elements();
        columns[k].Borrow(
          StructVector::GetEntries(elements)[i], parts[k].size,
          elements.GetVectorType() == VectorType::CONSTANT_VECTOR);
      }
    }
    CopyElements(absl::MakeSpan(columns), count, begin, lists, fields[i]);
  }
}

void CopyLists(std::span<Part> parts, idx_t count, idx_t begin,
               list_entry_t* lists, Vector& target) {
  auto size = ListVector::GetListSize(target);
  for (auto& part : parts) {
    if (part.taken.total != 0) {
      if (TakesFewValues(part, count)) {
        PickOut(part, count);
      }
      part.shift = size;
      size += ListVector::GetListSize(part.Elements());
    }
  }
  ListVector::Reserve(target, size + kBlockSize);
  for (const auto& part : parts) {
    if (part.taken.total == 0) {
      continue;
    }
    const auto& source = ListVector::GetChild(part.Elements());
    const list_entry_t all{0, source.size()};
    list_entry_t copied{part.shift, source.size()};
    if (all.length != 0) {
      Part values;
      values.taken.ranges = &all;
      values.taken.total = all.length;
      values.Borrow(source, all.length, false);
      CopyElements({&values, 1}, 1, copied.offset, &copied,
                   ListVector::GetChildMutable(target));
    }
  }
  ListVector::SetListSize(target, size);
  CopyFixedSize<sizeof(list_entry_t), true>(parts, count, begin, lists, target);
}

void CopyArrays(std::span<Part> parts, idx_t count, idx_t begin,
                list_entry_t* lists, Vector& target) {
  WriteLists(parts, count, begin, lists);
  const auto width = ArrayType::GetSize(target.GetType());
  Ranges widened(count * (parts.size() + 1));
  const auto widen = [&](idx_t at, auto&& range_of) {
    auto* const ranges = widened.data() + at * count;
    for (idx_t row = 0; row < count; ++row) {
      const auto [offset, length] = range_of(row);
      ranges[row] = {offset * width, length * width};
    }
    return ranges;
  };
  Parts values(parts.size());
  for (idx_t i = 0; i < parts.size(); ++i) {
    values[i].taken.ranges =
      widen(i, [&](idx_t row) { return parts[i].taken.RangeOf(row); });
    values[i].taken.total = parts[i].taken.total * width;
    if (values[i].taken.total != 0) {
      values[i].Borrow(ArrayVector::GetChild(parts[i].Elements()),
                       parts[i].size * width, false);
    }
  }
  CopyElements(absl::MakeSpan(values), count, begin * width,
               widen(parts.size(), [&](idx_t row) { return lists[row]; }),
               ArrayVector::GetChildMutable(target));
}

void CopyElements(std::span<Part> parts, idx_t count, idx_t begin,
                  list_entry_t* lists, Vector& target) {
  const auto type = target.GetType().InternalType();
  switch (type) {
    case PhysicalType::STRUCT:
      CopyFields(parts, count, begin, lists, target);
      break;
    case PhysicalType::LIST:
      CopyLists(parts, count, begin, lists, target);
      break;
    case PhysicalType::ARRAY:
      CopyArrays(parts, count, begin, lists, target);
      break;
    default:
      irs::Resolve<ValueSizeAxis>(GetTypeIdSize(type), [&]<idx_t kSize> {
        CopyFixedSize<kSize, false>(parts, count, begin, lists, target);
      });
      break;
  }
  if (type == PhysicalType::VARCHAR) {
    for (const auto& part : parts) {
      if (part.taken.total != 0) {
        StringVector::AddHeapReference(target, part.Elements());
      }
    }
  }
  CopyNulls(parts, count, lists, target);
}

void TakeLists(Part& part, const Vector& input, idx_t count,
               bool may_be_constant, Ranges& ranges) {
  input.ToUnifiedFormat(part.format);
  const auto* const lists =
    UnifiedVectorFormat::GetData<list_entry_t>(part.format);
  const auto& validity = part.format.validity;
  const auto* const rows = part.format.sel->data();
  idx_t total = 0;
  if (may_be_constant && input.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      validity.RowIsValid(0) && lists->length <= kShortConstant) {
    part.taken.ranges = lists;
    part.taken.is_constant = true;
    total = count * lists->length;
  } else if (!rows && validity.CheckAllValid(count)) {
    part.taken.ranges = lists;
    for (idx_t row = 0; row < count; ++row) {
      total += lists[row].length;
    }
  } else {
    auto* const picked = irs::RoomFor(ranges, count);
    part.taken.ranges = picked;
    const auto* const words = validity.GetData();
    for (idx_t row = 0; row < count; ++row) {
      const idx_t list = rows ? rows[row] : row;
      const bool is_null =
        words && !(words[list / kBits] >> (list % kBits) & 1);
      picked[row] = is_null ? list_entry_t{0, 0} : lists[list];
      total += picked[row].length;
    }
  }
  part.taken.total = total;
  if (total != 0) {
    part.Borrow(ListVector::GetChild(input), ListVector::GetListSize(input),
                false);
  }
}

void TakeValues(Part& part, const Vector& input, idx_t count,
                ListConcatRole role, bool as_ranges, Ranges& ranges) {
  const auto type = input.GetVectorType();
  const bool takes_all = role == ListConcatRole::Value && !as_ranges;
  part.taken.total = count;
  if (type == VectorType::CONSTANT_VECTOR) {
    input.ToUnifiedFormat(part.format);
    part.taken.rows = part.format.sel->data();
    part.Borrow(input, 1, true);
  } else if (takes_all && type == VectorType::DICTIONARY_VECTOR &&
             !input.GetType().IsNested()) {
    input.ToUnifiedFormat(part.format);
    part.taken.rows = part.format.sel->data();
    part.Borrow(DictionaryVector::Child(input), 0, false);
  } else {
    part.Borrow(input, count, false);
  }
  if (takes_all) {
    return;
  }
  const auto& elements = part.Elements();
  const auto& validity = elements.Buffer().GetValidityMask();
  const auto* const lists =
    elements.GetType().InternalType() == PhysicalType::LIST
      ? FlatVector::GetData<list_entry_t>(elements)
      : nullptr;
  auto* const picked = irs::RoomFor(ranges, count);
  const auto taken = part.taken;
  idx_t total = 0;
  for (idx_t row = 0; row < count; ++row) {
    const auto value = taken.RangeOf(row).offset;
    const bool is_taken =
      role == ListConcatRole::Value ||
      (validity.RowIsValid(value) && (!lists || lists[value].length != 0));
    picked[row] = {value, is_taken ? 1U : 0U};
    total += picked[row].length;
  }
  if (as_ranges || total != count) {
    part.taken.ranges = picked;
    part.taken.total = total;
  }
}

void SetNullRows(const DataChunk& args, Vector& result) {
  auto& validity = FlatVector::ValidityMutable(result);
  validity.EnsureWritable();
  auto* const words = validity.GetData();
  const auto size = ValidityMask::EntryCount(args.size());
  std::fill_n(words, size, uint64_t{0});
  for (const auto& input : args.data) {
    if (input.GetVectorType() == VectorType::FLAT_VECTOR) {
      const auto* const valid = FlatVector::Validity(input).GetData();
      for (idx_t i = 0; i < size; ++i) {
        words[i] |= valid[i];
      }
      continue;
    }
    const auto valid = input.Validity();
    for (idx_t row = 0; row < args.size(); ++row) {
      words[row / kBits] |= uint64_t{valid.IsValid(row)} << (row % kBits);
    }
  }
}

}  // namespace

std::unique_ptr<FunctionLocalState> ListConcat::InitLocalState(idx_t parts) {
  return std::make_unique<ListConcatState>(parts);
}

void ListConcat::Execute(DataChunk& args, std::span<const ListConcatRole> roles,
                         bool null_if_all_null, FunctionLocalState& state,
                         Vector& result) {
  const auto count = args.size();
  FlatVector::SetSize(result, count_t(count));
  if (null_if_all_null &&
      !absl::c_linear_search(roles, ListConcatRole::Value) &&
      absl::c_all_of(args.data, [](const Vector& input) {
        return input.Validity().CanHaveNull();
      })) {
    SetNullRows(args, result);
  }

  auto& ranges = downCast<ListConcatState>(state).ranges;
  Parts parts(roles.size());
  const bool is_pair = parts.size() == 2;
  const bool joins_lists = is_pair && roles[0] == roles[1];
  idx_t total = 0;
  for (idx_t i = 0; i < parts.size(); ++i) {
    if (roles[i] == ListConcatRole::List) {
      TakeLists(parts[i], args.data[i], count,
                joins_lists && !parts[0].taken.is_constant, ranges[i]);
    } else {
      TakeValues(parts[i], args.data[i], count, roles[i], !is_pair, ranges[i]);
    }
    total += parts[i].taken.total;
  }

  auto& target = ListVector::GetChildMutable(result);
  const auto begin = ListVector::GetListSize(result);
  ListVector::Reserve(result, begin + total + kBlockSize);
  auto* const lists = FlatVector::GetDataMutable<list_entry_t>(result);
  CopyElements(absl::MakeSpan(parts), count, begin, lists, target);
  ListVector::SetListSize(result, begin + total);
}

}  // namespace duckdb
