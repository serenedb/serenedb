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

#include "server/execution/join/runs.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/prefetch.h>

#include <atomic>
#include <cstring>

#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/flat.hpp"

namespace irs {
namespace {

constexpr size_t kWordBits = 64;

template<size_t Width>
struct ValueOf;

template<>
struct ValueOf<1> {
  using Type = uint8_t;
};

template<>
struct ValueOf<2> {
  using Type = uint16_t;
};

template<>
struct ValueOf<4> {
  using Type = uint32_t;
};

template<>
struct ValueOf<8> {
  using Type = uint64_t;
};

template<>
struct ValueOf<16> {
  using Type = duckdb::uhugeint_t;
};

struct WidthAxis
  : Axis<size_t{8}, size_t{4}, size_t{16}, size_t{2}, size_t{1}> {
  static constexpr size_t Of(size_t width) noexcept { return width; }

  template<size_t Width, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    return std::forward<F>(f)
      .template operator()<typename ValueOf<Width>::Type>();
  }
};

size_t WidthOf(const duckdb::TupleDataLayout& layout, size_t column) {
  return duckdb::GetTypeIdSize(layout.GetTypes()[column].InternalType());
}

size_t ValidityWords(const duckdb::TupleDataLayout& layout, size_t rows) {
  return layout.CanHaveNull() ? math::DivCeil64(rows, kWordBits) : 0;
}

}  // namespace

bool JoinRuns::CanStore(const duckdb::TupleDataLayout& layout,
                        std::span<const size_t> columns) {
  return absl::c_all_of(columns, [&](size_t column) {
    return !layout.GetTypes()[column].IsNested() &&
           absl::c_linear_search(WidthAxis::kKeys, WidthOf(layout, column));
  });
}

size_t JoinRuns::Bytes(const duckdb::TupleDataLayout& layout,
                       std::span<const size_t> columns, size_t rows) {
  const size_t validity = ValidityWords(layout, rows) * sizeof(uint64_t);
  return absl::c_accumulate(
    columns, size_t{0}, [&](size_t bytes, size_t column) {
      return bytes + rows * WidthOf(layout, column) + validity;
    });
}

JoinRuns::JoinRuns(duckdb::Allocator& allocator,
                   const duckdb::TupleDataLayout& layout,
                   std::span<const size_t> columns, size_t rows) {
  _columns.reserve(columns.size());
  const size_t validity = ValidityWords(layout, rows) * sizeof(uint64_t);
  for (const size_t index : columns) {
    const size_t width = WidthOf(layout, index);
    auto& column = _columns.emplace_back(Column{
      .index = index,
      .offset = layout.GetOffsets()[index],
      .width = width,
      .values = allocator.Allocate(rows * width),
    });
    if (validity != 0) {
      column.validity = allocator.Allocate(validity);
      std::memset(column.validity.get(), 0xFF, validity);
    }
  }
}

void JoinRuns::Store(std::span<const duckdb::data_ptr_t> rows,
                     const uint32_t* positions) {
  for (auto& column : _columns) {
    Resolve<WidthAxis>(column.width, [&]<typename T> {
      auto* const values = reinterpret_cast<T*>(column.values.get());
      const size_t offset = column.offset;
      for (size_t i = 0; i < rows.size(); ++i) {
        values[positions[i]] = duckdb::Load<T>(rows[i] + offset);
      }
    });
    if (!column.validity.get()) {
      continue;
    }
    const size_t byte = column.index / 8;
    const auto bit = static_cast<uint8_t>(1 << (column.index % 8));
    uint8_t common = bit;
    for (const auto* row : rows) {
      common &= row[byte];
    }
    if (common != 0 || rows.empty()) {
      continue;
    }
    auto* const words = reinterpret_cast<uint64_t*>(column.validity.get());
    for (size_t i = 0; i < rows.size(); ++i) {
      if ((rows[i][byte] & bit) == 0) {
        std::atomic_ref{words[positions[i] / kWordBits]}.fetch_and(
          ~(uint64_t{1} << (positions[i] % kWordBits)),
          std::memory_order_relaxed);
      }
    }
    std::atomic_ref{column.has_null}.store(true, std::memory_order_relaxed);
  }
}

void JoinRuns::Load(std::span<const uint32_t> positions,
                    std::span<duckdb::Vector> result) const {
  SDB_ASSERT(result.size() == _columns.size());
  for (size_t i = 0; i < _columns.size(); ++i) {
    const auto& column = _columns[i];
    auto& vector = result[i];
    if (vector.GetVectorType() != duckdb::VectorType::FLAT_VECTOR) {
      vector.Initialize();
    }
    Resolve<WidthAxis>(column.width, [&]<typename T> {
      const auto* IRS_RESTRICT values =
        reinterpret_cast<const T*>(column.values.get());
      auto* IRS_RESTRICT target =
        reinterpret_cast<T*>(duckdb::FlatVector::GetDataMutable(vector));
      for (size_t row = 0; row < positions.size(); ++row) {
        target[row] = values[positions[row]];
      }
    });
    if (column.has_null) {
      const auto* words =
        reinterpret_cast<const uint64_t*>(column.validity.get());
      auto& validity = duckdb::FlatVector::ValidityMutable(vector);
      for (size_t row = 0; row < positions.size(); ++row) {
        const uint32_t position = positions[row];
        if (((words[position / kWordBits] >> (position % kWordBits)) & 1) ==
            0) {
          validity.SetInvalid(row);
        }
      }
    }
    duckdb::FlatVector::SetSize(vector, duckdb::count_t(positions.size()));
  }
}

void JoinRuns::Expect(uint32_t position) const {
  for (const auto& column : _columns) {
    absl::PrefetchToLocalCache(column.values.get() + position * column.width);
  }
}

}  // namespace irs
