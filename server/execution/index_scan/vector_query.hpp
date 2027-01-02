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

#include <optional>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace sdb::connector {

class VectorQueryInput {
 public:
  explicit VectorQueryInput(const duckdb::Vector& input) {
    const auto* arrays = &input;
    if (input.GetType().id() == duckdb::LogicalTypeId::LIST) {
      input.ToUnifiedFormat(_lists);
      _entries = _lists.GetData<duckdb::list_entry_t>();
      arrays = &duckdb::ListVector::GetChild(input);
    }
    _dims = duckdb::ArrayType::GetSize(arrays->GetType());
    arrays->ToUnifiedFormat(_arrays);
    duckdb::ArrayVector::GetChild(*arrays).ToUnifiedFormat(_values);
    _data = _values.GetData<float>();
  }

  std::optional<duckdb::list_entry_t> Row(duckdb::idx_t row) const {
    if (_entries) {
      const auto i = _lists.sel->get_index(row);
      if (!_lists.validity.RowIsValid(i)) {
        return std::nullopt;
      }
      return _entries[i];
    }
    if (!_arrays.validity.RowIsValid(_arrays.sel->get_index(row))) {
      return std::nullopt;
    }
    return duckdb::list_entry_t{row, 1};
  }

  template<typename Allocator>
  void Append(duckdb::list_entry_t row,
              std::vector<float, Allocator>& out) const {
    const auto end = row.offset + row.length;
    if (!_arrays.sel->IsSet() && !_values.sel->IsSet()) {
      if (!_arrays.validity.CheckAllValid(end, row.offset) ||
          !_values.validity.CheckAllValid(end * _dims, row.offset * _dims)) {
        ThrowNull();
      }
      out.insert(out.end(), _data + row.offset * _dims, _data + end * _dims);
      return;
    }
    for (auto i = row.offset; i < end; ++i) {
      const auto array = _arrays.sel->get_index(i);
      if (!_arrays.validity.RowIsValid(array)) {
        ThrowNull();
      }
      const auto first = array * _dims;
      if (!_values.sel->IsSet()) {
        if (!_values.validity.CheckAllValid(first + _dims, first)) {
          ThrowNull();
        }
        out.insert(out.end(), _data + first, _data + first + _dims);
        continue;
      }
      for (auto j = first; j < first + _dims; ++j) {
        const auto value = _values.sel->get_index(j);
        if (!_values.validity.RowIsValid(value)) {
          ThrowNull();
        }
        out.push_back(_data[value]);
      }
    }
  }

 private:
  [[noreturn]] static IRS_NO_INLINE void ThrowNull() {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the query vector of a vector search holds NULL"));
  }

  duckdb::UnifiedVectorFormat _lists;
  duckdb::UnifiedVectorFormat _arrays;
  duckdb::UnifiedVectorFormat _values;
  const duckdb::list_entry_t* _entries = nullptr;
  const float* _data;
  duckdb::idx_t _dims;
};

}  // namespace sdb::connector
