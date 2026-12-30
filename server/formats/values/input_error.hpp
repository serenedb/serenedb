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

#include <exception>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/sql_exception.hpp"

namespace irs::pg {

struct InputFailure;

std::exception_ptr SqlError(int code, std::string_view message);

std::exception_ptr InvalidUtf8Error(std::string_view field);

std::string TypeName(duckdb::ClientContext& context,
                     const duckdb::LogicalType& type);

template<typename Decode>
bool TryDecodeInput(Decode&& decode, std::exception_ptr* error) {
  try {
    return decode();
  } catch (const duckdb::ConversionException&) {
  } catch (const duckdb::InvalidInputException&) {
  } catch (const duckdb::OutOfRangeException&) {
  } catch (const irs::SqlException&) {
    if (error) {
      *error = std::current_exception();
    }
  }
  return false;
}

std::exception_ptr InputError(duckdb::ClientContext& context,
                              const duckdb::LogicalType& type,
                              std::string_view value,
                              const InputFailure& failure);

[[noreturn]] void ThrowInContext(const std::exception_ptr& error,
                                 std::string context);

}  // namespace irs::pg
