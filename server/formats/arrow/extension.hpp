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

#include <string>
#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "server/session/client_properties.hpp"

namespace duckdb {

//! A type that Arrow has no format for. Its values have the format of another
//! type, and the metadata of the field names the type.
struct ArrowExtension {
  LogicalTypeId type;
  std::string_view name;
  //! The only format that the values can have, empty where every format of
  //! texts, of bytes or of a struct will do
  std::string_view format{};
  //! The name isn't one of Arrow, the metadata names us beside it
  bool ours = false;

  //! What a field of this type is written as, nullptr if Arrow has a format for
  //! it
  static const ArrowExtension* Of(const LogicalType& type,
                                  const ClientProperties& options);
  //! What the metadata of a field names, nullptr for nothing and for extensions
  //! that we don't know. `details` is what the metadata says besides the name.
  static const ArrowExtension* Read(const char* metadata,
                                    std::string_view& details);

  //! The metadata of a field of this type
  std::string Metadata(const LogicalType& type) const;
};

}  // namespace duckdb
