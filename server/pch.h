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

#include <iresearch/catalog/catalog_entry/role_entry.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/storage/storage_extension.hpp>
#include <iresearch/utils/static_strings.hpp>

#include "catalog/entry/replication_lsn.h"
#include "catalog/snapshot.h"
#include "search/store.h"
