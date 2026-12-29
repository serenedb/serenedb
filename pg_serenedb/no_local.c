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

#include "pg_serenedb.h"

PGDLLEXPORT PG_FUNCTION_INFO_V1(pg_serenedb_start);

Datum pg_serenedb_start(PG_FUNCTION_ARGS) {
  if (CreatedLocal(fcinfo)) {
    ereport(ERROR, errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("this build of pg_serenedb can't start SereneDB"),
            errhint("Give the server the host of a running SereneDB."));
  }
  PG_RETURN_NULL();
}

void InitLocal(void) {}

void StartLocal(void) {}

void StartRepair(void) {}
