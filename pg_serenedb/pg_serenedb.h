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

#include "postgres.h"

#include "fmgr.h"
#include "foreign/foreign.h"
#include "lib/stringinfo.h"
#include "libpq-fe.h"
#include "utils/timestamp.h"

#define NAME "serenedb"
#define FOLLOW_DDL "pg_serenedb_follow_ddl"

extern bool IsCopied(Oid relid, char relkind);
extern const char* OptionOf(List* options, const char* name);
extern bool AddOption(StringInfo info, const char* name, const char* value);
extern void Pause(long milliseconds);
extern bool FinishConnecting(PGconn* pg, TimestampTz deadline);
extern PGresult* Receive(PGconn* pg);

extern bool IsLocal(const ForeignServer* server);
extern char* LocalName(const ForeignServer* server);
extern const ForeignServer* CreatedLocal(FunctionCallInfo fcinfo);
extern void InitLocal(void);
extern void StartLocal(void);
