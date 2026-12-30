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

#include "access/xlogdefs.h"
#include "fmgr.h"
#include "foreign/foreign.h"
#include "lib/stringinfo.h"
#include "libpq-fe.h"
#include "utils/timestamp.h"

#define NAME "serenedb"
#define SYNC "pg_serenedb_sync"
#define READER "serenedb_dictionaries"

enum {
  kStartSeconds = 10,
  kRepairSeconds = 600,
};

extern const char* OptionOf(List* options, const char* name);
extern bool AddOption(StringInfo info, const char* name, const char* value);
extern void Pause(long milliseconds);
extern bool FinishConnecting(PGconn* pg, TimestampTz deadline);
extern PGresult* Receive(PGconn* pg);
extern struct Connection* Open(void);
extern const char* Run(struct Connection* connection, const char* sql,
                       char** value);
extern const char* RunOne(struct Connection* connection, const char* statement);
extern void Close(struct Connection* connection);
extern const char* WaitForSlot(const char* name, XLogRecPtr target,
                               bool starts);
extern void Sync(Oid renamed, bool repairs);
extern char* slot_name;
extern bool IsCopiedAsText(const char* publication);
extern bool AlwaysFits(Oid type);
extern bool Repair(void);
extern void ForgetCopies(void);
extern void RenewSlot(void);
extern bool NeedsSlot(void);
extern void InitSync(void);

extern bool IsLocal(const ForeignServer* server);
extern char* LocalName(const ForeignServer* server);
extern const ForeignServer* CreatedLocal(FunctionCallInfo fcinfo);
extern void InitLocal(void);
extern void StartLocal(void);
extern void StartRepair(void);
