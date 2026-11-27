#ifndef NEON_DM_CLIENT_H
#define NEON_DM_CLIENT_H

#include "postgres.h"
#include "utils/relcache.h"
#include "neon_pgversioncompat.h"
#include "pagestore_client.h"

extern void InitDMClientGUCs(void);
extern void RegisterDMSyncWorker(void);
extern PGDLLEXPORT void MemPoolSyncMain(Datum arg);
extern bool DMClientEnabled(void);
extern bool dm_centralized_rat;
extern bool RegisterDMPage(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno);
extern void UnregisterDMPage(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno);
extern void DMBufferReadStats(Relation reln, int hit, uint64 elapsed_us);
extern bool DMStorageReadComplete(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno, const void* buffer);
extern void DMRATShmemRequest(void);
extern void DMRATShmemInit(void);
extern void DMPVTShmemRequest(void);
extern void DMPVTShmemInit(void);
extern bool ReadPageFromDM(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno, neon_request_lsns lsns,
                           void* buffer, Buffer buf, bool exists_in_mempool, bool *replayed);
extern void FlushPageToDM(NRelFileInfo rinfo, ForkNumber forknum, BlockNumber blkno, const void* buffer);

#endif
