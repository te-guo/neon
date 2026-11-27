#ifndef NEON_DM_PVT_H
#define NEON_DM_PVT_H
#include "disaggregated_memory_page.h"
#include "storage/buf.h"
#include "access/xlogdefs.h"
#include "access/xlogreader.h"

#define DM_PVT_DEFAULT_SLOTS (1 << 20)
extern int dm_pvt_slots;
extern char *dm_pvt_directory;
extern int dm_pvt_checkpoint_interval;

extern bool DMGetPageHistory(const DMPageKey *key, XLogRecPtr base, XLogRecPtr target,
                             XLogRecPtr **starts, int *count);
extern bool DMReplayPage(Buffer buffer, const XLogRecPtr *starts, int count, XLogRecPtr target);
extern void DMPVTGarbageCollect(XLogRecPtr cutoff);
extern XLogRecPtr LocalGCHorizon(int min_age_ms);
extern XLogRecPtr DMPVTRecoveryStart(void);
extern void DMPVTRecoveryComplete(void);
extern void RebuildPVTFromWALRecord(XLogReaderState *record);
extern bool DMPVTCheckpoint(XLogRecPtr end);
extern void DMPVTRecover(void);
#endif
