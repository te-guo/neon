/* SQL entry points used by the DM experiment scripts. */
#include "postgres.h"
#include "access/xlog.h"
#include "fmgr.h"
#include "utils/pg_lsn.h"
#include "disaggregated_memory_client.h"
#include "dm_pvt.h"

PG_FUNCTION_INFO_V1(neon_dm_pvt_checkpoint);
Datum neon_dm_pvt_checkpoint(PG_FUNCTION_ARGS) {
    XLogRecPtr end = RecoveryInProgress() ? GetXLogReplayRecPtr(NULL) : DMPVTInsertTarget();
    if (!RecoveryInProgress()) XLogFlush(end);
    PG_RETURN_BOOL(DMPVTCheckpoint(end));
}

PG_FUNCTION_INFO_V1(neon_dm_pvt_recovery_start);
Datum neon_dm_pvt_recovery_start(PG_FUNCTION_ARGS) {
    PG_RETURN_LSN(DMPVTRecoveryStart());
}
