/* Rebuild the PVT tail without applying WAL to database pages. */
#include "postgres.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "miscadmin.h"
#include "replication/walreceiver.h"
#include "storage/latch.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"
#include "dm_pvt.h"
#include "neon.h"
#include "pagestore_client.h"
#include "neon_walreader.h"

typedef struct PVTWALReader {
    XLogRecPtr target;
    NeonWALReader *neon;
} PVTWALReader;

static int ReadRecoveryWAL(XLogReaderState *reader, XLogRecPtr targetPagePtr, int reqLen,
                           XLogRecPtr targetRecPtr, char *readBuf) {
    PVTWALReader *wal = reader->private_data;
    int count;
    TimestampTz started = GetCurrentTimestamp();
    if (targetPagePtr >= wal->target || wal->target - targetPagePtr < reqLen) return -1;
    count = Min(XLOG_BLCKSZ, wal->target - targetPagePtr);
    if (NeonWALReaderGetRemLsn(wal->neon) != targetPagePtr)
        NeonWALReaderResetRemote(wal->neon);
    for (;;) {
        NeonWALReadResult result = NeonWALRead(wal->neon, readBuf, targetPagePtr, count, 1);
        if (result == NEON_WALREAD_SUCCESS) {
            reader->seg.ws_tli = 1; /* Neon's physical WAL timeline */
            return count;
        }
        if (result == NEON_WALREAD_ERROR || TimestampDifferenceExceeds(started, GetCurrentTimestamp(), 30000))
            return -1;
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        WaitLatchOrSocket(MyLatch, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH | WL_TIMEOUT |
                          NeonWALReaderEvents(wal->neon), NeonWALReaderSocket(wal->neon),
                          1000L, PG_WAIT_EXTENSION);
    }
}

void DMPVTRecover(void) {
    XLogRecPtr recovery_lsn = DMPVTRecoveryStart(), target;
    bool standby;
    PVTWALReader wal = {0};
    XLogReaderState *reader;
    char *error = NULL;
    bool complete = false;
    if (!recovery_lsn) return;
    standby = RecoveryInProgress();
    target = standby ? GetXLogReplayRecPtr(NULL) : DMPVTInsertTarget();
    if (standby && target < recovery_lsn) {
        XLogWaitForReplayOf(recovery_lsn);
        target = GetXLogReplayRecPtr(NULL);
    }
    if (target < recovery_lsn) {
        elog(WARNING, "DM PVT checkpoint is ahead of compute WAL; using storage");
        return;
    }
    if (target == recovery_lsn) {
        DMPVTRecoveryComplete();
        return;
    }
    if (!standby) XLogFlush(target);
    wal.target = target;
    wal.neon = NeonWALReaderAllocate(wal_segment_size, pageserver_connstring[0] ? GetRedoStartLsn() : 0,
                                      "[DM PVT] ", 1);
    if (standby && PrimaryConnInfo && *PrimaryConnInfo)
        NeonWALReaderUseConnection(wal.neon, PrimaryConnInfo);
    /* The primary's WAL source appears after walproposer finishes election. */
    if (pageserver_connstring[0] && !standby) {
        while (!NeonWALReaderUpdateDonor(wal.neon)) {
            ResetLatch(MyLatch);
            CHECK_FOR_INTERRUPTS();
            WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000L, PG_WAIT_EXTENSION);
        }
    }
    reader = XLogReaderAllocate(wal_segment_size, NULL,
                               XL_ROUTINE(.page_read = ReadRecoveryWAL), &wal);
    if (!reader) elog(ERROR, "could not allocate DM PVT recovery reader");
    /* Skip the padding and header before the first record after the checkpoint. */
    {
        XLogRecPtr next = recovery_lsn;
        if (next % XLOG_BLCKSZ && XLOG_BLCKSZ - next % XLOG_BLCKSZ < SizeOfXLogRecord)
            next += XLOG_BLCKSZ - next % XLOG_BLCKSZ;
        if (next % XLOG_BLCKSZ == 0)
            next += next % wal_segment_size ? SizeOfXLogShortPHD : SizeOfXLogLongPHD;
        XLogBeginRead(reader, next);
    }
    while (reader->EndRecPtr < target) {
        CHECK_FOR_INTERRUPTS();
        if (!XLogReadRecord(reader, &error) || reader->EndRecPtr > target) break;
        RebuildPVTFromWALRecord(reader);
    }
    complete = reader->EndRecPtr == target && error == NULL;
    XLogReaderFree(reader);
    NeonWALReaderFree(wal.neon);
    if (complete) {
        DMPVTRecoveryComplete();
        elog(LOG, "DM PVT recovery complete through %X/%X", LSN_FORMAT_ARGS(target));
    } else {
        elog(WARNING, "DM PVT recovery needs WAL from %X/%X to %X/%X; restore WAL and restart compute to retry",
             LSN_FORMAT_ARGS(recovery_lsn), LSN_FORMAT_ARGS(target));
    }
}
