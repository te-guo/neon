/* Replay in the calling backend on the pinned, unpublished input buffer. */
#include "postgres.h"
#include "access/dm_page_redo.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xloginsert.h"
#include "access/xlogutils.h"
#include "catalog/pg_control.h"
#include "miscadmin.h"
#include "utils/memutils.h"
#include "dm_pvt.h"

typedef struct DMWALReadState {
    XLogRecPtr target;
    XLogRecPtr flushed;
    bool standby;
    volatile bool reading_segment;
} DMWALReadState;

/* Use PostgreSQL's local WAL reader for both roles. Flush primary WAL on demand.
 * A missing or recycled segment leaves reconstruction to storage. */
static int ReadWALPage(XLogReaderState *xlogreader, XLogRecPtr targetPagePtr, int reqLen,
                       XLogRecPtr targetRecPtr, char *readBuf) {
    DMWALReadState *wal = xlogreader->private_data;
    int len;

    if (targetPagePtr >= wal->target || wal->target - targetPagePtr < reqLen) return -1;
    if (!wal->standby && wal->flushed < targetPagePtr + reqLen) {
        XLogFlush(targetPagePtr + reqLen);
        wal->flushed = GetFlushRecPtr();
    }
    /* PG selects the WAL timeline and the flushed/replayed read boundary. */
    wal->reading_segment = true;
    len = read_local_xlog_page(xlogreader, targetPagePtr, reqLen, targetRecPtr, readBuf);
    wal->reading_segment = false;
    if (len < 0) return -1;
    return Min((XLogRecPtr) len, wal->target - targetPagePtr);
}

static bool ReplayRecord(XLogReaderState *r, BufferTag *tag, Buffer buf) {
    XLogRedoAction action;
    switch (XLogRecGetRmid(r)) {
        case RM_XLOG_ID:
            if ((XLogRecGetInfo(r) & ~XLR_INFO_MASK) != XLOG_FPI &&
                (XLogRecGetInfo(r) & ~XLR_INFO_MASK) != XLOG_FPI_FOR_HINT)
                return false;
            for (int id = 0; id <= r->max_block_id; id++) {
                BufferTag ref;
                if (!XLogRecHasBlockRef(r, id)) continue;
                ref = DMRecordTag(r, id);
                if (BUFFERTAGS_EQUAL(ref, *tag))
                    return DMReadRedoBlock(r, id, &buf) == BLK_RESTORED;
            }
            return false;
        case RM_HEAP_ID:    action = dm_heap_idx_redo(r, tag, &buf); break;
        case RM_HEAP2_ID:   action = dm_heap2_idx_redo(r, tag, &buf); break;
        case RM_BTREE_ID:   action = dm_btree_redo(r, tag, &buf); break;
        case RM_HASH_ID:    action = dm_hash_idx_redo(r, tag, &buf); break;
        case RM_GIN_ID:     action = dm_gin_idx_redo(r, tag, &buf); break;
        case RM_GIST_ID:    action = dm_gist_idx_redo(r, tag, &buf); break;
        case RM_SEQ_ID:     action = dm_seq_idx_redo(r, tag, &buf); break;
        case RM_SPGIST_ID:  action = dm_spg_idx_redo(r, tag, &buf); break;
        case RM_BRIN_ID:    action = dm_brin_idx_redo(r, tag, &buf); break;
        case RM_GENERIC_ID: action = dm_generic_idx_redo(r, tag, &buf); break;
        default: return false;
    }
    return action == BLK_NEEDS_REDO || action == BLK_RESTORED;
}

bool DMReplayPage(Buffer buf, const XLogRecPtr *starts, int count, XLogRecPtr target) {
    BufferTag tag = GetBufferDescriptor(buf - 1)->tag;
    MemoryContext parent = CurrentMemoryContext;
    MemoryContext work, record_work;
    DMWALReadState wal = {0};
    XLogReaderState *reader;
    uint32 saved_holdoff, saved_cancel_holdoff;
    volatile bool ok = true;

    if (CritSectionCount || InRecovery) return false;
    wal.target = target;
    wal.standby = RecoveryInProgress();
    if (!wal.standby) wal.flushed = GetFlushRecPtr();
    work = AllocSetContextCreate(parent, "DM single-page redo", ALLOCSET_DEFAULT_SIZES);
    MemoryContextSwitchTo(work);
    record_work = AllocSetContextCreate(work, "DM record redo", ALLOCSET_SMALL_SIZES);
    reader = XLogReaderAllocate(wal_segment_size, NULL,
                                XL_ROUTINE(.page_read = ReadWALPage, .segment_open = wal_segment_open,
                                           .segment_close = wal_segment_close), &wal);
    if (!reader) {
        MemoryContextSwitchTo(parent);
        MemoryContextDelete(work);
        return false;
    }
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    saved_holdoff = InterruptHoldoffCount;
    saved_cancel_holdoff = QueryCancelHoldoffCount;
    PG_TRY();
    {
        for (int i = 0; i < count; i++) {
            char *error;
            XLogBeginRead(reader, starts[i]);
            if (!XLogReadRecord(reader, &error) || reader->ReadRecPtr != starts[i] ||
                reader->EndRecPtr > target) {
                ok = false;
                break;
            }
            MemoryContextSwitchTo(record_work);
            ok = ReplayRecord(reader, &tag, buf) && PageGetLSN(BufferGetPage(buf)) == reader->EndRecPtr;
            MemoryContextSwitchTo(work);
            MemoryContextReset(record_work);
            if (!ok) break;
        }
        if (ok) PageSetChecksumInplace(BufferGetPage(buf), tag.blockNum);
    }
    PG_CATCH();
    {
        MemoryContextSwitchTo(parent);
        if (wal.reading_segment && geterrcode() == ERRCODE_UNDEFINED_FILE) {
            /* A recycled WAL segment uses storage fallback. ERROR resets the
             * holdoff counts, so restore them before continuing this I/O. */
            InterruptHoldoffCount = saved_holdoff;
            QueryCancelHoldoffCount = saved_cancel_holdoff;
            FlushErrorState();
            ok = false;
        } else {
            XLogReaderFree(reader);
            MemoryContextDelete(work);
            PG_RE_THROW();
        }
    }
    PG_END_TRY();
    LockBuffer(buf, BUFFER_LOCK_UNLOCK);
    MemoryContextSwitchTo(parent);
    XLogReaderFree(reader);
    MemoryContextDelete(work);
    return ok;
}
