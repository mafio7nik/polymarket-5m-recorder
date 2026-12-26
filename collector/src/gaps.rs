//! Gap record emission into the raw "gaps" stream.

use crate::model::{now_ms, GapRecord};
use crate::rawlog::{raw_line, RawWriter};
use tracing::warn;

/// Emit a gap record as a raw line (stream "gaps", kind "gap").
pub async fn emit_gap(writer: &RawWriter, conn_id: u32, mut gap: GapRecord) {
    if gap.end_ts_ms == 0 {
        gap.end_ts_ms = now_ms();
    }
    if gap.start_ts_ms == 0 {
        gap.start_ts_ms = gap.end_ts_ms;
    }
    gap.duration_ms = (gap.end_ts_ms - gap.start_ts_ms).max(0);
    let raw = match serde_json::to_string(&gap) {
        Ok(s) => s,
        Err(e) => {
            warn!(error = %e, "failed to serialize gap record");
            return;
        }
    };
    if let Err(e) = writer.send(raw_line("gaps", conn_id, 0, "gap", raw)).await {
        warn!(error = %e, "failed to write gap record");
    }
}
