# File map

| Path | Responsibility |
| --- | --- |
| `wb_fbs_sync/__main__.py` | CLI, environment configuration and process lifecycle |
| `wb_fbs_sync/snapshot.py` | Publication validation and stock planning |
| `wb_fbs_sync/sync.py` | Per-warehouse stock write, verification and reconciliation |
| `wb_fbs_sync/state.py` | SQLite state, pending intentions and the writer guard |
| `wb_fbs_sync/wb.py` | API origin checks, transport, error handling and pacing |
| `wb_fbs_sync/fulfillment.py` | Warehouse routing and gated multi-warehouse execution |
| `wb_fbs_sync/marking.py` | FBS order discovery, supply membership and marking |
| `wb_fbs_sync/fallback.py` | Stock outage policy |
| `wb_fbs_sync/status.py`, `wb_fbs_sync/status.html` | Local status page |
| `tests/` | CLI, perimeter and behavioral tests |
