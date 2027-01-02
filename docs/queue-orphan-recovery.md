# Recovering a busy queue lane after a timeout

A timeout alone does not prove that an executor stopped. When the center sees
the original busy turn at the deadline, it keeps the owner and journals a
conditional stop. A regular busy session still rejects a new interactive
side order. Scheduled side orders retain normal queue and deduplication rules.

## Activity after one hour

At one hour the center checks the same snapshot used for `/v1/fleet` on
each scheduling pass and before admitting a side order or a first orphan
stop. A fresh busy observation for the same item and turn keeps it running
when the last event is at most 15 minutes old. The original start and
receipt identity stay fixed. A legacy executor that omits the attempt can
show activity but cannot authorize a stop. A conflicting attempt, a future
event or a stale snapshot cannot renew the turn.

Two optional `[queue_center]` settings accept Go durations:

- `idle_silence_threshold = "15m"` must be positive. Before one hour the
  existing stall warning and automatic stop policies still apply. While
  extended, a turn does not start a competing stall warning or stop.
- `hard_turn_timeout = "4h"` caps extensions from the original start.
  Set it to `"1h"` to disable extensions. Shorter limits are rejected.

A fresh idle snapshot with the turn gone still means `lost-finish`.
While waiting for the first poll or within the existing disconnect grace
period, the center defers the one-hour decision up to the hard limit.
Silence beyond the threshold or reaching the cap ends eligibility for
renewal. For a verified busy owner the center records `timed_out` and
a conditional stop together. The cap does not authorize an unconditional
kill or release. A pending stop keeps its original authorization and
retry rules even if new events arrive. Explicit cancellation remains
possible. The one-hour restrictions on takeover, injection and offline
reassignment stay in effect during extensions.

## Identity and confirmation

Compare the original instance, project, session key and item with the current
executor snapshot. The attempt and turn ID must both match. The snapshot must
be reachable and at most 15 seconds old, measured from the start of the poll.
Finished turns awaiting acknowledgement, halted groups and incomplete
observations cannot authorize a stop. Workers publish snapshots independently.

For a detached turn, an operator can submit the following request to the
center using the exact values from the verified snapshot. A legacy cancelled
record missing both identifiers requires this explicit request.

```http
POST /v1/queue/items/{id}/orphan-stop
Content-Type: application/json

{"attempt":"<attempt>","turn_id":"<turn_id>","last_event_at":"<RFC3339Nano>","takeover":false}
```

A conflict returns 409. A 202 acknowledges a durable request. The lane stays
reserved until a matching terminal report or a fresh observation requested
after the intent confirms that the original turn is gone. A matched stop waits for backend close and
turn return before reporting its result, even after the ordinary stop
warning timeout. On disconnect, wait
for confirmation. Never replace the request with an unconditional takeover.

Retries and replay use the original activity timestamp. A later event,
including accepted mid-turn input, invalidates that authorization. A new
explicit request can supply the updated timestamp. Automatic recovery requires
another full quiet interval (the configured stop_after, default 30 minutes)
before a separate decision is journaled. The next pass rechecks the decision.
The executor checks again under its interaction lock and closes only the
matched backend. A busy interaction lock declines this attempt without
waiting for a backend injection under the engine-wide lock. The existing
session_busy conflict lets an ordinary stall retry on a later scheduler
pass. A successful context reminder also advances the event timestamp. A pending
automatic stop cannot redispatch the item after the hard deadline, even
when its failure report arrives before a new stop intent.
A successful late report for an exact detached timeout under
recovery uses the existing late receipt path. Cancellation stays terminal.
An acknowledged failure retires the turn ID. Operators can still reassign
that order if its original peer is later retired. For old journals which
kept both IDs, the offline check uses the recorded transition to queued,
so a later dependency notice does not overwrite the original outcome.
A newer poll that saw the turn disappear remains evidence of exit even
after retirement and replay. The journal records this separately from
the receipt IDs, so a different turn cannot settle a pending restart.
Replacing the prompt or executor of a detached or restart-pending order
retires the old IDs. At the deadline, a disconnect alone cannot authorize
a manual assignment change or automatic failover. Before the deadline
the existing disconnect grace period and fallback policy still apply.
After a disconnect, a detached turn without a stop can also be released by
an explicit failure matching both IDs and the original executor start time.
This leaves the order queued without another wake or automatic restart.
A missing timestamp or an empty success response cannot authorize this.

## Upgrade and rollback

Upgrade executors first. Old centers ignore the additional session fields.
An old executor does not provide enough evidence to start recovery. Verify
all eligible executors before enabling the new center and its local executor.
Before rollback, pause new dispatches, drain pending stops and reports, save
the journal and item snapshots together, then roll back the center before
the remote executors. An older center cannot enforce a pending orphan intent.
