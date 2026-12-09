-- Warn (don't fail) if the newest stream window is more than 2 hours old:
-- the producer or the streaming job has probably stopped.
{{ config(severity = 'warn') }}

select max(window_end) as newest_window
from {{ ref('stg_edits_5min') }}
having max(window_end) < cast(now() as timestamp) - interval 2 hour
