-- Exactly one row per wiki per window. A duplicate would mean the stream wrote a window
-- twice (broken checkpoint) or the reconcile job appended instead of replacing.
select window_start, wiki, count(*) as n
from {{ ref('stg_edits_5min') }}
group by window_start, wiki
having count(*) > 1
