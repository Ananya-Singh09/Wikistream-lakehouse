-- Stream gold: activity per wiki per 5-minute window.
select
    cast(window_start as timestamp) as window_start,
    cast(window_end as timestamp)   as window_end,
    cast(window_start as date)      as window_date,
    wiki,
    cast(events as bigint)          as events,
    cast(edits as bigint)           as edits,
    cast(new_pages as bigint)       as new_pages,
    cast(bot_events as bigint)      as bot_events,
    cast(unique_editors as bigint)  as unique_editors,
    cast(bytes_changed as bigint)   as bytes_changed
from {{ lake_table('gold/edits_5min') }}
