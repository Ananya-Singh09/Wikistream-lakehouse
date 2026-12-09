-- Hourly activity per wiki, rolled up from the 5-minute stream windows.
select
    date_trunc('hour', window_start)                          as hour_start,
    wiki,
    cast(sum(events) as bigint)                               as events,
    cast(sum(edits) as bigint)                                as edits,
    cast(sum(new_pages) as bigint)                            as new_pages,
    cast(sum(bot_events) as bigint)                           as bot_events,
    round(sum(bot_events) * 1.0 / nullif(sum(events), 0), 4)  as bot_share,
    cast(sum(bytes_changed) as bigint)                        as bytes_changed,
    -- distinct counts can't be summed across windows, so report the busiest 5 minutes
    max(unique_editors)                                       as peak_5min_editors
from {{ ref('stg_edits_5min') }}
group by 1, 2
