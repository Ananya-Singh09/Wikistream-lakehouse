select 'edits_5min' as source, window_start as at_time
from {{ ref('stg_edits_5min') }}
where events < 0 or edits < 0 or bot_events < 0 or bot_events > events

union all

select 'pageviews_daily', cast(view_date as timestamp)
from {{ ref('stg_pageviews_daily') }}
where views < 0 or views <> desktop_views + mobile_views
