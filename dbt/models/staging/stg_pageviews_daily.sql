-- Batch gold: pageviews per article per day (desktop + mobile).
select
    cast(view_date as date)        as view_date,
    lang,
    page_title,
    cast(desktop_views as bigint)  as desktop_views,
    cast(mobile_views as bigint)   as mobile_views,
    cast(views as bigint)          as views
from {{ lake_table('gold/pageviews_daily') }}
