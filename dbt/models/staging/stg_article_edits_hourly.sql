-- Stream gold: edits per Wikipedia article per hour.
select
    cast(hour_start as timestamp)      as hour_start,
    wiki,
    project_code,
    title_key,
    replace(title_key, '_', ' ')       as title,
    cast(edits as bigint)              as edits,
    cast(editors as bigint)            as editors,
    cast(bot_edits as bigint)          as bot_edits,
    cast(edits - bot_edits as bigint)  as human_edits
from {{ lake_table('gold/article_edits_hourly') }}
