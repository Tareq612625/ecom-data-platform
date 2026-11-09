select campaign_id, name as campaign_name, campaign_type, discount_pct, starts_at, ends_at
from {{ current('campaigns') }}
where _is_deleted = 0
