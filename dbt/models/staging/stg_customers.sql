-- email and phone arrive already hashed (Debezium column masking); names stay out of gold
select customer_id, email as email_hash, phone as phone_hash, segment, phone_verified, birth_year, signup_at
from {{ current('customers') }}
where _is_deleted = 0
