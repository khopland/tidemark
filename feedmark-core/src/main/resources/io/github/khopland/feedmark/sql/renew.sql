UPDATE feedmark.feed p
SET leased_until = :now + interval '1 microsecond' * :lease_us::bigint
WHERE p.id = ANY(:ids::bigint[]) AND p.lease_id = ANY(:leases::uuid[])
RETURNING p.lease_id
