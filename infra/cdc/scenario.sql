BEGIN;

INSERT INTO public.store_delivery_policy (store_id, sla_days)
VALUES (30, 5)
ON CONFLICT (store_id) DO UPDATE
SET sla_days = excluded.sla_days, updated_at = now();

UPDATE public.store_delivery_policy
SET sla_days = 1, updated_at = now()
WHERE store_id = 10;

DELETE FROM public.store_delivery_policy WHERE store_id = 20;

-- Thêm cột nullable để thử thay đổi lược đồ từ nguồn đến Iceberg
ALTER TABLE public.store_delivery_policy
ADD COLUMN IF NOT EXISTS sla_note TEXT;

UPDATE public.store_delivery_policy
SET sla_note = 'Ưu tiên xử lý', updated_at = now()
WHERE store_id = 10;

COMMIT;
