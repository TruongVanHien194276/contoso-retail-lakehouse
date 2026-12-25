-- Bảng vận hành mô phỏng, tách khỏi số bán lịch sử
CREATE TABLE IF NOT EXISTS public.store_delivery_policy (
    store_id BIGINT PRIMARY KEY,
    sla_days INTEGER NOT NULL CHECK (sla_days BETWEEN 0 AND 14),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE public.store_delivery_policy REPLICA IDENTITY FULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'contoso_cdc') THEN
        CREATE ROLE contoso_cdc WITH LOGIN REPLICATION
            PASSWORD 'contoso_cdc_local_demo';
    END IF;

    IF NOT EXISTS (
        SELECT FROM pg_publication WHERE pubname = 'contoso_policy_pub'
    ) THEN
        CREATE PUBLICATION contoso_policy_pub
            FOR TABLE public.store_delivery_policy;
    END IF;
END $$;

GRANT CONNECT ON DATABASE contoso_ops TO contoso_cdc;
GRANT USAGE ON SCHEMA public TO contoso_cdc;
GRANT SELECT ON public.store_delivery_policy TO contoso_cdc;

INSERT INTO public.store_delivery_policy (store_id, sla_days)
VALUES (10, 2), (20, 3), (999999, 4)
ON CONFLICT (store_id) DO UPDATE
SET sla_days = excluded.sla_days, updated_at = now();

DELETE FROM public.store_delivery_policy WHERE store_id = 30;
