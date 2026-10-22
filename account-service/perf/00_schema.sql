CREATE TABLE IF NOT EXISTS public.accounts
(
    id          UUID PRIMARY KEY NOT NULL,
    owner_id    UUID NOT NULL,
    iban        VARCHAR(34) NOT NULL UNIQUE,
    currency    VARCHAR(3) NOT NULL,
    name        VARCHAR(100) NOT NULL,
    balance     NUMERIC(19, 4) NOT NULL DEFAULT 0
    CHECK (balance >= 0),
    daily_limit NUMERIC(19, 2),
    status      VARCHAR(10) NOT NULL,
    created_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at  TIMESTAMP WITH TIME ZONE NOT NULL,
                              version     BIGINT NOT NULL DEFAULT 0
                              );

ALTER TABLE public.accounts OWNER TO postgres;

CREATE INDEX IF NOT EXISTS idx_accounts_owner_id
    ON public.accounts (owner_id);

CREATE INDEX IF NOT EXISTS idx_accounts_status
    ON public.accounts (status);