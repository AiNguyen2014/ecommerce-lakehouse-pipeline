-- Gold v1 Supabase migration: deterministic TEXT(64) SHA-256 surrogate keys.
--
-- The existing Supabase data in the catalog tables may be replaced (agreed
-- 2026-11-13). This script drops the nine WebUI catalog tables, recreates
-- them with explicit TEXT(64) PK/FKs, and rebuilds indexes/view.
--
-- product_embeddings, recommendations, and webui_events are deliberately NOT
-- dropped. Their FK types are migrated to TEXT so they can later reference
-- Gold products/listings; they remain empty until AI/WebUI write them.
--
-- Run ONLY after taking a database dump or explicitly accepting data loss:
--   pg_dump -Fc -h <host> -U <user> -d postgres > backup_pre_gold_v1.dump
--
BEGIN;

DROP VIEW IF EXISTS public.product_catalog_current;

-- Downstream / AI tables first: drop FKs, keep data, retarget to TEXT.
ALTER TABLE public.webui_events DROP CONSTRAINT IF EXISTS webui_events_date_key_fkey;
ALTER TABLE public.webui_events DROP CONSTRAINT IF EXISTS webui_events_product_key_fkey;
ALTER TABLE public.webui_events DROP CONSTRAINT IF EXISTS webui_events_retailer_key_fkey;
ALTER TABLE public.webui_events DROP CONSTRAINT IF EXISTS webui_events_recommendation_key_fkey;
ALTER TABLE public.webui_events
    ALTER COLUMN date_key TYPE INTEGER,
    ALTER COLUMN product_key TYPE TEXT,
    ALTER COLUMN retailer_key TYPE TEXT,
    ALTER COLUMN recommendation_key TYPE TEXT;

ALTER TABLE public.recommendations DROP CONSTRAINT IF EXISTS recommendations_date_key_fkey;
ALTER TABLE public.recommendations DROP CONSTRAINT IF EXISTS recommendations_product_key_fkey;
ALTER TABLE public.recommendations DROP CONSTRAINT IF EXISTS recommendations_category_key_fkey;
ALTER TABLE public.recommendations DROP CONSTRAINT IF EXISTS recommendations_retailer_key_fkey;
ALTER TABLE public.recommendations
    ALTER COLUMN product_key TYPE TEXT,
    ALTER COLUMN category_key TYPE TEXT,
    ALTER COLUMN retailer_key TYPE TEXT;

ALTER TABLE public.product_embeddings DROP CONSTRAINT IF EXISTS product_embeddings_product_key_fkey;
ALTER TABLE public.product_embeddings ALTER COLUMN product_key TYPE TEXT;

-- Re-add FKs (parent tables recreated below; FKs attach at the end).
ALTER TABLE public.product_embeddings
    ADD CONSTRAINT product_embeddings_product_key_fkey
    FOREIGN KEY (product_key) REFERENCES public.products(product_key) DEFERRED;
ALTER TABLE public.recommendations
    ADD CONSTRAINT recommendations_product_key_fkey
    FOREIGN KEY (product_key) REFERENCES public.products(product_key) DEFERRED;
ALTER TABLE public.recommendations
    ADD CONSTRAINT recommendations_category_key_fkey
    FOREIGN KEY (category_key) REFERENCES public.categories(category_key) DEFERRED;
ALTER TABLE public.recommendations
    ADD CONSTRAINT recommendations_retailer_key_fkey
    FOREIGN KEY (retailer_key) REFERENCES public.retailers(retailer_key) DEFERRED;
ALTER TABLE public.recommendations
    ADD CONSTRAINT recommendations_date_key_fkey
    FOREIGN KEY (date_key) REFERENCES public.dim_date(date_key) DEFERRED;
ALTER TABLE public.webui_events
    ADD CONSTRAINT webui_events_product_key_fkey
    FOREIGN KEY (product_key) REFERENCES public.products(product_key) DEFERRED;
ALTER TABLE public.webui_events
    ADD CONSTRAINT webui_events_retailer_key_fkey
    FOREIGN KEY (retailer_key) REFERENCES public.retailers(retailer_key) DEFERRED;
ALTER TABLE public.webui_events
    ADD CONSTRAINT webui_events_recommendation_key_fkey
    FOREIGN KEY (recommendation_key) REFERENCES public.recommendations(recommendation_key) DEFERRED;
ALTER TABLE public.webui_events
    ADD CONSTRAINT webui_events_date_key_fkey
    FOREIGN KEY (date_key) REFERENCES public.dim_date(date_key) DEFERRED;

-- Drop the nine WebUI catalog tables in child -> parent order.
DROP TABLE IF EXISTS public.product_ratings;
DROP TABLE IF EXISTS public.product_specifications;
DROP TABLE IF EXISTS public.product_listing_snapshots;
DROP TABLE IF EXISTS public.product_listings;
DROP TABLE IF EXISTS public.products;
DROP TABLE IF EXISTS public.product_groups;
DROP TABLE IF EXISTS public.dim_date;
DROP TABLE IF EXISTS public.retailers;
DROP TABLE IF EXISTS public.categories;

CREATE TABLE public.categories (
    category_key TEXT PRIMARY KEY,
    parent_category_key TEXT,
    category_code TEXT UNIQUE,
    category_name TEXT NOT NULL,
    category_status TEXT NOT NULL DEFAULT 'active',
    category_level INTEGER,
    category_path TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (category_level IS NULL OR category_level >= 0),
    CONSTRAINT categories_parent_category_key_fkey
        FOREIGN KEY (parent_category_key) REFERENCES public.categories(category_key)
);

CREATE TABLE public.product_groups (
    product_group_key TEXT PRIMARY KEY,
    brand TEXT,
    model_number TEXT,
    configuration_signature TEXT,
    identity_status TEXT NOT NULL DEFAULT 'provisional',
    match_method TEXT,
    match_confidence NUMERIC(5, 4),
    canonicalization_version TEXT,
    CHECK (match_confidence IS NULL OR match_confidence BETWEEN 0 AND 1)
);

CREATE TABLE public.retailers (
    retailer_key TEXT PRIMARY KEY,
    marketplace TEXT NOT NULL,
    retailer_name TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (marketplace, retailer_name)
);

CREATE TABLE public.dim_date (
    date_key TEXT PRIMARY KEY,
    date_yyyymmdd INTEGER NOT NULL UNIQUE,
    full_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    week_of_year INTEGER NOT NULL,
    day_of_month INTEGER NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_name TEXT NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE public.products (
    product_key TEXT PRIMARY KEY,
    product_name TEXT NOT NULL,
    brand TEXT,
    description TEXT,
    image_url TEXT,
    product_url TEXT,
    category_key TEXT,
    product_group_key TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT products_category_key_fkey
        FOREIGN KEY (category_key) REFERENCES public.categories(category_key),
    CONSTRAINT products_product_group_key_fkey
        FOREIGN KEY (product_group_key) REFERENCES public.product_groups(product_group_key)
);

CREATE TABLE public.product_listings (
    listing_key TEXT PRIMARY KEY,
    product_key TEXT NOT NULL,
    retailer_key TEXT NOT NULL,
    source_item_id TEXT,
    sku TEXT,
    product_url TEXT NOT NULL,
    image_url TEXT,
    first_seen_at TIMESTAMPTZ,
    last_seen_at TIMESTAMPTZ,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (retailer_key, source_item_id, product_url),
    CONSTRAINT product_listings_product_key_fkey
        FOREIGN KEY (product_key) REFERENCES public.products(product_key),
    CONSTRAINT product_listings_retailer_key_fkey
        FOREIGN KEY (retailer_key) REFERENCES public.retailers(retailer_key)
);

CREATE TABLE public.product_listing_snapshots (
    listing_observation_key TEXT PRIMARY KEY,
    listing_key TEXT NOT NULL,
    date_key TEXT NOT NULL,
    crawl_batch_key TEXT NOT NULL DEFAULT 'unknown',
    observed_at TIMESTAMPTZ NOT NULL,
    price NUMERIC(18, 2),
    original_price NUMERIC(18, 2),
    discount_percent NUMERIC(6, 2),
    currency CHAR(3),
    condition TEXT,
    stock_quantity INTEGER,
    is_pre_order BOOLEAN,
    buying_options JSONB NOT NULL DEFAULT '[]'::jsonb,
    price_status TEXT,
    stock_status TEXT,
    data_quality_key TEXT,
    is_current BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (listing_key, date_key, crawl_batch_key),
    CONSTRAINT product_listing_snapshots_listing_key_fkey
        FOREIGN KEY (listing_key) REFERENCES public.product_listings(listing_key),
    CONSTRAINT product_listing_snapshots_date_key_fkey
        FOREIGN KEY (date_key) REFERENCES public.dim_date(date_key)
);

CREATE TABLE public.product_specifications (
    product_spec_key TEXT PRIMARY KEY,
    product_key TEXT NOT NULL,
    attribute_key TEXT,
    spec_name TEXT NOT NULL,
    normalized_value TEXT,
    raw_value TEXT,
    spec_unit TEXT,
    value_type TEXT,
    source TEXT,
    confidence_score NUMERIC(5, 4),
    CHECK (confidence_score IS NULL OR confidence_score BETWEEN 0 AND 1),
    CONSTRAINT product_specifications_product_key_fkey
        FOREIGN KEY (product_key) REFERENCES public.products(product_key)
);

CREATE TABLE public.product_ratings (
    rating_key TEXT PRIMARY KEY,
    product_key TEXT NOT NULL,
    date_key TEXT NOT NULL,
    retailer_key TEXT,
    rating_value NUMERIC(4, 2),
    normalized_rating NUMERIC(4, 2),
    review_count INTEGER,
    rating_numeric_status TEXT,
    rating_scale_status TEXT,
    rating_presence BOOLEAN,
    CHECK (review_count IS NULL OR review_count >= 0),
    CONSTRAINT product_ratings_product_key_fkey
        FOREIGN KEY (product_key) REFERENCES public.products(product_key),
    CONSTRAINT product_ratings_date_key_fkey
        FOREIGN KEY (date_key) REFERENCES public.dim_date(date_key),
    CONSTRAINT product_ratings_retailer_key_fkey
        FOREIGN KEY (retailer_key) REFERENCES public.retailers(retailer_key)
);

CREATE INDEX idx_products_category ON public.products(category_key);
CREATE INDEX idx_products_group ON public.products(product_group_key);
CREATE INDEX idx_products_brand ON public.products(brand);
CREATE INDEX idx_listings_product ON public.product_listings(product_key);
CREATE INDEX idx_listings_retailer ON public.product_listings(retailer_key);
CREATE INDEX idx_snapshots_listing_date ON public.product_listing_snapshots(listing_key, date_key);
CREATE INDEX idx_snapshots_current ON public.product_listing_snapshots(listing_key) WHERE is_current = TRUE;
CREATE INDEX idx_product_specs_product ON public.product_specifications(product_key);
CREATE INDEX idx_product_specs_attribute ON public.product_specifications(attribute_key);
CREATE INDEX idx_recommendations_session ON public.recommendations(reco_session_id, recommendation_rank);
CREATE INDEX idx_webui_events_session ON public.webui_events(session_id, event_timestamp);
CREATE INDEX idx_webui_events_product ON public.webui_events(product_key, event_type);

CREATE MATERIALIZED VIEW public.product_catalog_current AS
SELECT
    p.product_key,
    p.product_name,
    p.brand,
    p.description,
    p.image_url,
    p.product_url,
    c.category_key,
    c.category_name,
    MIN(s.price) AS min_price,
    MAX(s.price) AS max_price,
    COUNT(DISTINCT l.retailer_key) AS retailer_count,
    MAX(s.observed_at) AS latest_observed_at
FROM public.products p
LEFT JOIN public.categories c
    ON c.category_key = p.category_key
LEFT JOIN public.product_listings l
    ON l.product_key = p.product_key
   AND l.is_active = TRUE
LEFT JOIN public.product_listing_snapshots s
    ON s.listing_key = l.listing_key
   AND s.is_current = TRUE
WHERE p.is_active = TRUE
GROUP BY
    p.product_key,
    p.product_name,
    p.brand,
    p.description,
    p.image_url,
    p.product_url,
    c.category_key,
    c.category_name;

CREATE UNIQUE INDEX idx_catalog_current_product ON public.product_catalog_current(product_key);
CREATE INDEX idx_catalog_current_category ON public.product_catalog_current(category_name);
CREATE INDEX idx_catalog_current_price ON public.product_catalog_current(min_price);
CREATE INDEX idx_catalog_current_name ON public.product_catalog_current
    USING GIN (to_tsvector('simple', product_name));

COMMIT;
