-- Pagila-inspired realistic dataset for RL Probe local testing
-- Includes multiple schemas, FKs, composite indexes, views, materialized views, JSONB, and sample data.

CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TYPE mpaa_rating AS ENUM ('G', 'PG', 'PG-13', 'R', 'NC-17');

CREATE TABLE public.category (
    category_id SERIAL PRIMARY KEY,
    name VARCHAR(25) NOT NULL UNIQUE,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.language (
    language_id SERIAL PRIMARY KEY,
    name CHAR(20) NOT NULL,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.actor (
    actor_id SERIAL PRIMARY KEY,
    first_name VARCHAR(45) NOT NULL,
    last_name VARCHAR(45) NOT NULL,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_actor_last_name ON public.actor (last_name);

CREATE TABLE public.film (
    film_id SERIAL PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    description TEXT,
    release_year INT CHECK (release_year >= 1901 AND release_year <= 2155),
    language_id INT NOT NULL REFERENCES public.language(language_id),
    rental_duration SMALLINT NOT NULL DEFAULT 3,
    rental_rate NUMERIC(4,2) NOT NULL DEFAULT 4.99,
    length SMALLINT,
    replacement_cost NUMERIC(5,2) NOT NULL DEFAULT 19.99,
    rating mpaa_rating DEFAULT 'G',
    special_features TEXT[],
    metadata JSONB DEFAULT '{}'::jsonb,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_film_title ON public.film (title);
CREATE INDEX idx_film_language_id ON public.film (language_id);

CREATE TABLE public.film_actor (
    actor_id INT NOT NULL REFERENCES public.actor(actor_id) ON DELETE CASCADE,
    film_id INT NOT NULL REFERENCES public.film(film_id) ON DELETE CASCADE,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (actor_id, film_id)
);

CREATE TABLE public.film_category (
    film_id INT NOT NULL REFERENCES public.film(film_id) ON DELETE CASCADE,
    category_id INT NOT NULL REFERENCES public.category(category_id) ON DELETE CASCADE,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (film_id, category_id)
);

CREATE TABLE public.customer (
    customer_id SERIAL PRIMARY KEY,
    store_id SMALLINT NOT NULL,
    first_name VARCHAR(45) NOT NULL,
    last_name VARCHAR(45) NOT NULL,
    email VARCHAR(100) UNIQUE,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    create_date DATE NOT NULL DEFAULT CURRENT_DATE,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_customer_last_name ON public.customer (last_name);

CREATE TABLE public.rental (
    rental_id SERIAL PRIMARY KEY,
    rental_date TIMESTAMPTZ NOT NULL,
    inventory_id INT NOT NULL,
    customer_id INT NOT NULL REFERENCES public.customer(customer_id),
    return_date TIMESTAMPTZ,
    staff_id SMALLINT NOT NULL,
    last_update TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_rental_customer_date ON public.rental (customer_id, rental_date DESC);

CREATE TABLE public.payment (
    payment_id SERIAL PRIMARY KEY,
    customer_id INT NOT NULL REFERENCES public.customer(customer_id),
    rental_id INT REFERENCES public.rental(rental_id),
    amount NUMERIC(6,2) NOT NULL CHECK (amount >= 0),
    payment_date TIMESTAMPTZ NOT NULL
);
CREATE INDEX idx_payment_customer ON public.payment (customer_id);

COMMENT ON TABLE public.film IS 'Catalog of available films for rental';
COMMENT ON COLUMN public.film.rating IS 'MPAA classification rating';

-- Seed realistic data
INSERT INTO public.language (name) VALUES ('English'), ('Spanish'), ('French'), ('Japanese'), ('German');

INSERT INTO public.category (name) VALUES
('Action'), ('Animation'), ('Children'), ('Classics'), ('Comedy'),
('Documentary'), ('Drama'), ('Family'), ('Foreign'), ('Sci-Fi');

INSERT INTO public.actor (first_name, last_name) VALUES
('PENELOPE', 'GUINESS'), ('NICK', 'WAHLBERG'), ('ED', 'CHASE'), ('JENNIFER', 'DAVIS'),
('JOHNNY', 'LOLLOBRIGIDA'), ('BETTE', 'NICHOLSON'), ('GRACE', 'MOSTEL'), ('MATTHEW', 'JOHANSSON'),
('JOE', 'SWANK'), ('CHRISTIAN', 'GABLE'), ('ZERO', 'CAGE'), ('KARL', 'BERRY');

INSERT INTO public.film (title, description, release_year, language_id, rental_duration, rental_rate, length, rating, special_features, metadata) VALUES
('ACADEMY DINOSAUR', 'An Epic Drama of a Feminist And a Mad Scientist who must Battle a Teacher in The Canadian Rockies', 2006, 1, 6, 0.99, 86, 'PG', ARRAY['Deleted Scenes', 'Behind the Scenes'], '{"awards": 2, "format": "HD"}'),
('ACE GOLDFINGER', 'A Astounding Epistle of a Database Administrator And a Explorer who must Find a Car in Ancient China', 2006, 1, 3, 4.99, 48, 'G', ARRAY['Trailers'], '{"awards": 0, "format": "4K"}'),
('ADAPTATION HOLES', 'A Astounding Reflection of a Lumberjack And a Car who must Sink a Lumberjack in A Baloon Factory', 2006, 1, 7, 2.99, 50, 'NC-17', ARRAY['Trailers', 'Deleted Scenes'], '{"awards": 1, "format": "HD"}'),
('AFFAIR PREJUDICE', 'A Fanciful Documentary of a Frisbee And a Lumberjack who must Chase a Monkey in A Shark Tank', 2006, 2, 5, 2.99, 117, 'G', ARRAY['Commentaries'], '{"awards": 3, "format": "HD"}'),
('AFRICAN EGG', 'A Fast-Paced Documentary of a Pastry Chef And a Dentist who must Pursue a Forensic Psychologist in The Gulf of Mexico', 2006, 1, 6, 2.99, 130, 'G', ARRAY['Deleted Scenes'], '{"awards": 0, "format": "SD"}'),
('AGENT TRUMAN', 'A Intrepid Panorama of a Robot And a Boy who must Escape a Sumo Wrestler in Ancient China', 2006, 4, 3, 2.99, 169, 'PG', ARRAY['Deleted Scenes'], '{"awards": 1, "format": "4K"}'),
('AIRPLANE SIERRA', 'A Touching Saga of a Hunter And a Butler who must Discover a Butler in A Jet Boat', 2006, 1, 6, 4.99, 62, 'PG-13', ARRAY['Trailers', 'Deleted Scenes'], '{"awards": 0, "format": "HD"}'),
('AIRPORT POLLOCK', 'A Epic Tale of a Moose And a Girl who must Confront a Monkey in Ancient India', 2006, 3, 6, 4.99, 54, 'R', ARRAY['Trailers'], '{"awards": 2, "format": "HD"}');

INSERT INTO public.film_actor (actor_id, film_id)
SELECT ((g - 1) % 12) + 1, ((g - 1) % 8) + 1 FROM generate_series(1, 20) AS g ON CONFLICT DO NOTHING;

INSERT INTO public.film_category (film_id, category_id)
SELECT f.film_id, ((f.film_id - 1) % 10) + 1 FROM public.film f;

INSERT INTO public.customer (store_id, first_name, last_name, email, active)
SELECT
    (g % 2) + 1,
    (ARRAY['MARY', 'PATRICIA', 'LINDA', 'BARBARA', 'ELIZABETH', 'JAMES', 'JOHN', 'ROBERT', 'MICHAEL', 'WILLIAM'])[((g - 1) % 10) + 1],
    (ARRAY['SMITH', 'JOHNSON', 'WILLIAMS', 'BROWN', 'JONES', 'GARCIA', 'MILLER', 'DAVIS', 'RODRIGUEZ', 'MARTINEZ'])[((g - 1) % 10) + 1],
    'customer' || g || '@example.org',
    (g % 15 <> 0)
FROM generate_series(1, 50) AS g;

INSERT INTO public.rental (rental_date, inventory_id, customer_id, return_date, staff_id)
SELECT
    NOW() - (g || ' hours')::interval,
    (g % 30) + 1,
    ((g - 1) % 50) + 1,
    CASE WHEN g % 5 = 0 THEN NULL ELSE NOW() - ((g - 2) || ' hours')::interval END,
    (g % 2) + 1
FROM generate_series(1, 120) AS g;

INSERT INTO public.payment (customer_id, rental_id, amount, payment_date)
SELECT
    r.customer_id,
    r.rental_id,
    (ARRAY[0.99, 2.99, 4.99, 6.99])[((r.rental_id - 1) % 4) + 1],
    r.rental_date + interval '5 minutes'
FROM public.rental r;

-- Views and Materialized Views for lineage/structure discovery
CREATE OR REPLACE VIEW public.film_list AS
SELECT
    f.film_id,
    f.title,
    f.description,
    c.name AS category,
    f.rental_rate AS price,
    f.length,
    f.rating
FROM public.film f
JOIN public.film_category fc ON f.film_id = fc.film_id
JOIN public.category c ON fc.category_id = c.category_id;

CREATE MATERIALIZED VIEW analytics.sales_by_film_category AS
SELECT
    c.name AS category,
    COUNT(p.payment_id) AS total_rentals,
    COALESCE(SUM(p.amount), 0) AS total_sales
FROM public.category c
JOIN public.film_category fc ON c.category_id = fc.category_id
JOIN public.film f ON fc.film_id = f.film_id
LEFT JOIN public.rental r ON (r.inventory_id % 8) + 1 = f.film_id
LEFT JOIN public.payment p ON p.rental_id = r.rental_id
GROUP BY c.name;

-- Read-only role for testing least-privilege probe connections
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'rl_readonly') THEN
        CREATE ROLE rl_readonly WITH LOGIN PASSWORD 'rl_readonly_pass';
    END IF;
END $$;
GRANT CONNECT ON DATABASE rl_sample TO rl_readonly;
GRANT USAGE ON SCHEMA public, analytics TO rl_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public, analytics TO rl_readonly;
