-- Sakila-inspired realistic dataset for RL Probe MySQL local testing

CREATE DATABASE IF NOT EXISTS rl_sample;
USE rl_sample;

CREATE TABLE language (
    language_id TINYINT UNSIGNED NOT NULL AUTO_INCREMENT,
    name CHAR(20) NOT NULL,
    last_update TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (language_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE category (
    category_id TINYINT UNSIGNED NOT NULL AUTO_INCREMENT,
    name VARCHAR(25) NOT NULL,
    last_update TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (category_id),
    UNIQUE KEY uk_category_name (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE actor (
    actor_id SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    first_name VARCHAR(45) NOT NULL,
    last_name VARCHAR(45) NOT NULL,
    last_update TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (actor_id),
    KEY idx_actor_last_name (last_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE film (
    film_id SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    title VARCHAR(128) NOT NULL,
    description TEXT,
    release_year YEAR DEFAULT NULL,
    language_id TINYINT UNSIGNED NOT NULL,
    rental_duration TINYINT UNSIGNED NOT NULL DEFAULT 3,
    rental_rate DECIMAL(4,2) NOT NULL DEFAULT 4.99,
    length SMALLINT UNSIGNED DEFAULT NULL,
    replacement_cost DECIMAL(5,2) NOT NULL DEFAULT 19.99,
    rating ENUM('G','PG','PG-13','R','NC-17') DEFAULT 'G',
    special_features SET('Trailers','Commentaries','Deleted Scenes','Behind the Scenes') DEFAULT NULL,
    last_update TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (film_id),
    KEY idx_title (title),
    KEY idx_fk_language_id (language_id),
    CONSTRAINT fk_film_language FOREIGN KEY (language_id) REFERENCES language (language_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE film_actor (
    actor_id SMALLINT UNSIGNED NOT NULL,
    film_id SMALLINT UNSIGNED NOT NULL,
    last_update TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (actor_id, film_id),
    CONSTRAINT fk_film_actor_actor FOREIGN KEY (actor_id) REFERENCES actor (actor_id),
    CONSTRAINT fk_film_actor_film FOREIGN KEY (film_id) REFERENCES film (film_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE film_category (
    film_id SMALLINT UNSIGNED NOT NULL,
    category_id TINYINT UNSIGNED NOT NULL,
    last_update TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (film_id, category_id),
    CONSTRAINT fk_film_category_film FOREIGN KEY (film_id) REFERENCES film (film_id),
    CONSTRAINT fk_film_category_category FOREIGN KEY (category_id) REFERENCES category (category_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE customer (
    customer_id SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    store_id TINYINT UNSIGNED NOT NULL,
    first_name VARCHAR(45) NOT NULL,
    last_name VARCHAR(45) NOT NULL,
    email VARCHAR(50) DEFAULT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    create_date DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_update TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (customer_id),
    KEY idx_last_name (last_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE payment (
    payment_id SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    customer_id SMALLINT UNSIGNED NOT NULL,
    amount DECIMAL(5,2) NOT NULL,
    payment_date DATETIME NOT NULL,
    PRIMARY KEY (payment_id),
    KEY idx_fk_customer_id (customer_id),
    CONSTRAINT fk_payment_customer FOREIGN KEY (customer_id) REFERENCES customer (customer_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO language (name) VALUES ('English'), ('Spanish'), ('French'), ('Japanese');
INSERT INTO category (name) VALUES ('Action'), ('Comedy'), ('Drama'), ('Sci-Fi'), ('Documentary');
INSERT INTO actor (first_name, last_name) VALUES
('PENELOPE', 'GUINESS'), ('NICK', 'WAHLBERG'), ('ED', 'CHASE'), ('JENNIFER', 'DAVIS'), ('JOHNNY', 'LOLLOBRIGIDA');

INSERT INTO film (title, description, release_year, language_id, rental_duration, rental_rate, length, rating, special_features) VALUES
('ACADEMY DINOSAUR', 'Epic Drama of a Feminist And a Mad Scientist', 2006, 1, 6, 0.99, 86, 'PG', 'Deleted Scenes,Behind the Scenes'),
('ACE GOLDFINGER', 'Astounding Epistle of a Database Administrator', 2006, 1, 3, 4.99, 48, 'G', 'Trailers'),
('ADAPTATION HOLES', 'Astounding Reflection of a Lumberjack', 2006, 1, 7, 2.99, 50, 'NC-17', 'Trailers,Deleted Scenes'),
('AFFAIR PREJUDICE', 'Fanciful Documentary of a Frisbee', 2006, 2, 5, 2.99, 117, 'G', 'Commentaries'),
('AGENT TRUMAN', 'Intrepid Panorama of a Robot And a Boy', 2006, 4, 3, 2.99, 169, 'PG', 'Deleted Scenes');

INSERT INTO film_actor (actor_id, film_id) VALUES (1,1), (2,1), (3,2), (4,3), (5,4), (1,5);
INSERT INTO film_category (film_id, category_id) VALUES (1,3), (2,1), (3,4), (4,5), (5,1);

INSERT INTO customer (store_id, first_name, last_name, email, active) VALUES
(1, 'MARY', 'SMITH', 'mary.smith@example.org', TRUE),
(1, 'PATRICIA', 'JOHNSON', 'patricia.johnson@example.org', TRUE),
(2, 'LINDA', 'WILLIAMS', 'linda.williams@example.org', TRUE),
(2, 'JAMES', 'BROWN', 'james.brown@example.org', FALSE);

INSERT INTO payment (customer_id, amount, payment_date) VALUES
(1, 2.99, NOW()), (1, 4.99, NOW()), (2, 0.99, NOW()), (3, 4.99, NOW());

CREATE OR REPLACE VIEW film_list AS
SELECT f.film_id, f.title, c.name AS category, f.rental_rate AS price, f.length, f.rating
FROM film f
JOIN film_category fc ON f.film_id = fc.film_id
JOIN category c ON fc.category_id = c.category_id;
