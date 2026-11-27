CREATE SCHEMA IF NOT EXISTS dwh

-- Релизы
CREATE TABLE IF NOT EXISTS dwh.releases (
    release_id SERIAL PRIMARY KEY,
    release_name VARCHAR(100) not null,
    genre VARCHAR(100),
    track_count INT,
    release_date DATE,
    release_type VARCHAR(50),
    release_api_id VARCHAR(100) UNIQUE NOT NULL
);

-- Треки
CREATE TABLE IF NOT EXISTS dwh.tracks (
    track_id SERIAL PRIMARY KEY,
    album_id INT REFERENCES dwh.releases(release_id),
    track_name VARCHAR(255) NOT NULL,
    track_number INT,
    duration INT,
    track_api_id VARCHAR(100) UNIQUE NOT NULL
);

-- Текста треков
CREATE TABLE IF NOT EXISTS dwh.texts (
    text_id SERIAL PRIMARY KEY
    track_id INT REFERENCES dwh.tracks(track_id),
    track_text TEXT
);
