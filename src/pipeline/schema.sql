create schema if not exists raw;
create schema if not exists ops;

create table if not exists raw.air_quality (
    station_id   integer          not null,
    file_date    date             not null,
    sensor_id    bigint           not null,
    measured_at  timestamptz      not null,
    parameter    text             not null,
    unit         text             not null,
    value        double precision not null,
    loaded_at    timestamptz      not null default now()
);
create index if not exists air_quality_partition on raw.air_quality (station_id, file_date);

create table if not exists raw.weather_hourly (
    city_id                text             not null,
    measured_at            timestamptz      not null,
    temperature_c          double precision,
    relative_humidity_pct  double precision,
    precipitation_mm       double precision,
    wind_speed_ms          double precision,
    boundary_layer_m       double precision,
    loaded_at              timestamptz      not null default now(),
    primary key (city_id, measured_at)
);

-- One row per source file: what we have, and the ETag that says if it changed.
create table if not exists ops.file_log (
    station_id  integer     not null,
    file_date   date        not null,
    status      text        not null check (status in ('loaded', 'missing')),
    row_count   integer     not null default 0,
    etag        text,
    run_id      text        not null,
    checked_at  timestamptz not null default now(),
    primary key (station_id, file_date)
);

-- One row per task attempt. A row still 'running' after its run ended was killed.
create table if not exists ops.task_attempts (
    attempt_id   bigint generated always as identity primary key,
    run_id       text        not null,
    task         text        not null,
    entity       text        not null default '',
    attempt      integer     not null,
    status       text        not null default 'running'
                 check (status in ('running', 'success', 'failed')),
    rows_loaded  integer,
    error        text,
    started_at   timestamptz not null default clock_timestamp(),
    finished_at  timestamptz
);
create index if not exists task_attempts_run on ops.task_attempts (run_id);

create table if not exists ops.dbt_results (
    run_id         text             not null,
    node           text             not null,
    resource_type  text             not null,
    status         text             not null,
    failures       integer,
    seconds        double precision not null,
    finished_at    timestamptz      not null default now()
);
