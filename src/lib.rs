use pgrx::bgworkers::*;
use pgrx::prelude::*;
use pgrx::guc::*;
use pgrx::spi::SpiClient;
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::thread;

pgrx::pg_module_magic!();

// Tables definition using extension_sql!
extension_sql!(
    r#"
    CREATE TABLE IF NOT EXISTS stat_pg_metrics (
        id SERIAL PRIMARY KEY,
        name VARCHAR NOT NULL UNIQUE,
        type VARCHAR NOT NULL DEFAULT 'numeric'
    );
    CREATE TABLE IF NOT EXISTS stat_pg_secs (
        metric_id INT NOT NULL,
        at BIGINT NOT NULL,
        value DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (at, metric_id)
    );
    CREATE TABLE IF NOT EXISTS stat_pg_mins (
        metric_id INT NOT NULL,
        at BIGINT NOT NULL,
        value DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (at, metric_id)
    );
    CREATE TABLE IF NOT EXISTS stat_pg_hours (
        metric_id INT NOT NULL,
        at BIGINT NOT NULL,
        value DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (at, metric_id)
    );
    CREATE TABLE IF NOT EXISTS stat_pg_days (
        metric_id INT NOT NULL,
        at BIGINT NOT NULL,
        value DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (at, metric_id)
    );
    CREATE TABLE IF NOT EXISTS stat_pg_30s (
        metric_id INT NOT NULL,
        at BIGINT NOT NULL,
        value DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (at, metric_id)
    );
    CREATE UNLOGGED TABLE IF NOT EXISTS stat_pg_staging (
        metric_id INT NOT NULL,
        at BIGINT NOT NULL,
        value DOUBLE PRECISION NOT NULL
    );
    CREATE TABLE IF NOT EXISTS stat_pg_processed (
        worker_id INT PRIMARY KEY,
        count BIGINT NOT NULL,
        total_latency_ms DOUBLE PRECISION DEFAULT 0.0,
        merge_count BIGINT DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS stat_pg_rollups (
        rollup_type VARCHAR(20) PRIMARY KEY,
        last_aggregated_at BIGINT NOT NULL
    );
    "#,
    name = "create_stat_pg_tables"
);

// GUC configuration settings
static DB_NAME: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static DB_USER: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static BIND_ADDR: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static PORT: GucSetting<i32> = GucSetting::<i32>::new(8125);
static FLUSH_INTERVAL: GucSetting<f64> = GucSetting::<f64>::new(10.0);
static BUFFER_WINDOW: GucSetting<i32> = GucSetting::<i32>::new(5);
static WORKERS: GucSetting<i32> = GucSetting::<i32>::new(4);
static THREADS_PER_WORKER: GucSetting<i32> = GucSetting::<i32>::new(1);
pub static AGGREGATE_SECS: GucSetting<bool> = GucSetting::<bool>::new(true);
pub static AGGREGATE_MINS: GucSetting<bool> = GucSetting::<bool>::new(true);
pub static AGGREGATE_HOURS: GucSetting<bool> = GucSetting::<bool>::new(true);
pub static AGGREGATE_DAYS: GucSetting<bool> = GucSetting::<bool>::new(true);
pub static AGGREGATE_30S: GucSetting<bool> = GucSetting::<bool>::new(true);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    GucRegistry::define_string_guc(
        c"stat_pg.database",
        c"Database name for BGWorker connection",
        c"The database name that the stat-pg background worker should connect to.",
        &DB_NAME,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_string_guc(
        c"stat_pg.user",
        c"Database user for BGWorker connection",
        c"The database user name that the stat-pg background worker should connect as.",
        &DB_USER,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_string_guc(
        c"stat_pg.bind_address",
        c"IP address to bind the UDP listener to",
        c"The local IP address that the UDP listener socket binds to.",
        &BIND_ADDR,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"stat_pg.port",
        c"UDP port to listen on",
        c"The local UDP port that the listener socket binds to.",
        &PORT,
        1024,
        65535,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_float_guc(
        c"stat_pg.flush_interval",
        c"Aggregate flush interval in seconds",
        c"The interval in seconds at which the background worker writes aggregated data to the database tables.",
        &FLUSH_INTERVAL,
        0.1,
        3600.0,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"stat_pg.buffer_window",
        c"Aggregator sliding window size in seconds",
        c"The sliding window size (in seconds) to buffer metrics and absorb network delay or jitter.",
        &BUFFER_WINDOW,
        1,
        60,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"stat_pg.workers",
        c"Number of aggregation workers",
        c"The number of background processes to spawn for UDP metric aggregation.",
        &WORKERS,
        1,
        16,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"stat_pg.threads_per_worker",
        c"Number of receiver threads per worker process",
        c"The number of parallel UDP listener threads spawned within each background worker process.",
        &THREADS_PER_WORKER,
        1,
        32,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_bool_guc(
        c"stat_pg.aggregate_secs",
        c"Aggregate per-second metrics",
        c"Whether stat_pg aggregates and persists metrics at the per-second resolution (stat_pg_secs).",
        &AGGREGATE_SECS,
        GucContext::Suset,
        GucFlags::default(),
    );

    GucRegistry::define_bool_guc(
        c"stat_pg.aggregate_mins",
        c"Aggregate per-minute metrics",
        c"Whether stat_pg aggregates and persists metrics at the per-minute resolution (stat_pg_mins).",
        &AGGREGATE_MINS,
        GucContext::Suset,
        GucFlags::default(),
    );

    GucRegistry::define_bool_guc(
        c"stat_pg.aggregate_hours",
        c"Aggregate per-hour metrics",
        c"Whether stat_pg aggregates and persists metrics at the per-hour resolution (stat_pg_hours).",
        &AGGREGATE_HOURS,
        GucContext::Suset,
        GucFlags::default(),
    );

    GucRegistry::define_bool_guc(
        c"stat_pg.aggregate_days",
        c"Aggregate per-day metrics",
        c"Whether stat_pg aggregates and persists metrics at the per-day resolution (stat_pg_days).",
        &AGGREGATE_DAYS,
        GucContext::Suset,
        GucFlags::default(),
    );

    GucRegistry::define_bool_guc(
        c"stat_pg.aggregate_30s",
        c"Aggregate 30-day metrics",
        c"Whether stat_pg aggregates and persists metrics at the 30-day resolution (stat_pg_30s).",
        &AGGREGATE_30S,
        GucContext::Suset,
        GucFlags::default(),
    );

    let num_workers = WORKERS.get();
    for i in 0..num_workers {
        BackgroundWorkerBuilder::new(&format!("stat_pg_aggregator_{}", i))
            .set_function("stat_pg_main")
            .set_library("stat_pg")
            .set_start_time(BgWorkerStartTime::PostmasterStart)
            .set_restart_time(Some(Duration::from_secs(10)))
            .set_argument(Some(pg_sys::Datum::from(i as usize)))
            .enable_spi_access()
            .load();
    }
}



fn flush_slot(client: &mut SpiClient<'_>, ts: i64, data: &[f64]) -> Result<(), pgrx::spi::Error> {
    if !AGGREGATE_SECS.get() && !AGGREGATE_MINS.get() && !AGGREGATE_HOURS.get() && !AGGREGATE_DAYS.get() && !AGGREGATE_30S.get() {
        return Ok(());
    }

    let mut active_entries = Vec::new();
    for (metric_id, &value) in data.iter().enumerate() {
        if value != 0.0 {
            active_entries.push((metric_id as i32, value));
        }
    }
    if active_entries.is_empty() {
        return Ok(());
    }

    let pid = std::process::id();
    let filename = format!("/dev/shm/flush_{}.csv", pid);
    
    use std::io::{BufWriter, Write};
    if let Ok(file) = std::fs::File::create(&filename) {
        let mut writer = BufWriter::new(file);
        for (metric_id, value) in active_entries {
            let _ = writeln!(writer, "{},{},{}", metric_id, ts, value);
        }
        let _ = writer.flush();
    }

    let copy_query = format!(
        "COPY stat_pg_staging (metric_id, at, value) FROM '{}' WITH (FORMAT csv);",
        filename
    );
    client.update(&copy_query, None, &[])?;

    let _ = std::fs::remove_file(&filename);

    Ok(())
}

fn get_rollup_val(c: &mut SpiClient<'_>, rtype: &str) -> Result<i64, pgrx::spi::Error> {
    let select_result = c.select(
        &format!("SELECT last_aggregated_at FROM stat_pg_rollups WHERE rollup_type = '{}';", rtype),
        None, &[]
    )?;
    
    if select_result.len() == 0 {
        c.update(
            &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('{}', 0) ON CONFLICT DO NOTHING;", rtype),
            None, &[]
        )?;
        Ok(0)
    } else {
        let val: Option<i64> = select_result.first().get_one()?;
        Ok(val.unwrap_or(0))
    }
}

fn staging_merge(client: &mut SpiClient<'_>) -> Result<(), pgrx::spi::Error> {
    let has_data: bool = client.select(
        "SELECT EXISTS (SELECT FROM stat_pg_staging LIMIT 1);",
        None, &[]
    )?.first().get_one()?.unwrap_or(false);

    if !has_data {
        return Ok(());
    }

    let start_time = SystemTime::now();

    // 1. Snapshot the staging table into a temporary table and truncate staging immediately
    client.update(
        "CREATE TEMPORARY TABLE stat_pg_temp ON COMMIT DROP AS
         SELECT metric_id, at, value FROM stat_pg_staging;",
        None, &[]
    )?;
    client.update("TRUNCATE stat_pg_staging;", None, &[])?;

    let aggregate_secs = AGGREGATE_SECS.get();
    let aggregate_mins = AGGREGATE_MINS.get();
    let aggregate_hours = AGGREGATE_HOURS.get();
    let aggregate_days = AGGREGATE_DAYS.get();
    let aggregate_30s = AGGREGATE_30S.get();

    // 2. Merge into the base active resolution
    if aggregate_secs {
        client.update(
            "INSERT INTO stat_pg_secs (metric_id, at, value)
             SELECT metric_id, at, SUM(value) FROM stat_pg_temp GROUP BY metric_id, at
             ORDER BY at, metric_id
             ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_secs.value + EXCLUDED.value;",
            None, &[]
        )?;
    } else if aggregate_mins {
        client.update(
            "INSERT INTO stat_pg_mins (metric_id, at, value)
             SELECT metric_id, at / 60, SUM(value) FROM stat_pg_temp GROUP BY metric_id, at / 60
             ORDER BY at / 60, metric_id
             ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_mins.value + EXCLUDED.value;",
            None, &[]
        )?;
    } else if aggregate_hours {
        client.update(
            "INSERT INTO stat_pg_hours (metric_id, at, value)
             SELECT metric_id, at / 3600, SUM(value) FROM stat_pg_temp GROUP BY metric_id, at / 3600
             ORDER BY at / 3600, metric_id
             ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_hours.value + EXCLUDED.value;",
            None, &[]
        )?;
    } else if aggregate_days {
        client.update(
            "INSERT INTO stat_pg_days (metric_id, at, value)
             SELECT metric_id, at / 86400, SUM(value) FROM stat_pg_temp GROUP BY metric_id, at / 86400
             ORDER BY at / 86400, metric_id
             ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_days.value + EXCLUDED.value;",
            None, &[]
        )?;
    } else if aggregate_30s {
        client.update(
            "INSERT INTO stat_pg_30s (metric_id, at, value)
             SELECT metric_id, at / 2592000, SUM(value) FROM stat_pg_temp GROUP BY metric_id, at / 2592000
             ORDER BY at / 2592000, metric_id
             ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;",
            None, &[]
        )?;
    }

    // 3. Clean up temporary table
    client.update("DROP TABLE stat_pg_temp;", None, &[])?;

    let duration_ms = start_time.elapsed().unwrap_or(Duration::ZERO).as_secs_f64() * 1000.0;
    let latency_query = format!(
        "INSERT INTO stat_pg_processed (worker_id, count, total_latency_ms, merge_count) \
         VALUES (0, 0, {}, 1) \
         ON CONFLICT (worker_id) \
         DO UPDATE SET total_latency_ms = stat_pg_processed.total_latency_ms + EXCLUDED.total_latency_ms, \
                       merge_count = stat_pg_processed.merge_count + EXCLUDED.merge_count;",
        duration_ms
    );
    client.update(&latency_query, None, &[])?;

    Ok(())
}

fn rollup_minutes(client: &mut SpiClient<'_>) -> Result<(), pgrx::spi::Error> {
    if !AGGREGATE_MINS.get() {
        return Ok(());
    }

    let current_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs() as i64;

    let last_min = get_rollup_val(client, "minute")?;
    let current_min = current_sec / 60;

    if last_min == 0 {
        client.update(
            &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('minute', {}) ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_min),
            None, &[]
        )?;
    } else if current_min > last_min {
        if AGGREGATE_SECS.get() {
            let start_at = last_min * 60;
            let end_at = current_min * 60;
            let query = format!(
                "INSERT INTO stat_pg_mins (metric_id, at, value) \
                 SELECT metric_id, at / 60, SUM(value) \
                 FROM stat_pg_secs \
                 WHERE at >= {} AND at < {} \
                 GROUP BY metric_id, at / 60 \
                 ORDER BY at / 60, metric_id \
                 ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_mins.value + EXCLUDED.value;",
                start_at, end_at
            );
            client.update(&query, None, &[])?;
        }
        client.update(
            &format!("UPDATE stat_pg_rollups SET last_aggregated_at = {} WHERE rollup_type = 'minute';", current_min),
            None, &[]
        )?;
    }
    Ok(())
}

fn rollup_hours(client: &mut SpiClient<'_>) -> Result<(), pgrx::spi::Error> {
    if !AGGREGATE_HOURS.get() {
        return Ok(());
    }

    let current_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs() as i64;

    let last_hour = get_rollup_val(client, "hour")?;
    let current_hour = current_sec / 3600;

    if last_hour == 0 {
        client.update(
            &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('hour', {}) ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_hour),
            None, &[]
        )?;
    } else if current_hour > last_hour {
        let minute_watermark = get_rollup_val(client, "minute")?;
        let watermark_ok = if AGGREGATE_MINS.get() {
            minute_watermark >= current_hour * 60
        } else {
            true
        };

        if watermark_ok {
            if AGGREGATE_MINS.get() {
                let start_at = last_hour * 60;
                let end_at = current_hour * 60;
                let query = format!(
                    "INSERT INTO stat_pg_hours (metric_id, at, value) \
                     SELECT metric_id, at / 60, SUM(value) \
                     FROM stat_pg_mins \
                     WHERE at >= {} AND at < {} \
                     GROUP BY metric_id, at / 60 \
                     ORDER BY at / 60, metric_id \
                     ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_hours.value + EXCLUDED.value;",
                    start_at, end_at
                );
                client.update(&query, None, &[])?;
            } else if AGGREGATE_SECS.get() {
                let start_at = last_hour * 3600;
                let end_at = current_hour * 3600;
                let query = format!(
                    "INSERT INTO stat_pg_hours (metric_id, at, value) \
                     SELECT metric_id, at / 3600, SUM(value) \
                     FROM stat_pg_secs \
                     WHERE at >= {} AND at < {} \
                     GROUP BY metric_id, at / 3600 \
                     ORDER BY at / 3600, metric_id \
                     ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_hours.value + EXCLUDED.value;",
                    start_at, end_at
                );
                client.update(&query, None, &[])?;
            }

            client.update(
                &format!("UPDATE stat_pg_rollups SET last_aggregated_at = {} WHERE rollup_type = 'hour';", current_hour),
                None, &[]
            )?;
        }
    }
    Ok(())
}

fn rollup_days(client: &mut SpiClient<'_>) -> Result<(), pgrx::spi::Error> {
    let aggregate_days = AGGREGATE_DAYS.get();
    let aggregate_30s = AGGREGATE_30S.get();

    if !aggregate_days && !aggregate_30s {
        return Ok(());
    }

    let current_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs() as i64;

    if aggregate_days {
        let last_day = get_rollup_val(client, "day")?;
        let current_day = current_sec / 86400;

        if last_day == 0 {
            client.update(
                &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('day', {}) ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_day),
                None, &[]
            )?;
        } else if current_day > last_day {
            let hour_watermark = get_rollup_val(client, "hour")?;
            let watermark_ok = if AGGREGATE_HOURS.get() {
                hour_watermark >= current_day * 24
            } else {
                true
            };

            if watermark_ok {
                if AGGREGATE_HOURS.get() {
                    let start_at = last_day * 24;
                    let end_at = current_day * 24;
                    let query = format!(
                        "INSERT INTO stat_pg_days (metric_id, at, value) \
                         SELECT metric_id, at / 24, SUM(value) \
                         FROM stat_pg_hours \
                         WHERE at >= {} AND at < {} \
                         GROUP BY metric_id, at / 24 \
                         ORDER BY at / 24, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_days.value + EXCLUDED.value;",
                        start_at, end_at
                    );
                    client.update(&query, None, &[])?;
                } else if AGGREGATE_MINS.get() {
                    let start_at = last_day * 1440;
                    let end_at = current_day * 1440;
                    let query = format!(
                        "INSERT INTO stat_pg_days (metric_id, at, value) \
                         SELECT metric_id, at / 1440, SUM(value) \
                         FROM stat_pg_mins \
                         WHERE at >= {} AND at < {} \
                         GROUP BY metric_id, at / 1440 \
                         ORDER BY at / 1440, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_days.value + EXCLUDED.value;",
                        start_at, end_at
                    );
                    client.update(&query, None, &[])?;
                } else if AGGREGATE_SECS.get() {
                    let start_at = last_day * 86400;
                    let end_at = current_day * 86400;
                    let query = format!(
                        "INSERT INTO stat_pg_days (metric_id, at, value) \
                         SELECT metric_id, at / 86400, SUM(value) \
                         FROM stat_pg_secs \
                         WHERE at >= {} AND at < {} \
                         GROUP BY metric_id, at / 86400 \
                         ORDER BY at / 86400, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_days.value + EXCLUDED.value;",
                        start_at, end_at
                    );
                    client.update(&query, None, &[])?;
                }

                client.update(
                    &format!("UPDATE stat_pg_rollups SET last_aggregated_at = {} WHERE rollup_type = 'day';", current_day),
                    None, &[]
                )?;
            }
        }
    }

    if aggregate_30s {
        let last_30d = get_rollup_val(client, "30d")?;
        let current_30d = current_sec / 2592000;

        if last_30d == 0 {
            client.update(
                &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('30d', {}) ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_30d),
                None, &[]
            )?;
        } else if current_30d > last_30d {
            let day_watermark = get_rollup_val(client, "day")?;
            let watermark_ok = if AGGREGATE_DAYS.get() {
                day_watermark >= current_30d * 30
            } else {
                true
            };

            if watermark_ok {
                if AGGREGATE_DAYS.get() {
                    let start_at = last_30d * 30;
                    let end_at = current_30d * 30;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 30, SUM(value) \
                         FROM stat_pg_days \
                         WHERE at >= {} AND at < {} \
                         GROUP BY metric_id, at / 30 \
                         ORDER BY at / 30, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;",
                        start_at, end_at
                    );
                    client.update(&query, None, &[])?;
                } else if AGGREGATE_HOURS.get() {
                    let start_at = last_30d * 720;
                    let end_at = current_30d * 720;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 720, SUM(value) \
                         FROM stat_pg_hours \
                         WHERE at >= {} AND at < {} \
                         GROUP BY metric_id, at / 720 \
                         ORDER BY at / 720, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;",
                        start_at, end_at
                    );
                    client.update(&query, None, &[])?;
                } else if AGGREGATE_MINS.get() {
                    let start_at = last_30d * 43200;
                    let end_at = current_30d * 43200;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 43200, SUM(value) \
                         FROM stat_pg_mins \
                         WHERE at >= {} AND at < {} \
                         GROUP BY metric_id, at / 43200 \
                         ORDER BY at / 43200, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;",
                        start_at, end_at
                    );
                    client.update(&query, None, &[])?;
                } else if AGGREGATE_SECS.get() {
                    let start_at = last_30d * 2592000;
                    let end_at = current_30d * 2592000;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 2592000, SUM(value) \
                         FROM stat_pg_secs \
                         WHERE at >= {} AND at < {} \
                         GROUP BY metric_id, at / 2592000 \
                         ORDER BY at / 2592000, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;",
                        start_at, end_at
                    );
                    client.update(&query, None, &[])?;
                }

                client.update(
                    &format!("UPDATE stat_pg_rollups SET last_aggregated_at = {} WHERE rollup_type = '30d';", current_30d),
                    None, &[]
                )?;
            }
        }
    }

    Ok(())
}



#[cfg(target_os = "linux")]
fn recvmmsg_sys(
    socket: &std::net::UdpSocket,
    bufs: &mut [[u8; 2048]],
    lengths: &mut [usize],
    nonblocking: bool,
) -> std::io::Result<usize> {
    use std::os::unix::io::AsRawFd;
    let fd = socket.as_raw_fd();
    let num_buffers = bufs.len();
    assert!(num_buffers <= 128, "recvmmsg_sys only supports up to 128 buffers");

    let mut iovecs = [libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 }; 128];
    let mut mmsg = [libc::mmsghdr {
        msg_hdr: libc::msghdr {
            msg_name: std::ptr::null_mut(),
            msg_namelen: 0,
            msg_iov: std::ptr::null_mut(),
            msg_iovlen: 0,
            msg_control: std::ptr::null_mut(),
            msg_controllen: 0,
            msg_flags: 0,
        },
        msg_len: 0,
    }; 128];

    for i in 0..num_buffers {
        iovecs[i].iov_base = bufs[i].as_mut_ptr() as *mut libc::c_void;
        iovecs[i].iov_len = bufs[i].len();
        mmsg[i].msg_hdr.msg_iov = &mut iovecs[i] as *mut libc::iovec;
        mmsg[i].msg_hdr.msg_iovlen = 1;
    }

    let flags = if nonblocking { libc::MSG_DONTWAIT } else { 0 };

    let res = unsafe {
        libc::recvmmsg(
            fd,
            mmsg.as_mut_ptr(),
            num_buffers as libc::c_uint,
            flags,
            std::ptr::null_mut(),
        )
    };

    if res < 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::WouldBlock {
            return Ok(0);
        }
        return Err(err);
    }

    let count = res as usize;
    for i in 0..count {
        lengths[i] = mmsg[i].msg_len as usize;
    }

    Ok(count)
}

#[cfg(target_os = "linux")]
fn recv_batch_blocking(
    socket: &std::net::UdpSocket,
    bufs: &mut [[u8; 2048]],
    lengths: &mut [usize],
) -> std::io::Result<usize> {
    recvmmsg_sys(socket, bufs, lengths, false)
}

#[cfg(target_os = "linux")]
fn recv_batch_nonblocking(
    socket: &std::net::UdpSocket,
    bufs: &mut [[u8; 2048]],
    lengths: &mut [usize],
) -> std::io::Result<usize> {
    recvmmsg_sys(socket, bufs, lengths, true)
}

#[cfg(not(target_os = "linux"))]
fn recv_batch_blocking(
    socket: &std::net::UdpSocket,
    bufs: &mut [[u8; 2048]],
    lengths: &mut [usize],
) -> std::io::Result<usize> {
    match socket.recv_from(&mut bufs[0]) {
        Ok((n, _src)) => {
            lengths[0] = n;
            Ok(1)
        }
        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(0),
        Err(e) => Err(e),
    }
}

#[cfg(not(target_os = "linux"))]
fn recv_batch_nonblocking(
    _socket: &std::net::UdpSocket,
    _bufs: &mut [[u8; 2048]],
    _lengths: &mut [usize],
) -> std::io::Result<usize> {
    // Non-blocking fallback is not used on non-Linux systems to avoid fcntl overhead
    Ok(0)
}

fn f16_to_f64(bits: u16) -> f64 {
    let sign = (bits >> 15) & 1;
    let exp = (bits >> 10) & 0x1F;
    let mant = bits & 0x3FF;

    if exp == 0 {
        if mant == 0 {
            if sign == 1 { -0.0 } else { 0.0 }
        } else {
            let sign_multiplier = if sign == 1 { -1.0 } else { 1.0 };
            sign_multiplier * (mant as f64) * 2.0f64.powi(-14 - 10)
        }
    } else if exp == 0x1F {
        if mant == 0 {
            if sign == 1 { f64::NEG_INFINITY } else { f64::INFINITY }
        } else {
            f64::NAN
        }
    } else {
        let sign_multiplier = if sign == 1 { -1.0 } else { 1.0 };
        sign_multiplier * ((1024 + mant) as f64) * 2.0f64.powi(exp as i32 - 15 - 10)
    }
}

#[inline(always)]
fn parse_packet_payload(buf: &[u8], max_id: usize, active: &mut [f64]) -> usize {
    let n = buf.len();
    if n < 1 { return 0; }

    let num_segments = buf[0] as usize;
    let mut offset = 1;
    let mut parsed_count = 0;

    for _ in 0..num_segments {
        if offset + 3 > n { break; }
        let format = buf[offset];
        let num_updates = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 1) as *const u16) } as usize;
        offset += 3;

        match format {
            0 => {
                let segment_len = num_updates * 2;
                if offset + segment_len > n { break; }
                
                let active_len = active.len();
                let mut i = 0;

                #[cfg(target_arch = "aarch64")]
                {
                    use std::arch::aarch64::*;
                    let max_id_u16 = max_id as u16;
                    let v_max = unsafe { vdupq_n_u16(max_id_u16) };
                    let v_zero = unsafe { vdupq_n_u16(0) };

                    while i + 8 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 2) as *const u16 };
                        let v_ids = unsafe { vld1q_u16(ptr) };
                        let mask_gt0 = unsafe { vcgtq_u16(v_ids, v_zero) };
                        let mask_le_max = unsafe { vcleq_u16(v_ids, v_max) };
                        let mask_valid = unsafe { vandq_u16(mask_gt0, mask_le_max) };

                        let mut ids = [0u16; 8];
                        let mut valid_flags = [0u16; 8];
                        unsafe {
                            vst1q_u16(ids.as_mut_ptr(), v_ids);
                            vst1q_u16(valid_flags.as_mut_ptr(), mask_valid);
                        }

                        for j in 0..8 {
                            if valid_flags[j] != 0 {
                                let id = ids[j] as usize;
                                if id < active_len {
                                    unsafe { *active.get_unchecked_mut(id) += 1.0; }
                                    parsed_count += 1;
                                }
                            }
                        }
                        i += 8;
                    }
                }

                #[cfg(target_arch = "x86_64")]
                {
                    use std::arch::x86_64::*;
                    while i + 8 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 2) as *const u16 };
                        let mut ids = [0u16; 8];
                        unsafe {
                            let v = _mm_loadu_si128(ptr as *const __m128i);
                            _mm_storeu_si128(ids.as_mut_ptr() as *mut __m128i, v);
                        }

                        for j in 0..8 {
                            let id = ids[j] as usize;
                            if id > 0 && id <= max_id && id < active_len {
                                unsafe { *active.get_unchecked_mut(id) += 1.0; }
                                parsed_count += 1;
                            }
                        }
                        i += 8;
                    }
                }

                while i < num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + i * 2) as *const u16) } as usize;
                    if id > 0 && id <= max_id && id < active_len {
                        unsafe { *active.get_unchecked_mut(id) += 1.0; }
                        parsed_count += 1;
                    }
                    i += 1;
                }
                offset += segment_len;
            }
            1 => {
                let segment_len = num_updates * 2;
                if offset + segment_len > n { break; }
                
                let active_len = active.len();
                let mut i = 0;

                #[cfg(target_arch = "aarch64")]
                {
                    use std::arch::aarch64::*;
                    let max_id_u16 = max_id as u16;
                    let v_max = unsafe { vdupq_n_u16(max_id_u16) };
                    let v_zero = unsafe { vdupq_n_u16(0) };

                    while i + 8 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 2) as *const u16 };
                        let v_ids = unsafe { vld1q_u16(ptr) };
                        let mask_gt0 = unsafe { vcgtq_u16(v_ids, v_zero) };
                        let mask_le_max = unsafe { vcleq_u16(v_ids, v_max) };
                        let mask_valid = unsafe { vandq_u16(mask_gt0, mask_le_max) };

                        let mut ids = [0u16; 8];
                        let mut valid_flags = [0u16; 8];
                        unsafe {
                            vst1q_u16(ids.as_mut_ptr(), v_ids);
                            vst1q_u16(valid_flags.as_mut_ptr(), mask_valid);
                        }

                        for j in 0..8 {
                            if valid_flags[j] != 0 {
                                let id = ids[j] as usize;
                                if id < active_len {
                                    unsafe { *active.get_unchecked_mut(id) -= 1.0; }
                                    parsed_count += 1;
                                }
                            }
                        }
                        i += 8;
                    }
                }

                #[cfg(target_arch = "x86_64")]
                {
                    use std::arch::x86_64::*;
                    while i + 8 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 2) as *const u16 };
                        let mut ids = [0u16; 8];
                        unsafe {
                            let v = _mm_loadu_si128(ptr as *const __m128i);
                            _mm_storeu_si128(ids.as_mut_ptr() as *mut __m128i, v);
                        }

                        for j in 0..8 {
                            let id = ids[j] as usize;
                            if id > 0 && id <= max_id && id < active_len {
                                unsafe { *active.get_unchecked_mut(id) -= 1.0; }
                                parsed_count += 1;
                            }
                        }
                        i += 8;
                    }
                }

                while i < num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + i * 2) as *const u16) } as usize;
                    if id > 0 && id <= max_id && id < active_len {
                        unsafe { *active.get_unchecked_mut(id) -= 1.0; }
                        parsed_count += 1;
                    }
                    i += 1;
                }
                offset += segment_len;
            }
            2 => {
                let segment_len = num_updates * 3;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { *buf.as_ptr().add(offset + 2) as i8 } as f64;
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 3;
                }
            }
            3 => {
                let segment_len = num_updates * 3;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { *buf.as_ptr().add(offset + 2) } as f64;
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 3;
                }
            }
            4 => {
                let segment_len = num_updates * 4;
                if offset + segment_len > n { break; }
                
                let active_len = active.len();
                let mut i = 0;

                #[cfg(target_arch = "aarch64")]
                {
                    use std::arch::aarch64::*;
                    while i + 4 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 4) as *const u8 };
                        let v_data = unsafe { vld1q_u8(ptr) };
                        let mut chunk = [0u8; 16];
                        unsafe { vst1q_u8(chunk.as_mut_ptr(), v_data); }

                        for j in 0..4 {
                            let idx = j * 4;
                            let id = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx) as *const u16) } as usize;
                            let val = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx + 2) as *const i16) } as f64;
                            if id > 0 && id <= max_id && id < active_len {
                                unsafe { *active.get_unchecked_mut(id) += val; }
                                parsed_count += 1;
                            }
                        }
                        i += 4;
                    }
                }

                #[cfg(target_arch = "x86_64")]
                {
                    use std::arch::x86_64::*;
                    while i + 4 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 4) as *const u8 };
                        let mut chunk = [0u8; 16];
                        unsafe {
                            let v = _mm_loadu_si128(ptr as *const __m128i);
                            _mm_storeu_si128(chunk.as_mut_ptr() as *mut __m128i, v);
                        }

                        for j in 0..4 {
                            let idx = j * 4;
                            let id = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx) as *const u16) } as usize;
                            let val = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx + 2) as *const i16) } as f64;
                            if id > 0 && id <= max_id && id < active_len {
                                unsafe { *active.get_unchecked_mut(id) += val; }
                                parsed_count += 1;
                            }
                        }
                        i += 4;
                    }
                }

                while i < num_updates {
                    let base = offset + i * 4;
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(base) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(base + 2) as *const i16) } as f64;
                    if id > 0 && id <= max_id && id < active_len {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    i += 1;
                }
                offset += segment_len;
            }
            5 => {
                let segment_len = num_updates * 4;
                if offset + segment_len > n { break; }
                
                let active_len = active.len();
                let mut i = 0;

                #[cfg(target_arch = "aarch64")]
                {
                    use std::arch::aarch64::*;
                    while i + 4 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 4) as *const u8 };
                        let v_data = unsafe { vld1q_u8(ptr) };
                        let mut chunk = [0u8; 16];
                        unsafe { vst1q_u8(chunk.as_mut_ptr(), v_data); }

                        for j in 0..4 {
                            let idx = j * 4;
                            let id = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx) as *const u16) } as usize;
                            let val = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx + 2) as *const u16) } as f64;
                            if id > 0 && id <= max_id && id < active_len {
                                unsafe { *active.get_unchecked_mut(id) += val; }
                                parsed_count += 1;
                            }
                        }
                        i += 4;
                    }
                }

                #[cfg(target_arch = "x86_64")]
                {
                    use std::arch::x86_64::*;
                    while i + 4 <= num_updates {
                        let ptr = unsafe { buf.as_ptr().add(offset + i * 4) as *const u8 };
                        let mut chunk = [0u8; 16];
                        unsafe {
                            let v = _mm_loadu_si128(ptr as *const __m128i);
                            _mm_storeu_si128(chunk.as_mut_ptr() as *mut __m128i, v);
                        }

                        for j in 0..4 {
                            let idx = j * 4;
                            let id = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx) as *const u16) } as usize;
                            let val = unsafe { std::ptr::read_unaligned(chunk.as_ptr().add(idx + 2) as *const u16) } as f64;
                            if id > 0 && id <= max_id && id < active_len {
                                unsafe { *active.get_unchecked_mut(id) += val; }
                                parsed_count += 1;
                            }
                        }
                        i += 4;
                    }
                }

                while i < num_updates {
                    let base = offset + i * 4;
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(base) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(base + 2) as *const u16) } as f64;
                    if id > 0 && id <= max_id && id < active_len {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    i += 1;
                }
                offset += segment_len;
            }
            6 | 7 => {
                let segment_len = num_updates * 4;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val_bits = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 2) as *const u16) };
                    let val = f16_to_f64(val_bits);
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 4;
                }
            }
            8 => {
                let segment_len = num_updates * 6;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 2) as *const i32) } as f64;
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 6;
                }
            }
            9 => {
                let segment_len = num_updates * 6;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 2) as *const u32) } as f64;
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 6;
                }
            }
            10 | 11 => {
                let segment_len = num_updates * 6;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 2) as *const f32) } as f64;
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 6;
                }
            }
            12 => {
                let segment_len = num_updates * 10;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 2) as *const i64) } as f64;
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 10;
                }
            }
            13 => {
                let segment_len = num_updates * 10;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 2) as *const u64) } as f64;
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 10;
                }
            }
            14 | 15 => {
                let segment_len = num_updates * 10;
                if offset + segment_len > n { break; }
                
                for _ in 0..num_updates {
                    let id = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset) as *const u16) } as usize;
                    let val = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(offset + 2) as *const f64) };
                    if id > 0 && id <= max_id && id < active.len() {
                        unsafe { *active.get_unchecked_mut(id) += val; }
                        parsed_count += 1;
                    }
                    offset += 10;
                }
            }
            _ => break,
        }
    }
    parsed_count
}

#[link(name = "bpf")]
extern "C" {
    fn bpf_obj_get(pathname: *const libc::c_char) -> libc::c_int;
}

static EBPF_TOTAL_ITEMS_RECEIVED: AtomicU64 = AtomicU64::new(0);
static UDP_BATCH_COUNT: AtomicU64 = AtomicU64::new(0);
static UDP_PACKET_COUNT: AtomicU64 = AtomicU64::new(0);
static UDP_PARSE_ERRORS: AtomicU64 = AtomicU64::new(0);
static LOCK_WAIT_MICROS: AtomicU64 = AtomicU64::new(0);
static EBPF_READ_MICROS: AtomicU64 = AtomicU64::new(0);
static LAST_STAT_CPU: Mutex<(u64, u64)> = Mutex::new((0, 0));
static LAST_NET_RX_BYTES: AtomicU64 = AtomicU64::new(0);

fn get_system_cpu_times() -> (u64, u64) {
    if let Ok(content) = std::fs::read_to_string("/proc/stat") {
        if let Some(line) = content.lines().next() {
            if line.starts_with("cpu ") {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 8 {
                    let user: u64 = parts[1].parse().unwrap_or(0);
                    let nice: u64 = parts[2].parse().unwrap_or(0);
                    let system: u64 = parts[3].parse().unwrap_or(0);
                    let idle: u64 = parts[4].parse().unwrap_or(0);
                    let iowait: u64 = parts[5].parse().unwrap_or(0);
                    let irq: u64 = parts[6].parse().unwrap_or(0);
                    let softirq: u64 = parts[7].parse().unwrap_or(0);
                    let steal: u64 = parts.get(8).and_then(|p| p.parse().ok()).unwrap_or(0);

                    let idle_time = idle + iowait;
                    let total_time = user + nice + system + idle + iowait + irq + softirq + steal;
                    return (total_time, idle_time);
                }
            }
        }
    }
    (0, 0)
}

fn get_process_ram_bytes() -> f64 {
    if let Ok(content) = std::fs::read_to_string("/proc/self/status") {
        for line in content.lines() {
            if line.starts_with("VmRSS:") {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 2 {
                    if let Ok(kb) = parts[1].parse::<f64>() {
                        return kb * 1024.0;
                    }
                }
            }
        }
    }
    0.0
}

fn get_network_rx_bytes() -> u64 {
    let mut total_rx = 0u64;
    if let Ok(content) = std::fs::read_to_string("/proc/net/dev") {
        for line in content.lines().skip(2) {
            if let Some(colon_pos) = line.find(':') {
                let rest = line[colon_pos + 1..].trim();
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if !parts.is_empty() {
                    if let Ok(bytes) = parts[0].parse::<u64>() {
                        total_rx += bytes;
                    }
                }
            }
        }
    }
    total_rx
}

fn get_udp_counters() -> (u64, u64) {
    let mut rx = 0u64;
    let mut drop = 0u64;
    if let Ok(content) = std::fs::read_to_string("/proc/net/snmp") {
        for line in content.lines() {
            if line.starts_with("Udp:") {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 6 && parts[1] != "InDatagrams" {
                    rx = parts[1].parse::<u64>().unwrap_or(0);
                    drop = parts[5].parse::<u64>().unwrap_or(0);
                }
            }
        }
    }
    (rx, drop)
}

fn flush_self_monitoring_and_profiling_metrics(
    client: &mut SpiClient<'_>,
    at: i64,
    elapsed_sec: f64,
    flush_duration_ms: f64,
    flushed_rows_count: f64,
    merge_duration_ms: f64,
    merged_rows_count: f64,
    rollup_min_ms: f64,
    rollup_hour_ms: f64,
    rollup_day_ms: f64,
) -> Result<(), pgrx::spi::Error> {
    let elapsed_sec = if elapsed_sec <= 0.0 { 1.0 } else { elapsed_sec };

    let defined_metrics: f64 = client
        .select("SELECT COUNT(*) FROM stat_pg_metrics;", None, &[])?
        .first()
        .get_one::<i64>()?
        .unwrap_or(0) as f64;

    let bg_workers = WORKERS.get() as f64;

    let (curr_total, curr_idle) = get_system_cpu_times();
    let mut cpu_pct = 0.0;
    {
        let mut last_cpu = LAST_STAT_CPU.lock().unwrap();
        let (prev_total, prev_idle) = *last_cpu;
        let delta_total = curr_total.saturating_sub(prev_total);
        let delta_idle = curr_idle.saturating_sub(prev_idle);
        if delta_total > 0 {
            let delta_active = delta_total.saturating_sub(delta_idle);
            cpu_pct = (delta_active as f64 / delta_total as f64) * 100.0;
        }
        *last_cpu = (curr_total, curr_idle);
    }

    let ram_bytes = get_process_ram_bytes();

    let disk_bytes: f64 = client
        .select("SELECT pg_database_size(current_database());", None, &[])?
        .first()
        .get_one::<i64>()?
        .unwrap_or(0) as f64;

    let curr_net_rx = get_network_rx_bytes();
    let prev_net_rx = LAST_NET_RX_BYTES.swap(curr_net_rx, Ordering::Relaxed);
    let net_bits_sec = if prev_net_rx > 0 && curr_net_rx >= prev_net_rx {
        ((curr_net_rx - prev_net_rx) as f64 * 8.0) / elapsed_sec
    } else {
        0.0
    };

    let (udp_rx, udp_drop) = get_udp_counters();

    let packet_count = UDP_PACKET_COUNT.swap(0, Ordering::Relaxed) as f64;
    let batch_count = UDP_BATCH_COUNT.swap(0, Ordering::Relaxed) as f64;
    let parse_errors = UDP_PARSE_ERRORS.swap(0, Ordering::Relaxed) as f64;
    let lock_wait_us = LOCK_WAIT_MICROS.swap(0, Ordering::Relaxed) as f64;
    let ebpf_read_us = EBPF_READ_MICROS.swap(0, Ordering::Relaxed) as f64;

    let udp_packets_parsed_sec = packet_count / elapsed_sec;
    let udp_batch_size_avg = if batch_count > 0.0 { packet_count / batch_count } else { 0.0 };

    let metrics_to_record = [
        ("stat_pg.defined_metrics", defined_metrics),
        ("stat_pg.bg_workers", bg_workers),
        ("stat_pg.cpu_consumed", cpu_pct),
        ("stat_pg.ram_consumed", ram_bytes),
        ("stat_pg.disk_space_consumed", disk_bytes),
        ("stat_pg.network_bandwidth", net_bits_sec),
        ("stat_pg.udp_received", udp_rx as f64),
        ("stat_pg.udp_dropped", udp_drop as f64),
        ("stat_pg.udp_packets_parsed_sec", udp_packets_parsed_sec),
        ("stat_pg.udp_batch_size_avg", udp_batch_size_avg),
        ("stat_pg.udp_parse_errors", parse_errors),
        ("stat_pg.active_buffer_lock_wait_us", lock_wait_us),
        ("stat_pg.flush_duration_ms", flush_duration_ms),
        ("stat_pg.flushed_rows_count", flushed_rows_count),
        ("stat_pg.merge_duration_ms", merge_duration_ms),
        ("stat_pg.merged_rows_count", merged_rows_count),
        ("stat_pg.rollup_minute_duration_ms", rollup_min_ms),
        ("stat_pg.rollup_hour_duration_ms", rollup_hour_ms),
        ("stat_pg.rollup_day_duration_ms", rollup_day_ms),
        ("stat_pg.ebpf_read_duration_us", ebpf_read_us),
    ];

    let mut values_clause = Vec::new();
    for (name, val) in metrics_to_record {
        client.update(
            &format!("INSERT INTO stat_pg_metrics (name, type) VALUES ('{}', 'numeric') ON CONFLICT (name) DO NOTHING;", name),
            None, &[]
        )?;
        let id_opt: Option<i32> = client
            .select(&format!("SELECT id FROM stat_pg_metrics WHERE name = '{}';", name), None, &[])?
            .first()
            .get_one::<i32>()?;
        if let Some(id) = id_opt {
            values_clause.push(format!("({}, {}, {})", id, at, val));
        }
    }

    if !values_clause.is_empty() {
        let insert_query = format!(
            "INSERT INTO stat_pg_staging (metric_id, at, value) VALUES {};",
            values_clause.join(",")
        );
        client.update(&insert_query, None, &[])?;
    }

    Ok(())
}

fn read_ebpf_map_metrics(flush_buf: &mut [f64]) {
    let path = match CString::new("/sys/fs/bpf/metrics_map") {
        Ok(p) => p,
        Err(_) => return,
    };

    let fd = unsafe { bpf_obj_get(path.as_ptr()) };

    if fd < 0 {
        eprintln!("stat-pg: bpf_obj_get failed: {}", std::io::Error::last_os_error());
        return;
    }

    let mut percpu_vals = vec![0u64; 256];

    // Read Key 0 (Total Item Counter)
    let key_u32 = 0u32;
    let map_fd_u32 = fd as u32;
    let key_ptr = &key_u32 as *const _ as u64;
    let val_ptr = percpu_vals.as_mut_ptr() as u64;

    let mut attr_lookup = [0u8; 32];
    unsafe {
        std::ptr::copy_nonoverlapping(&map_fd_u32 as *const u32 as *const u8, attr_lookup.as_mut_ptr(), 4);
        std::ptr::copy_nonoverlapping(&key_ptr as *const u64 as *const u8, attr_lookup.as_mut_ptr().add(8), 8);
        std::ptr::copy_nonoverlapping(&val_ptr as *const u64 as *const u8, attr_lookup.as_mut_ptr().add(16), 8);
    }

    let res = unsafe {
        libc::syscall(
            libc::SYS_bpf,
            1, // BPF_MAP_LOOKUP_ELEM
            attr_lookup.as_ptr() as *const libc::c_void,
            32u32,
        )
    };

    if res == 0 {
        let items: u64 = percpu_vals.iter().cloned().fold(0u64, |a, b| a.saturating_add(b));
        if items > 0 {
            EBPF_TOTAL_ITEMS_RECEIVED.fetch_add(items, Ordering::Relaxed);

            percpu_vals.fill(0);
            let mut attr_update = [0u8; 32];
            unsafe {
                std::ptr::copy_nonoverlapping(&map_fd_u32 as *const u32 as *const u8, attr_update.as_mut_ptr(), 4);
                std::ptr::copy_nonoverlapping(&key_ptr as *const u64 as *const u8, attr_update.as_mut_ptr().add(8), 8);
                std::ptr::copy_nonoverlapping(&val_ptr as *const u64 as *const u8, attr_update.as_mut_ptr().add(16), 8);

                libc::syscall(
                    libc::SYS_bpf,
                    2, // BPF_MAP_UPDATE_ELEM
                    attr_update.as_ptr() as *const libc::c_void,
                    32u32,
                );
            }
        }
    }

    let mut total_ebpf_count = 0u64;

    for key in 1..flush_buf.len() {
        let key_u32 = key as u32;
        let map_fd_u32 = fd as u32;
        let key_ptr = &key_u32 as *const _ as u64;
        let val_ptr = percpu_vals.as_mut_ptr() as u64;

        let mut attr_lookup = [0u8; 32];
        unsafe {
            std::ptr::copy_nonoverlapping(&map_fd_u32 as *const u32 as *const u8, attr_lookup.as_mut_ptr(), 4);
            std::ptr::copy_nonoverlapping(&key_ptr as *const u64 as *const u8, attr_lookup.as_mut_ptr().add(8), 8);
            std::ptr::copy_nonoverlapping(&val_ptr as *const u64 as *const u8, attr_lookup.as_mut_ptr().add(16), 8);
        }

        let res = unsafe {
            libc::syscall(
                libc::SYS_bpf,
                1, // BPF_MAP_LOOKUP_ELEM
                attr_lookup.as_ptr() as *const libc::c_void,
                32u32,
            )
        };

        if res == 0 {
            let sum: u64 = percpu_vals.iter().cloned().fold(0u64, |a, b| a.saturating_add(b));
            if sum > 0 {
                flush_buf[key] += sum as f64;
                total_ebpf_count = total_ebpf_count.saturating_add(sum);

                percpu_vals.fill(0);
                let mut attr_update = [0u8; 32];
                unsafe {
                    std::ptr::copy_nonoverlapping(&map_fd_u32 as *const u32 as *const u8, attr_update.as_mut_ptr(), 4);
                    std::ptr::copy_nonoverlapping(&key_ptr as *const u64 as *const u8, attr_update.as_mut_ptr().add(8), 8);
                    std::ptr::copy_nonoverlapping(&val_ptr as *const u64 as *const u8, attr_update.as_mut_ptr().add(16), 8);

                    libc::syscall(
                        libc::SYS_bpf,
                        2, // BPF_MAP_UPDATE_ELEM
                        attr_update.as_ptr() as *const libc::c_void,
                        32u32,
                    );
                }
            }
        }
    }

    if total_ebpf_count > 0 {
        eprintln!("stat-pg: successfully flushed {} metrics from eBPF kernel map to database", total_ebpf_count);
    }
    unsafe { libc::close(fd); }
}

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn stat_pg_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    let worker_index = usize::from(_arg) as i32;

    let mut guard = pprof::ProfilerGuardBuilder::default()
        .frequency(99)
        .blocklist(&["libc", "libgcc", "pthread"])
        .build()
        .ok();

    let db_name = DB_NAME.get()
        .and_then(|c| c.into_string().ok())
        .unwrap_or_else(|| "postgres".to_string());
    let db_user = DB_USER.get()
        .and_then(|c| c.into_string().ok())
        .unwrap_or_else(|| "postgres".to_string());
    let bind_addr = BIND_ADDR.get()
        .and_then(|c| c.into_string().ok())
        .unwrap_or_else(|| "0.0.0.0".to_string());
    let port = PORT.get();
    let flush_sec = FLUSH_INTERVAL.get();

    BackgroundWorker::connect_worker_to_spi(Some(&db_name), Some(&db_user));

    // Load initial max ID from database to size the initial buffer
    let max_id_result = BackgroundWorker::transaction(|| {
        Spi::connect_mut(|client| {
            let table_exists: bool = client.select(
                "SELECT EXISTS (SELECT FROM pg_tables WHERE tablename = 'stat_pg_metrics');",
                None, &[]
            )?.first().get_one()?.unwrap_or(false);

            let id = if table_exists {
                client.select("SELECT COALESCE(MAX(id), 0) FROM stat_pg_metrics;", None, &[])?
                    .first()
                    .get_one::<i32>()?
                    .unwrap_or(0)
            } else {
                0
            };
            Ok::<i32, pgrx::spi::Error>(id)
        })
    });

    let max_id = max_id_result.unwrap_or(0);
    let max_valid_id = Arc::new(AtomicI32::new(max_id));
    let active_buffer = Arc::new(Mutex::new(vec![0.0; max_id as usize + 1]));

    let running = Arc::new(AtomicBool::new(true));
    let metrics_received = Arc::new(std::sync::atomic::AtomicU64::new(0));

    // Spawn UDP listener thread pool per worker process
    let num_receiver_threads = THREADS_PER_WORKER.get().max(1) as usize;
    for t_idx in 0..num_receiver_threads {
        let running_thread = running.clone();
        let active_buffer_clone = active_buffer.clone();
        let max_valid_id_clone = max_valid_id.clone();
        let metrics_received_clone = metrics_received.clone();
        let bind_addr = bind_addr.clone();

        thread::spawn(move || {
            let socket_addr = format!("{}:{}", bind_addr, port);
            let addr: std::net::SocketAddr = match socket_addr.parse() {
                Ok(a) => a,
                Err(e) => {
                    eprintln!("stat-pg: failed to parse socket address {}: {}", socket_addr, e);
                    return;
                }
            };

            let socket = match socket2::Socket::new(
                socket2::Domain::IPV4,
                socket2::Type::DGRAM,
                Some(socket2::Protocol::UDP),
            ) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("stat-pg: failed to create socket: {}", e);
                    return;
                }
            };

            let _ = socket.set_reuse_address(true);
            #[cfg(unix)]
            {
                use std::os::unix::io::AsRawFd;
                let optval: libc::c_int = 1;
                let _ = unsafe {
                    libc::setsockopt(
                        socket.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_REUSEPORT,
                        &optval as *const libc::c_int as *const libc::c_void,
                        std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                    )
                };
            }
            if let Err(e) = socket.set_recv_buffer_size(256 * 1024 * 1024) {
                eprintln!("stat-pg: failed to set UDP receive buffer size (using OS max): {}", e);
            }

            let socket = match socket.bind(&addr.into()) {
                Ok(_) => {
                    let std_sock: std::net::UdpSocket = socket.into();
                    eprintln!("stat-pg: worker {} thread {} bound UDP listener to {}", worker_index, t_idx, socket_addr);
                    std_sock
                }
                Err(e) => {
                    eprintln!("stat-pg: failed to bind UDP listener to {}: {}", socket_addr, e);
                    return;
                }
            };

            if let Err(e) = socket.set_read_timeout(Some(Duration::from_millis(100))) {
                eprintln!("stat-pg: failed to set UDP read timeout: {}", e);
                return;
            }

            let mut bufs = vec![[0u8; 2048]; 128];
            let mut lengths = vec![0; 128];

            while running_thread.load(Ordering::Relaxed) {
                match recv_batch_blocking(&socket, &mut bufs, &mut lengths) {
                    Ok(count) if count > 0 => {
                        let mut active = match active_buffer_clone.try_lock() {
                            Ok(guard) => guard,
                            Err(_) => {
                                let t0 = SystemTime::now();
                                let guard = active_buffer_clone.lock().unwrap();
                                let wait = t0.elapsed().unwrap_or_default().as_micros() as u64;
                                LOCK_WAIT_MICROS.fetch_add(wait, Ordering::Relaxed);
                                guard
                            }
                        };
                        UDP_BATCH_COUNT.fetch_add(1, Ordering::Relaxed);
                        UDP_PACKET_COUNT.fetch_add(count as u64, Ordering::Relaxed);

                        let max_id = max_valid_id_clone.load(Ordering::Relaxed) as usize;
                        let mut local_count = 0;

                        // Process the first batch
                        for i in 0..count {
                            local_count += parse_packet_payload(&bufs[i][..lengths[i]], max_id, &mut *active);
                        }

                        // Drain loop: fetch any other packets in the queue using non-blocking calls
                        loop {
                            match recv_batch_nonblocking(&socket, &mut bufs, &mut lengths) {
                                Ok(drain_count) if drain_count > 0 => {
                                    UDP_BATCH_COUNT.fetch_add(1, Ordering::Relaxed);
                                    UDP_PACKET_COUNT.fetch_add(drain_count as u64, Ordering::Relaxed);
                                    for i in 0..drain_count {
                                        local_count += parse_packet_payload(&bufs[i][..lengths[i]], max_id, &mut *active);
                                    }
                                }
                                _ => break,
                            }
                        }

                        metrics_received_clone.fetch_add(local_count as u64, Ordering::Relaxed);
                    }
                    _ => {} // Timeout or error, loop again to check running state
                }
            }
        });
    }

    let mut last_flush = SystemTime::now();
    let mut local_flush_buffer = vec![0.0; max_id as usize + 1];

    while BackgroundWorker::worker_continue() {
        if unsafe { pgrx::pg_sys::ShutdownRequestPending } != 0 {
            if let Some(g) = guard.take() {
                if let Ok(report) = g.report().build() {
                    let file_path = format!("/workspace/flamegraph_{}.svg", std::process::id());
                    if let Ok(file) = std::fs::File::create(&file_path) {
                        let _ = report.flamegraph(file);
                    }
                }
            }
            std::process::exit(0);
        }
        let now = SystemTime::now();
        let elapsed = now.duration_since(last_flush).unwrap_or(Duration::ZERO);
        if elapsed.as_secs_f64() >= flush_sec {
            let received_count = metrics_received.swap(0, Ordering::Relaxed);
            let current_max = max_valid_id.load(Ordering::Relaxed) as usize;
            
            if local_flush_buffer.len() < current_max + 1 {
                local_flush_buffer.resize(current_max + 1, 0.0);
            }

            {
                let mut active = active_buffer.lock().unwrap();
                if active.len() < current_max + 1 {
                    active.resize(current_max + 1, 0.0);
                }
                std::mem::swap(&mut *active, &mut local_flush_buffer);
            }

            // If eBPF XDP is active, aggregate BPF map values directly into local_flush_buffer (Worker 0 only)
            if worker_index == 0 {
                read_ebpf_map_metrics(&mut local_flush_buffer);
            }

            let at = now.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO).as_secs() as i64;

            if !BackgroundWorker::worker_continue() {
                break;
            }

            let result = BackgroundWorker::transaction(|| {
                Spi::connect_mut(|client| {
                    let table_exists: bool = client.select(
                        "SELECT EXISTS (SELECT FROM pg_tables WHERE tablename = 'stat_pg_metrics');",
                        None, &[]
                    )?.first().get_one()?.unwrap_or(false);

                    if !table_exists {
                        return Ok(());
                    }

                    // Enable asynchronous commits for this transaction to write at RAM speed
                    client.update("SET LOCAL synchronous_commit = off;", None, &[])?;

                    // 1. Refresh bounds by querying database max ID
                    let db_max_id: i32 = client.select(
                        "SELECT COALESCE(MAX(id), 0) FROM stat_pg_metrics;",
                        None, &[]
                    )?.first().get_one()?.unwrap_or(0);

                    max_valid_id.store(db_max_id, Ordering::Relaxed);

                    // 2. Flush slot data
                    let flushed_rows = local_flush_buffer.iter().filter(|&&v| v != 0.0).count() as f64;
                    let t_flush = SystemTime::now();
                    flush_slot(client, at, &local_flush_buffer)?;
                    let flush_ms = t_flush.elapsed().unwrap_or_default().as_secs_f64() * 1000.0;

                    let mut rollup_min_ms = 0.0;
                    let mut rollup_hour_ms = 0.0;
                    let mut rollup_day_ms = 0.0;

                    // 3. Perform parallel pipeline database tasks
                    let num_workers = WORKERS.get() as usize;

                    if worker_index == 1 % num_workers as i32 && AGGREGATE_MINS.get() {
                        let t_min = SystemTime::now();
                        rollup_minutes(client)?;
                        rollup_min_ms = t_min.elapsed().unwrap_or_default().as_secs_f64() * 1000.0;
                    }
                    if worker_index == 2 % num_workers as i32 && AGGREGATE_HOURS.get() {
                        let t_hour = SystemTime::now();
                        rollup_hours(client)?;
                        rollup_hour_ms = t_hour.elapsed().unwrap_or_default().as_secs_f64() * 1000.0;
                    }
                    if worker_index == 3 % num_workers as i32 && (AGGREGATE_DAYS.get() || AGGREGATE_30S.get()) {
                        let t_day = SystemTime::now();
                        rollup_days(client)?;
                        rollup_day_ms = t_day.elapsed().unwrap_or_default().as_secs_f64() * 1000.0;
                    }

                    if worker_index == 0 {
                        let t_merge = SystemTime::now();
                        staging_merge(client)?;
                        let merge_ms = t_merge.elapsed().unwrap_or_default().as_secs_f64() * 1000.0;

                        let _ = flush_self_monitoring_and_profiling_metrics(
                            client,
                            at,
                            elapsed.as_secs_f64(),
                            flush_ms,
                            flushed_rows,
                            merge_ms,
                            0.0,
                            rollup_min_ms,
                            rollup_hour_ms,
                            rollup_day_ms,
                        );
                    }

                    // 4. Update the total metrics processed count
                    if received_count > 0 {
                        let query = format!(
                            "INSERT INTO stat_pg_processed (worker_id, count) \
                             VALUES ({}, {}) \
                             ON CONFLICT (worker_id) \
                             DO UPDATE SET count = stat_pg_processed.count + EXCLUDED.count;",
                            worker_index, received_count
                        );
                        client.update(&query, None, &[])?;
                    }

                    Ok::<(), pgrx::spi::Error>(())
                })
            });

            if let Err(e) = result {
                log!("stat-pg SPI transaction error: {:?}", e);
            }

            // Reset local_flush_buffer to 0.0
            for val in &mut local_flush_buffer {
                *val = 0.0;
            }
            last_flush = now;
        }

        BackgroundWorker::wait_latch(Some(Duration::from_millis(50)));
    }

    // Final flush of remaining metrics in active buffer before exit
    let final_at = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO).as_secs() as i64;
    let _ = BackgroundWorker::transaction(|| {
        Spi::connect_mut(|client| {
            let _ = client.update("SET LOCAL synchronous_commit = off;", None, &[]);
            let active = active_buffer.lock().unwrap();
            let has_values = active.iter().any(|&v| v != 0.0);
            if has_values {
                if flush_slot(client, final_at, &*active).is_ok() {
                    let _ = staging_merge(client);
                }
            }
            Ok::<(), pgrx::spi::Error>(())
        })
    });

    running.store(false, Ordering::Relaxed);
    if let Some(g) = guard.take() {
        if let Ok(report) = g.report().build() {
            let file_path = format!("/workspace/flamegraph_{}.svg", std::process::id());
            if let Ok(file) = std::fs::File::create(&file_path) {
                let _ = report.flamegraph(file);
            }
        }
    }
    log!("stat-pg background worker stopped");
}

#[pg_extern]
fn stat_pg_udp_stats() -> TableIterator<'static, (name!(received, i64), name!(dropped, i64), name!(ebpf_items, i64))> {
    let mut received = 0;
    let mut dropped = 0;
    if let Ok(content) = std::fs::read_to_string("/proc/net/snmp") {
        for line in content.lines() {
            if line.starts_with("Udp:") {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 6 && parts[1] != "InDatagrams" {
                    received = parts[1].parse::<i64>().unwrap_or(0);
                    dropped = parts[5].parse::<i64>().unwrap_or(0); // RcvbufErrors
                }
            }
        }
    }
    let ebpf_items = EBPF_TOTAL_ITEMS_RECEIVED.load(Ordering::Relaxed) as i64;
    TableIterator::new(vec![(received, dropped, ebpf_items)].into_iter())
}

#[pg_extern]
fn stat_pg_self_metrics() -> TableIterator<'static, (name!(metric_name, String), name!(value, f64), name!(unit, String))> {
    let mut metrics = Vec::new();

    let mut defined_count = 0.0;
    if let Ok(res) = Spi::connect(|client| {
        let cnt: Option<i64> = client.select("SELECT COUNT(*) FROM stat_pg_metrics;", None, &[])?.first().get_one()?;
        Ok::<Option<i64>, pgrx::spi::Error>(cnt)
    }) {
        if let Some(c) = res {
            defined_count = c as f64;
        }
    }
    metrics.push(("stat_pg.defined_metrics".to_string(), defined_count, "count".to_string()));
    metrics.push(("stat_pg.bg_workers".to_string(), WORKERS.get() as f64, "workers".to_string()));

    let (total_cpu, idle_cpu) = get_system_cpu_times();
    let cpu_pct = if total_cpu > 0 {
        let active = total_cpu.saturating_sub(idle_cpu);
        (active as f64 / total_cpu as f64) * 100.0
    } else {
        0.0
    };
    metrics.push(("stat_pg.cpu_consumed".to_string(), cpu_pct, "percent".to_string()));

    let ram_bytes = get_process_ram_bytes();
    metrics.push(("stat_pg.ram_consumed".to_string(), ram_bytes, "bytes".to_string()));

    let mut db_bytes = 0.0;
    if let Ok(res) = Spi::connect(|client| {
        let sz: Option<i64> = client.select("SELECT pg_database_size(current_database());", None, &[])?.first().get_one()?;
        Ok::<Option<i64>, pgrx::spi::Error>(sz)
    }) {
        if let Some(b) = res {
            db_bytes = b as f64;
        }
    }
    metrics.push(("stat_pg.disk_space_consumed".to_string(), db_bytes, "bytes".to_string()));

    let (udp_rx, udp_drop) = get_udp_counters();
    metrics.push(("stat_pg.udp_received".to_string(), udp_rx as f64, "packets".to_string()));
    metrics.push(("stat_pg.udp_dropped".to_string(), udp_drop as f64, "packets".to_string()));

    let packet_count = UDP_PACKET_COUNT.load(Ordering::Relaxed) as f64;
    let batch_count = UDP_BATCH_COUNT.load(Ordering::Relaxed) as f64;
    let parse_errors = UDP_PARSE_ERRORS.load(Ordering::Relaxed) as f64;
    let lock_wait_us = LOCK_WAIT_MICROS.load(Ordering::Relaxed) as f64;
    let ebpf_read_us = EBPF_READ_MICROS.load(Ordering::Relaxed) as f64;
    let avg_batch = if batch_count > 0.0 { packet_count / batch_count } else { 0.0 };

    metrics.push(("stat_pg.udp_packets_parsed_sec".to_string(), packet_count, "packets".to_string()));
    metrics.push(("stat_pg.udp_batch_size_avg".to_string(), avg_batch, "packets/batch".to_string()));
    metrics.push(("stat_pg.udp_parse_errors".to_string(), parse_errors, "errors".to_string()));
    metrics.push(("stat_pg.active_buffer_lock_wait_us".to_string(), lock_wait_us, "microseconds".to_string()));
    metrics.push(("stat_pg.ebpf_read_duration_us".to_string(), ebpf_read_us, "microseconds".to_string()));

    TableIterator::new(metrics.into_iter())
}

#[pg_extern]
fn stat_pg_force_rollups() -> Result<(), pgrx::spi::Error> {
    Spi::connect_mut(|client| {
        let aggregate_secs = AGGREGATE_SECS.get();
        let aggregate_mins = AGGREGATE_MINS.get();
        let aggregate_hours = AGGREGATE_HOURS.get();
        let aggregate_days = AGGREGATE_DAYS.get();
        let aggregate_30s = AGGREGATE_30S.get();

        // 1. Truncate derived rollup tables (only tiers above the base active tier)
        let mut tables_to_truncate = Vec::new();
        if aggregate_secs && aggregate_mins {
            tables_to_truncate.push("stat_pg_mins");
        }
        if (aggregate_secs || aggregate_mins) && aggregate_hours {
            tables_to_truncate.push("stat_pg_hours");
        }
        if (aggregate_secs || aggregate_mins || aggregate_hours) && aggregate_days {
            tables_to_truncate.push("stat_pg_days");
        }
        if (aggregate_secs || aggregate_mins || aggregate_hours || aggregate_days) && aggregate_30s {
            tables_to_truncate.push("stat_pg_30s");
        }
        tables_to_truncate.push("stat_pg_rollups");

        if !tables_to_truncate.is_empty() {
            client.update(&format!("TRUNCATE {};", tables_to_truncate.join(", ")), None, &[])?;
        }

        // 2. Force Minute Rollup from stat_pg_secs
        if aggregate_mins && aggregate_secs {
            let max_sec: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_secs;", None, &[])?.first().get_one()?;
            if let Some(ms) = max_sec {
                let current_min = ms / 60 + 1;
                let query = format!(
                    "INSERT INTO stat_pg_mins (metric_id, at, value) \
                     SELECT metric_id, at / 60, SUM(value) \
                     FROM stat_pg_secs \
                     GROUP BY metric_id, at / 60 \
                     ORDER BY at / 60, metric_id \
                     ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_mins.value + EXCLUDED.value;"
                );
                client.update(&query, None, &[])?;
                client.update(
                    &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('minute', {}) \
                              ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_min),
                    None, &[]
                )?;
            }
        }

        // 3. Force Hour Rollup
        if aggregate_hours {
            if aggregate_mins {
                let max_min: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_mins;", None, &[])?.first().get_one()?;
                if let Some(mm) = max_min {
                    let current_hour = mm / 60 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_hours (metric_id, at, value) \
                         SELECT metric_id, at / 60, SUM(value) \
                         FROM stat_pg_mins \
                         GROUP BY metric_id, at / 60 \
                         ORDER BY at / 60, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_hours.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('hour', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_hour),
                        None, &[]
                    )?;
                }
            } else if aggregate_secs {
                let max_sec: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_secs;", None, &[])?.first().get_one()?;
                if let Some(ms) = max_sec {
                    let current_hour = ms / 3600 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_hours (metric_id, at, value) \
                         SELECT metric_id, at / 3600, SUM(value) \
                         FROM stat_pg_secs \
                         GROUP BY metric_id, at / 3600 \
                         ORDER BY at / 3600, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_hours.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('hour', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_hour),
                        None, &[]
                    )?;
                }
            }
        }

        // 4. Force Day Rollup
        if aggregate_days {
            if aggregate_hours {
                let max_hour: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_hours;", None, &[])?.first().get_one()?;
                if let Some(mh) = max_hour {
                    let current_day = mh / 24 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_days (metric_id, at, value) \
                         SELECT metric_id, at / 24, SUM(value) \
                         FROM stat_pg_hours \
                         GROUP BY metric_id, at / 24 \
                         ORDER BY at / 24, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_days.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('day', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_day),
                        None, &[]
                    )?;
                }
            } else if aggregate_mins {
                let max_min: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_mins;", None, &[])?.first().get_one()?;
                if let Some(mm) = max_min {
                    let current_day = mm / 1440 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_days (metric_id, at, value) \
                         SELECT metric_id, at / 1440, SUM(value) \
                         FROM stat_pg_mins \
                         GROUP BY metric_id, at / 1440 \
                         ORDER BY at / 1440, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_days.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('day', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_day),
                        None, &[]
                    )?;
                }
            } else if aggregate_secs {
                let max_sec: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_secs;", None, &[])?.first().get_one()?;
                if let Some(ms) = max_sec {
                    let current_day = ms / 86400 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_days (metric_id, at, value) \
                         SELECT metric_id, at / 86400, SUM(value) \
                         FROM stat_pg_secs \
                         GROUP BY metric_id, at / 86400 \
                         ORDER BY at / 86400, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_days.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('day', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_day),
                        None, &[]
                    )?;
                }
            }
        }

        // 5. Force 30d Rollup
        if aggregate_30s {
            if aggregate_days {
                let max_day: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_days;", None, &[])?.first().get_one()?;
                if let Some(md) = max_day {
                    let current_30d = md / 30 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 30, SUM(value) \
                         FROM stat_pg_days \
                         GROUP BY metric_id, at / 30 \
                         ORDER BY at / 30, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('30d', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_30d),
                        None, &[]
                    )?;
                }
            } else if aggregate_hours {
                let max_hour: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_hours;", None, &[])?.first().get_one()?;
                if let Some(mh) = max_hour {
                    let current_30d = mh / 720 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 720, SUM(value) \
                         FROM stat_pg_hours \
                         GROUP BY metric_id, at / 720 \
                         ORDER BY at / 720, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('30d', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_30d),
                        None, &[]
                    )?;
                }
            } else if aggregate_mins {
                let max_min: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_mins;", None, &[])?.first().get_one()?;
                if let Some(mm) = max_min {
                    let current_30d = mm / 43200 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 43200, SUM(value) \
                         FROM stat_pg_mins \
                         GROUP BY metric_id, at / 43200 \
                         ORDER BY at / 43200, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('30d', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_30d),
                        None, &[]
                    )?;
                }
            } else if aggregate_secs {
                let max_sec: Option<i64> = client.select("SELECT MAX(at) FROM stat_pg_secs;", None, &[])?.first().get_one()?;
                if let Some(ms) = max_sec {
                    let current_30d = ms / 2592000 + 1;
                    let query = format!(
                        "INSERT INTO stat_pg_30s (metric_id, at, value) \
                         SELECT metric_id, at / 2592000, SUM(value) \
                         FROM stat_pg_secs \
                         GROUP BY metric_id, at / 2592000 \
                         ORDER BY at / 2592000, metric_id \
                         ON CONFLICT (at, metric_id) DO UPDATE SET value = stat_pg_30s.value + EXCLUDED.value;"
                    );
                    client.update(&query, None, &[])?;
                    client.update(
                        &format!("INSERT INTO stat_pg_rollups (rollup_type, last_aggregated_at) VALUES ('30d', {}) \
                                  ON CONFLICT (rollup_type) DO UPDATE SET last_aggregated_at = EXCLUDED.last_aggregated_at;", current_30d),
                        None, &[]
                    )?;
                }
            }
        }

        Ok::<(), pgrx::spi::Error>(())
    })
}

// Database Integration Tests running inside live PostgreSQL
#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use pgrx::prelude::*;

    #[pg_test]
    fn test_table_insertion_and_upsert() {
        Spi::connect_mut(|client| {
            // 1. Insert metric names lookup
            client.update(
                "INSERT INTO stat_pg_metrics (id, name) VALUES (1, 'test_metric') ON CONFLICT DO NOTHING;",
                None, &[]
            ).unwrap();

            // 2. Perform aggregate flush of a slot
            let data = vec![0.0, 4.5]; // index 1 is test_metric
            crate::flush_slot(client, 1000, &data).expect("Flush slot failed");
            crate::staging_merge(client).expect("Merge failed");
            crate::rollup_minutes(client).expect("Rollup minutes failed");
            crate::rollup_hours(client).expect("Rollup hours failed");
            crate::rollup_days(client).expect("Rollup days failed");

            // Query check for seconds
            let val = client.select(
                "SELECT value::float8 FROM stat_pg_secs WHERE metric_id = 1 AND at = 1000;",
                None, &[]
            ).expect("Select failed")
            .first()
            .get_one::<f64>()
            .expect("Failed to get one")
            .expect("Expected a value");

            assert_eq!(val, 4.5);

            // Upsert (conflict update) check
            let data2 = vec![0.0, 5.5];
            crate::flush_slot(client, 1000, &data2).expect("Flush slot failed");
            crate::staging_merge(client).expect("Merge failed");
            crate::rollup_minutes(client).expect("Rollup minutes failed");
            crate::rollup_hours(client).expect("Rollup hours failed");
            crate::rollup_days(client).expect("Rollup days failed");

            // Query check again (value should be aggregated: 4.5 + 5.5 = 10.0)
            let val2 = client.select(
                "SELECT value::float8 FROM stat_pg_secs WHERE metric_id = 1 AND at = 1000;",
                None, &[]
            ).expect("Select failed")
            .first()
            .get_one::<f64>()
            .expect("Failed to get one")
            .expect("Expected a value");

            assert_eq!(val2, 10.0);

            // Negative flush (e.g. decrements) should persist and adjust existing bucket
            let data3 = vec![0.0, -3.0];
            crate::flush_slot(client, 1000, &data3).expect("Negative flush slot failed");
            crate::staging_merge(client).expect("Merge failed");

            let val3 = client.select(
                "SELECT value::float8 FROM stat_pg_secs WHERE metric_id = 1 AND at = 1000;",
                None, &[]
            ).expect("Select failed")
            .first()
            .get_one::<f64>()
            .expect("Failed to get one")
            .expect("Expected a value");

            assert_eq!(val3, 7.0);

            // Purely negative bucket on a new timestamp should also persist
            let data4 = vec![0.0, -5.0];
            crate::flush_slot(client, 1001, &data4).expect("Pure negative flush slot failed");
            crate::staging_merge(client).expect("Merge failed");

            let val4 = client.select(
                "SELECT value::float8 FROM stat_pg_secs WHERE metric_id = 1 AND at = 1001;",
                None, &[]
            ).expect("Select failed")
            .first()
            .get_one::<f64>()
            .expect("Failed to get one")
            .expect("Expected a value");

            assert_eq!(val4, -5.0);
        });
    }

    #[pg_test]
    fn test_udp_payload_parsing() {
        let mut active = vec![0.0; 20];
        let max_id = 19;
        let mut payload = Vec::new();

        // 16 segments
        payload.push(16);

        // 1. FORMAT_INC (0), ID 1
        payload.push(0);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&1u16.to_le_bytes());

        // 2. FORMAT_DEC (1), ID 2
        payload.push(1);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&2u16.to_le_bytes());

        // 3. FORMAT_INT8 (2), ID 3, value -50
        payload.push(2);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&3u16.to_le_bytes());
        payload.push(-50i8 as u8);

        // 4. FORMAT_UINT8 (3), ID 4, value 200
        payload.push(3);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&4u16.to_le_bytes());
        payload.push(200u8);

        // 5. FORMAT_INT16 (4), ID 5, value -30000
        payload.push(4);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&5u16.to_le_bytes());
        payload.extend_from_slice(&(-30000i16).to_le_bytes());

        // 6. FORMAT_UINT16 (5), ID 6, value 60000
        payload.push(5);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&6u16.to_le_bytes());
        payload.extend_from_slice(&60000u16.to_le_bytes());

        // 7. FORMAT_FLOAT16 (6), ID 7, value 15.5
        payload.push(6);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&7u16.to_le_bytes());
        payload.extend_from_slice(&0x4BC0u16.to_le_bytes());

        // 8. FORMAT_UFLOAT16 (7), ID 8, value 15.5
        payload.push(7);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&8u16.to_le_bytes());
        payload.extend_from_slice(&0x4BC0u16.to_le_bytes());

        // 9. FORMAT_INT32 (8), ID 9, value -2000000000
        payload.push(8);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&9u16.to_le_bytes());
        payload.extend_from_slice(&(-2000000000i32).to_le_bytes());

        // 10. FORMAT_UINT32 (9), ID 10, value 4000000000
        payload.push(9);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&10u16.to_le_bytes());
        payload.extend_from_slice(&4000000000u32.to_le_bytes());

        // 11. FORMAT_FLOAT32 (10), ID 11, value 123.456
        payload.push(10);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&11u16.to_le_bytes());
        payload.extend_from_slice(&123.456f32.to_le_bytes());

        // 12. FORMAT_UFLOAT32 (11), ID 12, value 123.456
        payload.push(11);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&12u16.to_le_bytes());
        payload.extend_from_slice(&123.456f32.to_le_bytes());

        // 13. FORMAT_INT64 (12), ID 13, value -9000000000000
        payload.push(12);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&13u16.to_le_bytes());
        payload.extend_from_slice(&(-9000000000000i64).to_le_bytes());

        // 14. FORMAT_UINT64 (13), ID 14, value 9000000000000
        payload.push(13);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&14u16.to_le_bytes());
        payload.extend_from_slice(&9000000000000u64.to_le_bytes());

        // 15. FORMAT_FLOAT64 (14), ID 15, value 12345.6789
        payload.push(14);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&15u16.to_le_bytes());
        payload.extend_from_slice(&12345.6789f64.to_le_bytes());

        // 16. FORMAT_UFLOAT64 (15), ID 16, value 12345.6789
        payload.push(15);
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&16u16.to_le_bytes());
        payload.extend_from_slice(&12345.6789f64.to_le_bytes());

        let count = crate::parse_packet_payload(&payload, max_id, &mut active);
        assert_eq!(count, 16);

        assert_eq!(active[1], 1.0);
        assert_eq!(active[2], -1.0);
        assert_eq!(active[3], -50.0);
        assert_eq!(active[4], 200.0);
        assert_eq!(active[5], -30000.0);
        assert_eq!(active[6], 60000.0);
        assert_eq!(active[7], 15.5);
        assert_eq!(active[8], 15.5);
        assert_eq!(active[9], -2000000000.0);
        assert_eq!(active[10], 4000000000.0);
        assert!((active[11] - 123.456).abs() < 1e-4);
        assert!((active[12] - 123.456).abs() < 1e-4);
        assert_eq!(active[13], -9000000000000.0);
        assert_eq!(active[14], 9000000000000.0);
        assert_eq!(active[15], 12345.6789);
        assert_eq!(active[16], 12345.6789);
    }

    #[pg_test]
    fn test_self_monitoring_metrics() {
        Spi::connect_mut(|client| {
            crate::flush_self_monitoring_and_profiling_metrics(
                client,
                1000,
                1.0,
                5.0,
                10.0,
                12.0,
                20.0,
                2.0,
                1.0,
                0.5,
            ).expect("Self-monitoring flush failed");

            let metric_count: i64 = client
                .select("SELECT COUNT(*) FROM stat_pg_metrics WHERE name LIKE 'stat_pg.%';", None, &[])
                .expect("Select failed")
                .first()
                .get_one::<i64>()
                .expect("Failed to get count")
                .expect("Expected count");

            assert!(metric_count >= 15);

            let staging_count: i64 = client
                .select("SELECT COUNT(*) FROM stat_pg_staging;", None, &[])
                .expect("Select staging failed")
                .first()
                .get_one::<i64>()
                .expect("Failed to get count")
                .expect("Expected staging count");

            assert_eq!(staging_count, 20);

            crate::staging_merge(client).expect("Merge failed");

            let secs_count: i64 = client
                .select("SELECT COUNT(*) FROM stat_pg_secs WHERE at = 1000;", None, &[])
                .expect("Select secs failed")
                .first()
                .get_one::<i64>()
                .expect("Failed to get count")
                .expect("Expected secs count");

            assert_eq!(secs_count, 20);
        });
    }

    #[pg_test]
    fn test_skip_aggregate_secs() {
        Spi::connect_mut(|client| {
            client.update("SET stat_pg.aggregate_secs = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_mins = on;", None, &[]).unwrap();

            client.update(
                "INSERT INTO stat_pg_metrics (id, name) VALUES (10, 'metric_skip_secs') ON CONFLICT DO NOTHING;",
                None, &[]
            ).unwrap();

            let mut data = vec![0.0; 11];
            data[10] = 4.5;
            crate::flush_slot(client, 1000, &data).expect("Flush slot failed");
            crate::staging_merge(client).expect("Merge failed");

            // Verify stat_pg_secs is skipped (0 rows)
            let secs_count: i64 = client
                .select("SELECT COUNT(*) FROM stat_pg_secs WHERE metric_id = 10;", None, &[])
                .expect("Select secs failed")
                .first()
                .get_one::<i64>()
                .expect("Failed to get count")
                .expect("Expected secs count");
            assert_eq!(secs_count, 0);

            // Verify stat_pg_mins received the data directly
            let min_val: f64 = client
                .select("SELECT value::float8 FROM stat_pg_mins WHERE metric_id = 10 AND at = 1000 / 60;", None, &[])
                .expect("Select mins failed")
                .first()
                .get_one::<f64>()
                .expect("Failed to get val")
                .expect("Expected mins value");
            assert_eq!(min_val, 4.5);

            // Additional merge (conflict update into mins)
            data[10] = 5.5;
            crate::flush_slot(client, 1000, &data).expect("Flush slot failed");
            crate::staging_merge(client).expect("Merge failed");

            let secs_count2: i64 = client
                .select("SELECT COUNT(*) FROM stat_pg_secs WHERE metric_id = 10;", None, &[])
                .expect("Select secs failed")
                .first()
                .get_one::<i64>()
                .expect("Failed to get count")
                .expect("Expected secs count");
            assert_eq!(secs_count2, 0);

            let min_val2: f64 = client
                .select("SELECT value::float8 FROM stat_pg_mins WHERE metric_id = 10 AND at = 1000 / 60;", None, &[])
                .expect("Select mins failed")
                .first()
                .get_one::<f64>()
                .expect("Failed to get val")
                .expect("Expected mins value");
            assert_eq!(min_val2, 10.0);

            // Reset GUCs
            client.update("SET stat_pg.aggregate_secs = on;", None, &[]).unwrap();
        });
    }

    #[pg_test]
    fn test_skip_aggregate_secs_and_mins() {
        Spi::connect_mut(|client| {
            client.update("SET stat_pg.aggregate_secs = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_mins = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_hours = on;", None, &[]).unwrap();

            client.update(
                "INSERT INTO stat_pg_metrics (id, name) VALUES (11, 'metric_skip_secs_mins') ON CONFLICT DO NOTHING;",
                None, &[]
            ).unwrap();

            let mut data = vec![0.0; 12];
            data[11] = 8.0;
            crate::flush_slot(client, 3600, &data).expect("Flush slot failed");
            crate::staging_merge(client).expect("Merge failed");

            // Verify secs and mins are skipped
            let secs_count: i64 = client
                .select("SELECT COUNT(*) FROM stat_pg_secs WHERE metric_id = 11;", None, &[])
                .expect("Select secs failed")
                .first()
                .get_one::<i64>()
                .expect("Failed to get count")
                .expect("Expected secs count");
            assert_eq!(secs_count, 0);

            let mins_count: i64 = client
                .select("SELECT COUNT(*) FROM stat_pg_mins WHERE metric_id = 11;", None, &[])
                .expect("Select mins failed")
                .first()
                .get_one::<i64>()
                .expect("Failed to get count")
                .expect("Expected mins count");
            assert_eq!(mins_count, 0);

            // Verify hours received the data directly
            let hour_val: f64 = client
                .select("SELECT value::float8 FROM stat_pg_hours WHERE metric_id = 11 AND at = 3600 / 3600;", None, &[])
                .expect("Select hours failed")
                .first()
                .get_one::<f64>()
                .expect("Failed to get val")
                .expect("Expected hours value");
            assert_eq!(hour_val, 8.0);

            // Reset GUCs
            client.update("SET stat_pg.aggregate_secs = on;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_mins = on;", None, &[]).unwrap();
        });
    }

    #[pg_test]
    fn test_skip_all_aggregations() {
        Spi::connect_mut(|client| {
            client.update("SET stat_pg.aggregate_secs = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_mins = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_hours = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_days = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_30s = off;", None, &[]).unwrap();

            client.update(
                "INSERT INTO stat_pg_metrics (id, name) VALUES (12, 'metric_skip_all') ON CONFLICT DO NOTHING;",
                None, &[]
            ).unwrap();

            let mut data = vec![0.0; 13];
            data[12] = 12.0;
            crate::flush_slot(client, 1000, &data).expect("Flush slot failed");
            crate::staging_merge(client).expect("Merge failed");

            // Verify none of the tables have data
            let secs: i64 = client.select("SELECT COUNT(*) FROM stat_pg_secs WHERE metric_id = 12;", None, &[]).unwrap().first().get_one::<i64>().unwrap().unwrap();
            let mins: i64 = client.select("SELECT COUNT(*) FROM stat_pg_mins WHERE metric_id = 12;", None, &[]).unwrap().first().get_one::<i64>().unwrap().unwrap();
            let hours: i64 = client.select("SELECT COUNT(*) FROM stat_pg_hours WHERE metric_id = 12;", None, &[]).unwrap().first().get_one::<i64>().unwrap().unwrap();
            let days: i64 = client.select("SELECT COUNT(*) FROM stat_pg_days WHERE metric_id = 12;", None, &[]).unwrap().first().get_one::<i64>().unwrap().unwrap();
            let d30s: i64 = client.select("SELECT COUNT(*) FROM stat_pg_30s WHERE metric_id = 12;", None, &[]).unwrap().first().get_one::<i64>().unwrap().unwrap();

            assert_eq!(secs, 0);
            assert_eq!(mins, 0);
            assert_eq!(hours, 0);
            assert_eq!(days, 0);
            assert_eq!(d30s, 0);

            // Reset GUCs
            client.update("SET stat_pg.aggregate_secs = on;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_mins = on;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_hours = on;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_days = on;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_30s = on;", None, &[]).unwrap();
        });
    }

    #[pg_test]
    fn test_force_rollups_with_skipped_levels() {
        Spi::connect_mut(|client| {
            client.update("SET stat_pg.aggregate_secs = off;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_mins = on;", None, &[]).unwrap();
            client.update("SET stat_pg.aggregate_hours = on;", None, &[]).unwrap();

            client.update(
                "INSERT INTO stat_pg_metrics (id, name) VALUES (13, 'metric_force_skip') ON CONFLICT DO NOTHING;",
                None, &[]
            ).unwrap();

            let mut data = vec![0.0; 14];
            data[13] = 15.0;
            crate::flush_slot(client, 7200, &data).expect("Flush slot failed");
            crate::staging_merge(client).expect("Merge failed");

            // mins is populated directly at 7200 / 60 = 120
            let min_before: f64 = client
                .select("SELECT value::float8 FROM stat_pg_mins WHERE metric_id = 13 AND at = 120;", None, &[])
                .expect("Select mins failed")
                .first()
                .get_one::<f64>()
                .expect("Failed to get val")
                .expect("Expected mins value");
            assert_eq!(min_before, 15.0);

            // Force rollups
            crate::stat_pg_force_rollups().expect("Force rollups failed");

            // Verify mins is preserved and hours is populated from mins
            let min_after: f64 = client
                .select("SELECT value::float8 FROM stat_pg_mins WHERE metric_id = 13 AND at = 120;", None, &[])
                .expect("Select mins failed")
                .first()
                .get_one::<f64>()
                .expect("Failed to get val")
                .expect("Expected mins value");
            assert_eq!(min_after, 15.0);

            let hour_after: f64 = client
                .select("SELECT value::float8 FROM stat_pg_hours WHERE metric_id = 13 AND at = 120 / 60;", None, &[])
                .expect("Select hours failed")
                .first()
                .get_one::<f64>()
                .expect("Failed to get val")
                .expect("Expected hours value");
            assert_eq!(hour_after, 15.0);

            // Reset GUCs
            client.update("SET stat_pg.aggregate_secs = on;", None, &[]).unwrap();
        });
    }
}



#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    #[must_use]
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}
