use std::{
    io,
    net::IpAddr,
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, SystemTime},
};

use maxminddb::{geoip2, MaxMindDbError, Reader};
use metrics::counter;
use tokio::sync::watch;

use crate::{
    constants::{GEOIP_RELOAD_CHECK_SECS, SECONDS_PER_DAY},
    telemetry,
    time::unix_now,
};

type CityReader = Reader<Vec<u8>>;

#[derive(Debug, Default, Clone)]
pub struct Location {
    latitude: f64,
    longitude: f64,
    country_code: String,
}

impl Location {
    pub fn new(latitude: f64, longitude: f64, country_code: String) -> Self {
        Self {
            latitude,
            longitude,
            country_code,
        }
    }

    pub fn get_latitude(&self) -> f64 {
        self.latitude
    }

    pub fn get_longitude(&self) -> f64 {
        self.longitude
    }

    pub fn get_country_code(&self) -> String {
        self.country_code.clone()
    }

    fn to_geoutils_location(&self) -> geoutils::Location {
        geoutils::Location::new(self.latitude, self.longitude)
    }

    pub fn distance_to(&self, other: Location) -> f64 {
        let current = self.to_geoutils_location();
        let other = other.to_geoutils_location();

        current.haversine_distance_to(&other).meters()
    }

    pub fn is_near(&self, other: Location, max_distance: f64) -> bool {
        let distance = self.distance_to(other);

        distance <= max_distance
    }
}

#[derive(Debug, Clone, Default)]
pub struct GeoipDatabase {
    reader: Arc<watch::Sender<Option<Arc<CityReader>>>>,
}

impl GeoipDatabase {
    pub fn open(path: PathBuf) -> Self {
        let database = Self::default();
        let mut file = DatabaseFile::new(path);
        file.reload_if_changed(&database);

        let watched = database.clone();
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(GEOIP_RELOAD_CHECK_SECS));
            file.reload_if_changed(&watched);
        });

        database
    }

    pub fn locate(&self, ip: IpAddr) -> Location {
        let Some(reader) = self.reader.borrow().clone() else {
            return Location::default();
        };

        read_location(&reader, ip.to_canonical()).unwrap_or_else(|err| {
            counter!(telemetry::GEOIP_FAILURES_TOTAL).increment(1);
            tracing::warn!("GeoIP lookup failed: {}", err);
            Location::default()
        })
    }
}

fn read_location(reader: &CityReader, ip: IpAddr) -> Result<Location, MaxMindDbError> {
    let Some(city) = reader.lookup(ip)?.decode::<geoip2::City>()? else {
        return Ok(Location::default());
    };

    let (latitude, longitude) = city
        .location
        .latitude
        .zip(city.location.longitude)
        .unwrap_or_default();
    let country_code = city.country.iso_code.unwrap_or_default().to_string();

    Ok(Location::new(latitude, longitude, country_code))
}

struct DatabaseFile {
    path: PathBuf,
    loaded: Option<SystemTime>,
    last_error: Option<String>,
}

impl DatabaseFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            loaded: None,
            last_error: None,
        }
    }

    fn reload_if_changed(&mut self, database: &GeoipDatabase) {
        match self.read_if_changed() {
            Ok(None) => {}
            Ok(Some(reader)) => {
                let metadata = reader.metadata();
                let age_days = (unix_now() - metadata.build_epoch as i64) / SECONDS_PER_DAY;

                tracing::info!(
                    "GeoIP database loaded ({}, built {} days ago)",
                    metadata.database_type,
                    age_days
                );

                if !metadata.database_type.contains("City") {
                    tracing::warn!("GeoIP needs a City database");
                }

                database.reader.send_replace(Some(Arc::new(reader)));
                self.last_error = None;
            }
            Err(err) => {
                let err = err.to_string();

                if self.last_error.as_ref() != Some(&err) {
                    tracing::warn!(
                        "GeoIP database not loaded from {}: {}",
                        self.path.display(),
                        err
                    );
                    self.last_error = Some(err);
                }
            }
        }
    }

    fn read_if_changed(&mut self) -> io::Result<Option<CityReader>> {
        let modified = std::fs::metadata(&self.path)?.modified()?;

        if self.loaded == Some(modified) {
            self.last_error = None;
            return Ok(None);
        }

        let reader = Reader::open_readfile(&self.path).map_err(io::Error::other)?;
        self.loaded = Some(modified);

        Ok(Some(reader))
    }
}
