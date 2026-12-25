use anyhow::{Context, Result};
use csv::Writer;
use lonlat_bng::convert_osgb36_to_ll;
use osmpbfreader::{OsmPbfReader, objects::OsmObj};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Cursor, Read};
use time::Date;
use zip::ZipArchive;

// --- Configuration ---
const AUTH_URL: &str = "https://opendata.nationalrail.co.uk/authenticate";
const TIMETABLE_URL: &str = "https://opendata.nationalrail.co.uk/api/staticfeeds/3.0/timetable";
const FARES_URL: &str = "https://opendata.nationalrail.co.uk/api/staticfeeds/2.0/fares";
const OSM_CRS_URL: &str = "https://github.com/catenarytransit/osm-filter/releases/download/latest/crs-networkrail.osm.pbf";

// --- Data Structures ---

#[derive(Deserialize)]
struct AuthResponse {
    token: String,
}

#[derive(Debug, Serialize, Clone, PartialEq, Eq, Hash)]
struct Agency {
    agency_id: String,
    agency_name: String,
    agency_url: String,
    agency_timezone: String,
}

#[derive(Debug, Serialize)]
struct Stop {
    stop_id: String,
    stop_name: String,
    stop_lat: f64,
    stop_lon: f64,
}

#[derive(Debug, Serialize)]
struct Route {
    route_id: String,
    agency_id: String,
    route_short_name: String,
    route_long_name: String,
    route_type: u8,
    route_color: String,
    route_text_color: String,
}

#[derive(Debug, Serialize)]
struct Trip {
    route_id: String,
    service_id: String,
    trip_id: String,
    trip_headsign: String,
    #[serde(rename = "trip_short_name")]
    trip_short_name: String,
}

#[derive(Debug, Serialize)]
struct StopTime {
    trip_id: String,
    arrival_time: String,
    departure_time: String,
    stop_id: String,
    stop_sequence: u32,
}

#[derive(Debug, Serialize)]
struct Calendar {
    service_id: String,
    monday: u8,
    tuesday: u8,
    wednesday: u8,
    thursday: u8,
    friday: u8,
    saturday: u8,
    sunday: u8,
    start_date: String,
    end_date: String,
}

#[derive(Debug, Serialize)]
struct Association {
    base_uid: String,
    assoc_uid: String,
    start_date: String,
    end_date: String,
    days_run: String,
    category: String,
    location: String,
    assoc_type: String,
    stp_indicator: String,
}

struct ParsedStation {
    tiploc: String,
    name: String,
    lat: f64,
    lon: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Rail = 2,
    Bus = 3,
    Ferry = 4,
}

impl Mode {
    fn from_bs(line: &str) -> Self {
        // CIF Basic Schedule columns 30 (status) and 31–32 (category).
        match line.get(29..30) {
            Some("B" | "5") => Self::Bus,
            Some("S" | "4") => Self::Ferry,
            _ => match line.get(30..32) {
                Some("BR" | "BS") => Self::Bus,
                Some("SS") => Self::Ferry,
                _ => Self::Rail,
            },
        }
    }
}

#[derive(Clone, Copy)]
struct Window {
    start: Date,
    end: Date,
    days: [u8; 7],
}

fn cif_date(s: &str) -> Result<Date> {
    anyhow::ensure!(s.len() == 6 && s.bytes().all(|c| c.is_ascii_digit()), "invalid CIF date {s}");
    Ok(Date::from_calendar_date(
        2000 + s[..2].parse::<i32>()?,
        time::Month::try_from(s[2..4].parse::<u8>()?)?,
        s[4..].parse()?,
    )?)
}

fn ymd(date: Date) -> String {
    format!("{:04}{:02}{:02}", date.year(), date.month() as u8, date.day())
}

impl Window {
    fn dates(self) -> impl Iterator<Item = Date> {
        (self.start.to_julian_day()..=self.end.to_julian_day())
            .map(|d| Date::from_julian_day(d).unwrap())
            .filter(move |d| self.days[d.weekday().number_days_from_monday() as usize] == b'1')
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stp { Permanent, New, Overlay, Cancelled }

impl Stp {
    fn from_bs(line: &str) -> Result<Self> {
        match line.get(79..80).unwrap_or("P") {
            "P" | " " => Ok(Self::Permanent),
            "N" => Ok(Self::New),
            "O" => Ok(Self::Overlay),
            "C" => Ok(Self::Cancelled),
            other => anyhow::bail!("unknown CIF STP indicator {other}"),
        }
    }
}

impl Window {
    fn from_bs(line: &str) -> Result<Self> {
        Ok(Self {
            start: cif_date(line.get(9..15).unwrap_or(""))?,
            end: cif_date(line.get(15..21).unwrap_or(""))?,
            days: line.get(21..28).unwrap_or("").as_bytes().try_into()?,
        })
    }

    fn contains(self, date: Date) -> bool {
        date >= self.start && date <= self.end &&
            self.days[date.weekday().number_days_from_monday() as usize] == b'1'
    }
}

// Index only short-term overrides, not expanded daily trips. Pre-scan every MCA
// member before writing anything so cancellation and overlay record order is immaterial.
#[derive(Default)]
struct Overrides(HashMap<String, Vec<(Stp, Window)>>);

impl Overrides {
    fn scan(&mut self, reader: impl Read) -> Result<()> {
        for line in BufReader::new(reader).lines() {
            let line = line?;
            if !line.starts_with("BS") { continue; }
            let stp = Stp::from_bs(&line)?;
            if matches!(stp, Stp::Overlay | Stp::Cancelled) {
                let uid = line.get(3..9).context("missing CIF UID")?;
                self.0.entry(uid.to_owned()).or_default()
                    .push((stp, Window::from_bs(&line)?));
            }
        }
        Ok(())
    }

    fn runs(&self, uid: &str, stp: Stp, date: Date) -> bool {
        stp != Stp::Cancelled && !self.0.get(uid).is_some_and(|windows|
            windows.iter().any(|&(other, window)| {
                let suppresses = matches!((stp, other),
                    (Stp::Permanent, Stp::Overlay | Stp::Cancelled) |
                    (Stp::Overlay, Stp::Cancelled));
                suppresses && window.contains(date)
            }))
    }
}

struct Schedule {
    trip: Trip,
    uid: String,
    windows: Vec<(Stp, Window)>,
}

#[derive(Default)]
struct Schedules {
    // Exact keys decide equality. The fingerprint only names the output row.
    index: HashMap<Vec<u8>, usize>,
    rows: Vec<Schedule>,
    ids: HashSet<String>,
    overrides: Overrides,
}

impl Schedules {
    fn register(&mut self, trip: &TripState, route: &str) -> Result<Option<String>> {
        if !trip.calendar.dates().any(|date| self.overrides.runs(&trip.uid, trip.stp, date)) {
            return Ok(None);
        }
        // Stop IDs and normalized times are in sequence order. No service dates
        // or STP indicators participate in the passenger-visible schedule.
        let mut key = serde_json::to_vec(&(
            &trip.uid, route, &trip.dest_name, &trip.train_identity,
        ))?;
        for stop in &trip.stops {
            key.push(0);
            key.extend_from_slice(stop.stop_id.as_bytes());
            key.push(0);
            key.extend_from_slice(stop.arrival_time.as_bytes());
            key.push(0);
            key.extend_from_slice(stop.departure_time.as_bytes());
        }
        if let Some(&idx) = self.index.get(&key) {
            self.rows[idx].windows.push((trip.stp, trip.calendar));
            return Ok(None);
        }

        // Fixed FNV-1a keeps IDs independent of input order and Rust hash seeds.
        let hash = key.iter().fold(0xcbf29ce484222325u64, |h, &b| {
            (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
        });
        let id = Self::schedule_id(&mut self.ids, &trip.uid, hash)?;
        self.index.insert(key, self.rows.len());
        self.rows.push(Schedule {
            trip: Trip {
                route_id: route.to_owned(),
                service_id: String::new(),
                trip_id: id.clone(),
                trip_headsign: trip.dest_name.clone(),
                trip_short_name: trip.train_identity.clone(),
            },
            uid: trip.uid.clone(),
            windows: vec![(trip.stp, trip.calendar)],
        });
        Ok(Some(id))
    }

    fn schedule_id(ids: &mut HashSet<String>, uid: &str, hash: u64) -> Result<String> {
        // Darwin indexes by UID. Only variants of the same UID compete for a suffix.
        let short = format!("{uid}_{:08x}", hash >> 32);
        if ids.insert(short.clone()) {
            return Ok(short);
        }
        let id = format!("{uid}_{hash:016x}");
        anyhow::ensure!(ids.insert(id.clone()), "trip ID collision: {id}");
        Ok(id)
    }

    fn write<W: std::io::Write>(
        self,
        trips: &mut Writer<W>,
        cal: &mut Writer<W>,
        exceptions: &mut Writer<W>,
    ) -> Result<()> {
        let input: usize = self.rows.iter().map(|s| s.windows.len()).sum();
        println!("CIF schedules: {input}, unique trips: {}, merged: {}", self.rows.len(), input - self.rows.len());
        exceptions.write_record(["service_id", "date", "exception_type"])?;
        drop(self.index);
        drop(self.ids);
        // Only the complete union of operating dates determines service identity.
        let mut services = HashMap::<Vec<Date>, usize>::new();
        for mut row in self.rows {
            // Expand only one schedule at a time, including overlapping windows.
            let mut dates: Vec<_> = row.windows.into_iter().flat_map(|(stp, window)| {
                let uid = &row.uid;
                let overrides = &self.overrides;
                window.dates().filter(move |&date| overrides.runs(uid, stp, date))
            }).collect();
            dates.sort_unstable();
            dates.dedup();
            anyhow::ensure!(!dates.is_empty(), "schedule emitted without operating dates");
            let next_id = services.len() + 1;
            let stored = match services.entry(dates) {
                std::collections::hash_map::Entry::Occupied(existing) => {
                    row.trip.service_id = existing.get().to_string();
                    trips.serialize(row.trip)?;
                    continue;
                }
                std::collections::hash_map::Entry::Vacant(new) => {
                    new.insert_entry(next_id)
                }
            };
            row.trip.service_id = next_id.to_string();
            trips.serialize(&row.trip)?;
            let dates = stored.key();
            let start = dates[0];
            let end = *dates.last().unwrap();
            let mut active = [0; 7];
            let mut total = [0; 7];
            let span = Window { start, end, days: *b"1111111" };
            let weekday = |d: Date| d.weekday().number_days_from_monday() as usize;
            for &d in dates {
                active[weekday(d)] += 1;
            }
            for d in span.dates() {
                total[weekday(d)] += 1;
            }
            // Choose each weekly flag to minimize additions and removals.
            let mut flags = [0u8; 7];
            for i in 0..7 {
                flags[i] = u8::from(active[i] > 0 && 2 * active[i] >= total[i]);
            }
            let mut actual = dates.iter().copied().peekable();
            for d in span.dates() {
                let runs = actual.next_if_eq(&d).is_some();
                if runs != (flags[weekday(d)] == 1) {
                    exceptions.write_record([
                        row.trip.service_id.as_str(),
                        &ymd(d),
                        if runs { "1" } else { "2" },
                    ])?;
                }
            }
            cal.serialize(Calendar {
                service_id: row.trip.service_id,
                monday: flags[0],
                tuesday: flags[1],
                wednesday: flags[2],
                thursday: flags[3],
                friday: flags[4],
                saturday: flags[5],
                sunday: flags[6],
                start_date: ymd(start),
                end_date: ymd(end),
            })?;
        }
        println!("Unique service calendars: {}", services.len());
        Ok(())
    }
}

struct TripState {
    mode: Mode,
    stp: Stp,
    calendar: Window,
    uid: String,
    atoc_code: String,
    train_identity: String,
    origin_name: String,
    dest_name: String,
    stops: Vec<StopTime>,
}

// --- Authentication ---

fn authenticate(username: &str, password: &str) -> Result<String> {
    println!("Authenticating with NRDP...");
    let client = reqwest::blocking::Client::new();
    let params = [("username", username), ("password", password)];

    let res = client
        .post(AUTH_URL)
        .form(&params)
        .send()
        .context("Failed to send authentication request")?;

    if !res.status().is_success() {
        let status = res.status();
        let text = res.text().unwrap_or_default();
        anyhow::bail!("Authentication failed ({}): {}", status, text);
    }

    let auth_data: AuthResponse = res.json().context("Failed to parse auth JSON")?;
    println!("Authentication successful.");
    Ok(auth_data.token)
}

// --- Main Execution ---

fn main() -> Result<()> {
    let username = std::env::var("NR_USERNAME").expect("NR_USERNAME must be set");
    let password = std::env::var("NR_PASSWORD").expect("NR_PASSWORD must be set");

    let output_dir = "./gtfs_output";
    fs::create_dir_all(output_dir)?;

    // 1. Download and Parse OSM CRS Data
    println!("Downloading OSM CRS Data from {}...", OSM_CRS_URL);
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .build()?;

    // We save PBF to disk temporarily because OsmPbfReader prefers a File or Seekable stream
    let pbf_path = format!("{}/stations.pbf", output_dir);
    let mut pbf_file = File::create(&pbf_path)?;
    let mut pbf_resp = client.get(OSM_CRS_URL).send()?;
    pbf_resp.copy_to(&mut pbf_file)?;

    println!("Parsing OSM PBF...");
    let osm_crs_map = parse_osm_crs(&pbf_path)?;
    println!("Loaded {} stations from OSM.", osm_crs_map.len());

    // 2. Authenticate
    let token = authenticate(&username, &password)?;

    // 3. Download and Parse Fares Feed (For TOC Names)
    println!("Downloading Fares Feed from {}...", FARES_URL);
    let fares_resp = client
        .get(FARES_URL)
        .header("X-Auth-Token", &token)
        .send()
        .context("Failed to download fares feed")?
        .bytes()?;

    let mut fares_archive = ZipArchive::new(Cursor::new(fares_resp))?;
    let mut toc_map: HashMap<String, String> = HashMap::new();

    for i in 0..fares_archive.len() {
        let mut file = fares_archive.by_index(i)?;
        if file.name().ends_with(".TOC") {
            println!("Processing Fares TOC File: {}", file.name());
            parse_fares_toc(&mut file, &mut toc_map)?;
        }
    }

    // 4. Download and Parse Timetable Feed
    println!("Downloading Timetable Feed from {}...", TIMETABLE_URL);
    let tt_resp = client
        .get(TIMETABLE_URL)
        .header("X-Auth-Token", &token)
        .send()
        .context("Failed to download timetable feed")?
        .bytes()?;

    let mut tt_archive = ZipArchive::new(Cursor::new(tt_resp))?;
    let mut tiploc_map: HashMap<String, ParsedStation> = HashMap::new();

    // 4a. Process Stations (MSN)
    for i in 0..tt_archive.len() {
        let mut file = tt_archive.by_index(i)?;
        if file.name().ends_with(".MSN") {
            println!("Processing Station File: {}", file.name());
            parse_msn(&mut file, &mut tiploc_map, &osm_crs_map)?;
        }
    }

    // 5. Initialize CSV Writers
    let mut stops_writer = Writer::from_path(format!("{}/stops.txt", output_dir))?;
    let mut trips_writer = Writer::from_path(format!("{}/trips.txt", output_dir))?;
    let mut st_writer = Writer::from_path(format!("{}/stop_times.txt", output_dir))?;
    let mut cal_writer = Writer::from_path(format!("{}/calendar.txt", output_dir))?;
    let mut routes_writer = Writer::from_path(format!("{}/routes.txt", output_dir))?;
    let mut agency_writer = Writer::from_path(format!("{}/agency.txt", output_dir))?;
    let mut assoc_writer = Writer::from_path(format!("{}/associations.txt", output_dir))?;

    // Write Stops
    for station in tiploc_map.values() {
        stops_writer.serialize(Stop {
            stop_id: station.tiploc.clone(),
            stop_name: station.name.clone(),
            stop_lat: station.lat,
            stop_lon: station.lon,
        })?;
    }

    let mut agencies: HashSet<Agency> = HashSet::new();
    let mut routes: HashMap<String, Route> = HashMap::new();

    let mut schedules = Schedules::default();
    let mut exceptions = Writer::from_path(format!("{}/calendar_dates.txt", output_dir))?;
    // Pre-scan all files before writing stop_times, including cancellations
    // that have no location records or that appear in a different MCA member.
    for i in 0..tt_archive.len() {
        let mut file = tt_archive.by_index(i)?;
        if file.name().ends_with(".MCA") {
            schedules.overrides.scan(&mut file)?;
        }
    }
    // 4b. Process Timetable (MCA)
    for i in 0..tt_archive.len() {
        let mut file = tt_archive.by_index(i)?;
        if file.name().ends_with(".MCA") {
            println!("Processing Timetable File: {}", file.name());
            parse_mca(
                &mut file,
                &mut st_writer,
                &mut schedules,
                &mut assoc_writer,
                &tiploc_map,
                &mut agencies,
                &mut routes,
                &toc_map,
            )?;
        }
    }

    schedules.write(&mut trips_writer, &mut cal_writer, &mut exceptions)?;
    trips_writer.flush()?;
    exceptions.flush()?;
    cal_writer.flush()?;

    // Write aggregated Agencies and Routes
    for agency in agencies {
        agency_writer.serialize(agency)?;
    }
    for route in routes.values() {
        routes_writer.serialize(route)?;
    }

    println!("Conversion complete.");
    Ok(())
}

// --- Parsing Logic ---

/// Parse OSM PBF to get CRS -> Lat/Lon map
fn parse_osm_crs(path: &str) -> Result<HashMap<String, (f64, f64)>> {
    let file = File::open(path)?;
    let mut reader = OsmPbfReader::new(file);
    let mut map = HashMap::new();

    for obj in reader.iter().flatten() {
        if let OsmObj::Node(node) = obj {
            // Look for ref:crs tag
            if let Some(crs) = node.tags.get("ref:crs") {
                // Some CRS might be comma separated or slight variations, taking direct 3-char match usually
                // The provided PBF is filtered for CRS, so we trust it.
                // We store the lat/lon directly from the node.
                map.insert(crs.to_string(), (node.lat(), node.lon()));
            }
        }
    }
    Ok(map)
}

fn parse_fares_toc<R: Read>(reader: &mut R, map: &mut HashMap<String, String>) -> Result<()> {
    let buf_reader = BufReader::new(reader);
    for line in buf_reader.lines().flatten() {
        if line.starts_with('T') {
            let id = line.get(1..3).unwrap_or("").trim().to_string();
            let name = line.get(3..33).unwrap_or("").trim().to_string();
            if !id.is_empty() && !name.is_empty() {
                map.insert(id, name);
            }
        }
    }
    Ok(())
}

/// Parse Master Station Names
/// Prioritizes OSM coordinates if CRS matches, otherwise falls back to OSGB36 conversion
// Broad British Isles bounds for this domestic feed, including island services.
fn valid_location((lat, lon): (f64, f64)) -> bool {
    (49.8..=61.0).contains(&lat) && (-11.0..=2.1).contains(&lon)
}

fn msn_location(line: &str) -> Option<(f64, f64)> {
    // RSPS5046 §5.13. The leading 1 and 6 encode the grid origin.
    let east = line.get(52..57)?.parse::<u32>().ok()?.checked_sub(10000)?;
    let north = line.get(58..63)?.parse::<u32>().ok()?.checked_sub(60000)?;
    if east > 7000 || north > 12500 || (east, north) == (0, 0) {
        return None;
    }
    let (lon, lat) = convert_osgb36_to_ll(f64::from(east * 100), f64::from(north * 100)).ok()?;
    valid_location((lat, lon)).then_some((lat, lon))
}

fn parse_msn<R: Read>(
    reader: &mut R,
    map: &mut HashMap<String, ParsedStation>,
    osm_lookup: &HashMap<String, (f64, f64)>,
) -> Result<()> {
    let buf_reader = BufReader::new(reader);
    let mut invalid = 0;
    for line in buf_reader.lines().flatten() {
        if line.starts_with('A') {
            // RSPS5046 Page 33
            // Name: 6-31 (0-based 5..31)
            let name = line.get(5..31).unwrap_or("").trim().to_string();
            // TIPLOC: 37-43 (0-based 36..43)
            let tiploc = line.get(36..43).unwrap_or("").trim().to_string();
            // CRS Code: 50-52 (0-based 49..52)
            let crs = line.get(49..52).unwrap_or("").trim().to_string();

            let osm = osm_lookup.get(&crs).copied().filter(|&point| {
                !crs.is_empty() && valid_location(point)
            });
            let Some((lat, lon)) = osm.or_else(|| msn_location(&line)) else {
                invalid += 1;
                continue;
            };

            if !tiploc.is_empty() {
                map.insert(
                    tiploc.clone(),
                    ParsedStation {
                        tiploc,
                        name,
                        lat,
                        lon,
                    },
                );
            }
        }
    }
    println!("MSN stations skipped for invalid coordinates: {invalid}");
    Ok(())
}

fn parse_mca<R: Read, W: std::io::Write>(
    reader: &mut R,
    st_w: &mut Writer<W>,
    schedules: &mut Schedules,
    assoc_w: &mut Writer<W>,
    tiploc_map: &HashMap<String, ParsedStation>,
    agencies_set: &mut HashSet<Agency>,
    routes_map: &mut HashMap<String, Route>,
    toc_lookup: &HashMap<String, String>,
) -> Result<()> {
    let buf_reader = BufReader::new(reader);
    let mut current_trip: Option<TripState> = None;
    let mut seq_counter = 0;
    let mut counts = [0usize; 5];
    let mut skipped = 0;

    for line in buf_reader.lines() {
        let line = line?;
        if line.len() < 2 {
            continue;
        }
        let record_type = &line[0..2];

        match record_type {
            "BS" => {
                let uid = line.get(3..9).unwrap_or("").to_string();
                let train_id = line.get(32..36).unwrap_or("").trim().to_string();
                let stp = Stp::from_bs(&line)?;
                if stp == Stp::Cancelled {
                    current_trip = None;
                    continue;
                }
                let calendar = Window::from_bs(&line)?;
                if calendar.dates().next().is_none() {
                    current_trip = None;
                    continue;
                }
                current_trip = Some(TripState {
                    mode: Mode::from_bs(&line),
                    stp,
                    calendar,
                    uid,
                    atoc_code: "NR".to_string(),
                    train_identity: train_id,
                    origin_name: String::new(),
                    dest_name: String::new(),
                    stops: Vec::new(),
                });

                seq_counter = 1;
            }
            "BX" => {
                if let Some(trip) = &mut current_trip {
                    let atoc = line.get(11..13).unwrap_or("NR").trim().to_string();
                    if !atoc.is_empty() {
                        trip.atoc_code = atoc;
                    }
                }
            }
            "LO" => {
                if let Some(trip) = &mut current_trip {
                    let tiploc = line.get(2..9).unwrap_or("").trim();
                    let dep_sched = format_time(line.get(10..15).unwrap_or("00000"));
                    let dep_pub = line.get(15..19).unwrap_or("0000");

                    // Filter operational stops if necessary, currently strictly filtering on MSN existence
                    if let Some(station) = tiploc_map.get(tiploc) {
                        trip.origin_name = station.name.clone();
                        trip.stops.push(StopTime {
                            trip_id: String::new(),
                            arrival_time: dep_sched.clone(),
                            departure_time: dep_sched,
                            stop_id: tiploc.to_string(),
                            stop_sequence: seq_counter,
                        });
                        seq_counter += 1;
                    }
                }
            }
            "LI" => {
                if let Some(trip) = &mut current_trip {
                    let tiploc = line.get(2..9).unwrap_or("").trim();
                    let arr_sched = format_time(line.get(10..15).unwrap_or("00000"));
                    let dep_sched = format_time(line.get(15..20).unwrap_or("00000"));

                    let pub_arr = line.get(25..29).unwrap_or("0000");
                    let pub_dep = line.get(29..33).unwrap_or("0000");

                    // Filter operational stops: Must have public times AND exist in station map
                    if pub_arr == "0000" && pub_dep == "0000" {
                        continue;
                    }

                    if tiploc_map.contains_key(tiploc) {
                        trip.stops.push(StopTime {
                            trip_id: String::new(),
                            arrival_time: arr_sched,
                            departure_time: dep_sched,
                            stop_id: tiploc.to_string(),
                            stop_sequence: seq_counter,
                        });
                        seq_counter += 1;
                    }
                }
            }
            "LT" => {
                if let Some(trip) = &mut current_trip {
                    let tiploc = line.get(2..9).unwrap_or("").trim();
                    let arr_sched = format_time(line.get(10..15).unwrap_or("00000"));

                    if trip.stops.is_empty() || !tiploc_map.contains_key(tiploc) {
                        skipped += 1;
                        continue;
                    }
                    if let Some(station) = tiploc_map.get(tiploc) {
                        if trip.origin_name.is_empty() {
                            trip.origin_name = tiploc_map[&trip.stops[0].stop_id].name.clone();
                        }
                        trip.dest_name = station.name.clone();
                        trip.stops.push(StopTime {
                            trip_id: String::new(),
                            arrival_time: arr_sched.clone(),
                            departure_time: arr_sched,
                            stop_id: tiploc.to_string(),
                            stop_sequence: seq_counter,
                        });

                        // GTFS stop_times are relative to the trip's service day, not
                        // wall-clock dates. Once a trip crosses midnight, subsequent
                        // clock times must use extended hours (24:xx:xx, 25:xx:xx, ...).
                        normalize_stop_times_across_midnight(&mut trip.stops);

                        // Routes & Agencies
                        let agency_name = toc_lookup
                            .get(&trip.atoc_code)
                            .cloned()
                            .unwrap_or_else(|| format!("National Rail ({})", trip.atoc_code));

                        let mut route_id = format!("{}_{}", trip.atoc_code, trip.origin_name);
                        let mut route_name = format!("{} to {}", trip.origin_name, trip.dest_name);
                        let mut route_short_name = "".to_string();
                        let mut route_color = "".to_string(); // Default (or undefined)
                        let mut route_text_color = "000000".to_string(); // Default Black

                        if trip.mode == Mode::Bus {
                            route_id.push_str("_BUS");
                        } else if trip.mode == Mode::Ferry {
                            route_id.push_str("_FERRY");
                        } else {
                            if trip.atoc_code == "XR" {
                                route_id = "XR-ELIZABETH".to_string();
                                route_name = "Elizabeth line".to_string();
                                route_color = "6950a1".to_string(); // TfL Purple
                                route_text_color = "FFFFFF".to_string();
                            }

                            if trip.atoc_code == "LO" {
                                let (name, id, color) = get_lo_line_details(&trip.stops, tiploc_map);
                                if !name.is_empty() {
                                    route_id = id;
                                    route_name = name;
                                    route_color = color;
                                    route_text_color = "FFFFFF".to_string();
                                }
                            }

                            if trip.atoc_code == "GW" {
                                route_color = "0a493e".to_string();
                                route_text_color = "FFFFFF".to_string();
                            }

                            if trip.atoc_code == "GX" {
                                route_id = "GX-GATWICK".to_string();
                                route_name = "Gatwick Express".to_string();
                                route_color = "DC0A1E".to_string();
                                route_text_color = "000000".to_string();
                            }

                            if trip.atoc_code == "HX" {
                                route_id = "HX-HEATHROW".to_string();
                                route_name = "Heathrow Express".to_string();
                            }

                            if trip.atoc_code == "ME" {
                                let (name, id) = get_me_line_details(&trip.stops, tiploc_map);
                                route_id = id;
                                route_name = name;
                            }
                        }

                        agencies_set.insert(Agency {
                            agency_id: trip.atoc_code.clone(),
                            agency_name: agency_name,
                            agency_url: "http://www.nationalrail.co.uk".to_string(),
                            agency_timezone: "Europe/London".to_string(),
                        });

                        routes_map.entry(route_id.clone()).or_insert(Route {
                            route_id: route_id.clone(),
                            agency_id: trip.atoc_code.clone(),
                            route_short_name,
                            route_long_name: route_name,
                            route_type: trip.mode as u8,
                            route_color,
                            route_text_color,
                        });

                        let Some(id) = schedules.register(trip, &route_id)? else {
                            continue;
                        };
                        counts[trip.mode as usize] += 1;
                        for stop in &mut trip.stops {
                            stop.trip_id.clone_from(&id);
                            st_w.serialize(stop)?;
                        }
                    }
                }
            }
            "AA" => {
                assoc_w.serialize(Association {
                    base_uid: line.get(3..9).unwrap_or("").to_string(),
                    assoc_uid: line.get(9..15).unwrap_or("").to_string(),
                    start_date: format!("20{}", line.get(15..21).unwrap_or("")),
                    end_date: format!("20{}", line.get(21..27).unwrap_or("")),
                    days_run: line.get(27..34).unwrap_or("").to_string(),
                    category: line.get(34..36).unwrap_or("").to_string(),
                    location: line.get(37..44).unwrap_or("").trim().to_string(),
                    assoc_type: line.get(47..48).unwrap_or("").to_string(),
                    stp_indicator: line.get(79..80).unwrap_or("").to_string(),
                })?;
            }
            _ => {}
        }
    }
    println!(
        "Trips written: rail={}, bus={}, ferry={}. Skipped at terminus: {skipped}",
        counts[2], counts[3], counts[4]
    );
    Ok(())
}

fn format_time(raw: &str) -> String {
    let clean: String = raw.chars().filter(|c| c.is_numeric()).collect();
    if clean.len() >= 4 {
        format!("{}:{}:00", &clean[0..2], &clean[2..4])
    } else {
        "00:00:00".to_string()
    }
}

const SECONDS_PER_DAY: u32 = 24 * 60 * 60;

fn gtfs_time_to_seconds(time: &str) -> Option<u32> {
    let mut parts = time.split(':');
    let hours = parts.next()?.parse::<u32>().ok()?;
    let minutes = parts.next()?.parse::<u32>().ok()?;
    let seconds = parts.next()?.parse::<u32>().ok()?;

    if parts.next().is_some() || minutes >= 60 || seconds >= 60 {
        return None;
    }

    Some(hours * 60 * 60 + minutes * 60 + seconds)
}

fn seconds_to_gtfs_time(total_seconds: u32) -> String {
    let hours = total_seconds / (60 * 60);
    let minutes = (total_seconds % (60 * 60)) / 60;
    let seconds = total_seconds % 60;
    format!("{:02}:{:02}:{:02}", hours, minutes, seconds)
}

/// Convert wall-clock CIF times into monotonically increasing GTFS service-day times.
///
/// CIF repeats the clock after midnight (for example 23:59 -> 00:02), while GTFS
/// represents the latter as 24:02:00 when it belongs to the same trip/service day.
/// A trip that genuinely starts at 00:02 remains 00:02:00 because there is no earlier
/// event in that trip forcing a day rollover.
fn normalize_stop_times_across_midnight(stops: &mut [StopTime]) {
    let mut previous_seconds: Option<u32> = None;

    for stop in stops {
        for time in [&mut stop.arrival_time, &mut stop.departure_time] {
            let Some(mut current_seconds) = gtfs_time_to_seconds(time) else {
                continue;
            };

            if let Some(previous) = previous_seconds {
                if current_seconds < previous {
                    let days_to_add =
                        (previous - current_seconds + SECONDS_PER_DAY - 1) / SECONDS_PER_DAY;
                    current_seconds += days_to_add * SECONDS_PER_DAY;
                }
            }

            *time = seconds_to_gtfs_time(current_seconds);
            previous_seconds = Some(current_seconds);
        }
    }
}

fn get_lo_line_details(
    stops: &[StopTime],
    tiploc_map: &HashMap<String, ParsedStation>,
) -> (String, String, String) {
    let mut names: HashSet<String> = HashSet::new();

    for stop in stops {
        if let Some(station) = tiploc_map.get(&stop.stop_id) {
            names.insert(station.name.clone());
        }
    }

    let has = |s: &str| -> bool {
        names
            .iter()
            .any(|n| n.to_uppercase().contains(&s.to_uppercase()))
    };

    if has("GOSPEL OAK") && has("BARKING") {
        return (
            "Suffragette Line".to_string(),
            "LO-SUFFRAGETTE".to_string(),
            "008163".to_string(),
        );
    }

    if has("ROMFORD") && has("UPMINSTER") {
        return (
            "Liberty Line".to_string(),
            "LO-LIBERTY".to_string(),
            "676767".to_string(),
        );
    }

    if has("LIVERPOOL STREET") && (has("CHESHUNT") || has("ENFIELD TOWN") || has("CHINGFORD")) {
        return (
            "Weaver Line".to_string(),
            "LO-WEAVER".to_string(),
            "a90068".to_string(),
        );
    }

    if has("EUSTON") && has("WATFORD JUNCTION") {
        return (
            "Lioness Line".to_string(),
            "LO-LIONESS".to_string(),
            "f1b41c".to_string(),
        );
    }

    if has("SHOREDITCH HIGH STREET") {
        return (
            "Windrush Line".to_string(),
            "LO-WINDRUSH".to_string(),
            "dc2517".to_string(),
        );
    }

    if has("STRATFORD")
        || (has("RICHMOND") && has("WILLESDEN JUNCTION"))
        || has("CAMDEN ROAD")
        || has("HACKNEY CENTRAL")
    {
        return (
            "Mildmay Line".to_string(),
            "LO-MILDMAY".to_string(),
            "437ec1".to_string(),
        );
    }

    (
        "London Overground".to_string(),
        "LO-GENERIC".to_string(),
        "E66A1F".to_string(),
    )
}

fn get_me_line_details(
    stops: &[StopTime],
    tiploc_map: &HashMap<String, ParsedStation>,
) -> (String, String) {
    let mut names: HashSet<String> = HashSet::new();
    let mut tiplocs: HashSet<String> = HashSet::new();

    for stop in stops {
        tiplocs.insert(stop.stop_id.clone());
        if let Some(station) = tiploc_map.get(&stop.stop_id) {
            names.insert(station.name.to_uppercase());
        }
    }

    let has_name = |s: &str| -> bool { names.iter().any(|n| n.contains(&s.to_uppercase())) };

    let has_loc = |s: &str| -> bool { tiplocs.contains(s) };

    // Wirral Line
    // "Ellesmere port station has the stop id ELSMPRT"
    // "west kirby has WKIRBY"
    // "New brighton is NBTN"
    if has_loc("ELSMPRT") || has_loc("WKIRBY") || has_loc("NBTN") || has_name("CHESTER") {
        return ("Wirral line".to_string(), "ME-WIRRAL".to_string());
    }

    // Northern Line
    // Southport, Ormskirk, Kirkby, Hunts Cross
    if has_name("SOUTHPORT")
        || has_name("ORMSKIRK")
        || has_name("KIRKBY")
        || has_name("HUNTS CROSS")
    {
        return ("Northern line".to_string(), "ME-NORTHERN".to_string());
    }

    // City Line
    // Common stops: Huyton, St Helens, etc. (Heuristic fallback)
    if has_name("HUYTON")
        || has_name("ST HELENS")
        || has_name("NEWTON-LE-WILLOWS")
        || has_name("LIVERPOOL LIME STREET")
    {
        return ("City line".to_string(), "ME-CITY".to_string());
    }

    // Default
    ("Merseyrail".to_string(), "ME-GENERIC".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn airport_fallback_and_invalid_stations() {
        let row = |id: &str, grid: &str| {
            format!("A    {:31}{id:7}      EDI{grid}\n", "EDINBURGH AIRPORT BUS/TRAM")
        };
        let input = [
            row("AIRPORT", "13160E66740"),
            row("BAD", "xxxxx 66740"),
            row("ZERO", "10000 60000"),
            row("OUTSIDE", "19999 69999"),
        ].concat();
        let mut stations = HashMap::new();
        let osm = HashMap::from([("EDI".to_string(), (48.96, 4.35))]);
        parse_msn(&mut input.as_bytes(), &mut stations, &osm).unwrap();
        assert_eq!(stations.len(), 1);
        let airport = &stations["AIRPORT"];
        assert!((airport.lat - 55.95).abs() < 0.02);
        assert!((airport.lon + 3.35).abs() < 0.02);

        let osm = HashMap::from([("EDI".to_string(), (55.95, -3.36))]);
        parse_msn(&mut input.as_bytes(), &mut stations, &osm).unwrap();
        assert_eq!(stations["AIRPORT"].lon, -3.36);
    }

    #[test]
    fn cif_modes_share_origin_without_sharing_routes() {
        let mut stations = HashMap::new();
        for (id, name) in [("HAYMRKT", "HAYMARKET"), ("AIRPORT", "EDINBURGH AIRPORT BUS/TRAM")] {
            stations.insert(id.to_string(), ParsedStation {
                tiploc: id.to_string(),
                name: name.to_string(),
                lat: 55.95,
                lon: -3.3,
            });
        }

        let mut input = String::new();
        for (i, code) in ["B  ", "5  ", "PBR", "PBS", "S  ", "4  ", "PSS", "PXX", "PXX"]
            .iter().enumerate()
        {
            let origin = if i == 8 { "MISSING" } else { "HAYMRKT" };
            input.push_str(&format!(
                "BSNW0000{i}2612142612201111111 {code}0B00\nBX         SR\nLO{origin} 1934 1934\nLTAIRPORT 1950 1950\n"
            ));
        }
        let mut routes = HashMap::new();
        let mut trips = Writer::from_writer(Vec::new());
        let mut times = Writer::from_writer(Vec::new());
        let mut schedules = Schedules::default();
        let mut calendars = Writer::from_writer(Vec::new());
        parse_mca(
            &mut input.as_bytes(),
            &mut times,
            &mut schedules,
            &mut Writer::from_writer(Vec::new()),
            &stations,
            &mut HashSet::new(),
            &mut routes,
            &HashMap::new(),
        ).unwrap();
        schedules.write(&mut trips, &mut calendars, &mut Writer::from_writer(Vec::new())).unwrap();
        assert_eq!(routes.len(), 3);
        assert_eq!(routes["SR_HAYMARKET_BUS"].route_type, 3);
        assert_eq!(routes["SR_HAYMARKET_FERRY"].route_type, 4);
        assert_eq!(routes["SR_HAYMARKET"].route_type, 2);
        let csv = String::from_utf8(trips.into_inner().unwrap()).unwrap();
        assert_eq!(csv.matches("SR_HAYMARKET_BUS").count(), 4);
        assert_eq!(csv.matches("SR_HAYMARKET_FERRY").count(), 3);
        assert_eq!(csv.lines().count(), 9);
        assert!(csv.lines().skip(1).all(|line| line.split(',').nth(1) == Some("1")));
        assert_eq!(String::from_utf8(times.into_inner().unwrap()).unwrap().lines().count(), 17);
        assert_eq!(String::from_utf8(calendars.into_inner().unwrap()).unwrap().lines().count(), 2);
    }

    #[test]
    fn repeated_schedules_merge_across_files_and_keep_exact_dates() {
        let mut stations = HashMap::new();
        for id in ["ORIGIN", "DEST"] {
            stations.insert(id.to_string(), ParsedStation {
                tiploc: id.to_string(), name: id.to_string(), lat: 55.0, lon: -3.0,
            });
        }
        let mut schedules = Schedules::default();
        let mut trips = Writer::from_writer(Vec::new());
        let mut times = Writer::from_writer(Vec::new());
        let mut routes = HashMap::new();
        let mut agencies = HashSet::new();
        // Four Mondays out of five, plus a single Tuesday. Overlap on Dec 21.
        for (start, end, days, arrival) in [
            ("261214", "261221", "1000000", "0010"),
            ("261221", "261222", "1100000", "0010"),
            ("270104", "270111", "1000000", "0010"),
            ("270104", "270111", "1000000", "0011"),
            ("270104", "270111", "0000000", "0012"),
            // Same dates as the first trip, split into disjoint windows.
            ("261214", "261214", "1111111", "0013"),
            ("261221", "261222", "1111111", "0013"),
            ("270104", "270111", "1000000", "0013"),
        ] {
            let input = format!(
                "BSNA12345{start}{end}{days} PXX1A23\nLOORIGIN  2350 2350\nLTDEST    {arrival} {arrival}\n"
            );
            parse_mca(
                &mut input.as_bytes(), &mut times, &mut schedules,
                &mut Writer::from_writer(Vec::new()), &stations, &mut agencies,
                &mut routes, &HashMap::new(),
            ).unwrap();
        }

        let mut cal = Writer::from_writer(Vec::new());
        let mut exceptions = Writer::from_writer(Vec::new());
        schedules.write(&mut trips, &mut cal, &mut exceptions).unwrap();
        let csv = |w: Writer<Vec<u8>>| String::from_utf8(w.into_inner().unwrap()).unwrap();
        let trips = csv(trips);
        assert_eq!(trips.lines().count(), 4);
        assert_eq!(trips.lines().nth(3).unwrap().split(',').nth(1), Some("1"));
        let id = trips.lines().nth(1).unwrap().split(',').nth(2).unwrap();
        assert!(id.starts_with("A12345_"));
        assert_eq!(id.len(), 15);
        assert_eq!(trips.lines().nth(1).unwrap().split(',').nth(1), Some("1"));
        assert!(!id.contains("_261214_"));
        let times = csv(times);
        assert_eq!(times.lines().count(), 7);
        assert!(times.contains(&format!("{id},24:10:00")));
        assert!(times.contains("24:11:00"));
        assert_eq!(trips.lines().nth(2).unwrap().split(',').nth(1), Some("2"));
        let cal = csv(cal);
        assert_eq!(cal.lines().count(), 3);
        assert!(cal.contains("1,1,0,0,0,0,0,0,20261214,20270111"));
        let exceptions = csv(exceptions);
        assert_eq!(exceptions.lines().count(), 3);
        assert!(exceptions.contains("1,20261222,1"));
        assert!(exceptions.contains("1,20261228,2"));
    }

    #[test]
    fn cif_overrides_and_cancellations_apply_across_files_before_deduplication() {
        fn bs(uid: &str, start: &str, end: &str, days: &str, stp: char) -> String {
            let mut line = format!("BSN{uid}{start}{end}{days} PXX1A23");
            while line.len() < 79 { line.push(' '); }
            line.push(stp);
            line.push('\n');
            line
        }
        let permanent = bs("A12345", "261224", "261228", "1111111", 'P');
        let overlay = bs("A12345", "261225", "261227", "1111111", 'O');
        let cancel = bs("A12345", "261225", "261227", "0000100", 'C');
        let mut overrides = Overrides::default();
        // Deliberately scan in reverse precedence and separate files.
        overrides.scan(cancel.as_bytes()).unwrap();
        overrides.scan(permanent.as_bytes()).unwrap();
        overrides.scan(overlay.as_bytes()).unwrap();
        let date = |s| cif_date(s).unwrap();
        assert!(overrides.runs("A12345", Stp::Permanent, date("261224")));
        assert!(!overrides.runs("A12345", Stp::Permanent, date("261225")));
        assert!(!overrides.runs("A12345", Stp::Overlay, date("261225")));
        assert!(!overrides.runs("A12345", Stp::Permanent, date("261226")));
        assert!(overrides.runs("A12345", Stp::Overlay, date("261226")));
        assert!(overrides.runs("A12345", Stp::Permanent, date("261228")));
        assert!(overrides.runs("B12345", Stp::Permanent, date("261225")));
        assert!(overrides.runs("A12345", Stp::New, date("261225")));

        let mut stations = HashMap::new();
        for id in ["ORIGIN", "DEST"] {
            stations.insert(id.to_string(), ParsedStation {
                tiploc: id.to_string(), name: id.to_string(), lat: 55.0, lon: -3.0,
            });
        }
        let mut schedules = Schedules { overrides, ..Default::default() };
        let mut times = Writer::from_writer(Vec::new());
        let mut routes = HashMap::new();
        let mut agencies = HashSet::new();
        for (header, arrival) in [(permanent, "0010"), (overlay, "0011"), (cancel, "0012")] {
            let input = format!("{header}LOORIGIN  2350 2350\nLTDEST    {arrival} {arrival}\n");
            parse_mca(&mut input.as_bytes(), &mut times, &mut schedules,
                &mut Writer::from_writer(Vec::new()), &stations, &mut agencies,
                &mut routes, &HashMap::new()).unwrap();
        }
        let mut trips = Writer::from_writer(Vec::new());
        let mut calendars = Writer::from_writer(Vec::new());
        let mut exceptions = Writer::from_writer(Vec::new());
        schedules.write(&mut trips, &mut calendars, &mut exceptions).unwrap();
        let csv = |w: Writer<Vec<u8>>| String::from_utf8(w.into_inner().unwrap()).unwrap();
        assert_eq!(csv(trips).lines().count(), 3);
        assert_eq!(csv(times).lines().count(), 5);
        let cal = csv(calendars);
        assert!(cal.contains("1,1,0,0,1,0,0,0,20261224,20261228"));
        assert!(cal.contains("2,0,0,0,0,0,1,1,20261226,20261227"));
        assert_eq!(csv(exceptions).lines().count(), 1);
    }

    #[test]
    fn short_suffix_collision_uses_full_hash() {
        let mut ids = HashSet::new();
        let mut allocate = |hash| Schedules::schedule_id(&mut ids, "A12345", hash);
        assert_eq!(allocate(0x1234567800000001).unwrap(), "A12345_12345678");
        assert_eq!(allocate(0x1234567800000002).unwrap(), "A12345_1234567800000002");
        assert!(allocate(0x1234567800000002).is_err());
    }

    fn make_stop(sequence: u32, arrival: &str, departure: &str) -> StopTime {
        StopTime {
            trip_id: "test-trip".to_string(),
            arrival_time: arrival.to_string(),
            departure_time: departure.to_string(),
            stop_id: format!("STOP{}", sequence),
            stop_sequence: sequence,
        }
    }

    #[test]
    fn test_midnight_rollover_uses_extended_gtfs_hours() {
        let mut stops = vec![
            make_stop(1, "23:55:00", "23:55:00"),
            make_stop(2, "23:59:00", "00:02:00"),
            make_stop(3, "00:10:00", "00:10:00"),
        ];

        normalize_stop_times_across_midnight(&mut stops);

        assert_eq!(stops[0].arrival_time, "23:55:00");
        assert_eq!(stops[0].departure_time, "23:55:00");
        assert_eq!(stops[1].arrival_time, "23:59:00");
        assert_eq!(stops[1].departure_time, "24:02:00");
        assert_eq!(stops[2].arrival_time, "24:10:00");
        assert_eq!(stops[2].departure_time, "24:10:00");
    }

    #[test]
    fn test_early_morning_trip_does_not_get_false_day_rollover() {
        let mut stops = vec![
            make_stop(1, "00:02:00", "00:02:00"),
            make_stop(2, "00:10:00", "00:11:00"),
        ];

        normalize_stop_times_across_midnight(&mut stops);

        assert_eq!(stops[0].arrival_time, "00:02:00");
        assert_eq!(stops[0].departure_time, "00:02:00");
        assert_eq!(stops[1].arrival_time, "00:10:00");
        assert_eq!(stops[1].departure_time, "00:11:00");
    }

    #[test]
    fn test_merseyrail_wirral_line() {
        let mut tiploc_map = HashMap::new();
        tiploc_map.insert(
            "WKIRBY".to_string(),
            ParsedStation {
                tiploc: "WKIRBY".to_string(),
                name: "West Kirby".to_string(),
                lat: 0.0,
                lon: 0.0,
            },
        );

        let stops = vec![StopTime {
            trip_id: "t1".to_string(),
            arrival_time: "00:00".to_string(),
            departure_time: "00:00".to_string(),
            stop_id: "WKIRBY".to_string(),
            stop_sequence: 1,
        }];

        let (name, id) = get_me_line_details(&stops, &tiploc_map);
        assert_eq!(name, "Wirral line");
        assert_eq!(id, "ME-WIRRAL");
    }

    #[test]
    fn test_merseyrail_northern_line() {
        let mut tiploc_map = HashMap::new();
        tiploc_map.insert(
            "SOUTHPORT".to_string(),
            ParsedStation {
                tiploc: "SOUTHPORT".to_string(),
                name: "Southport".to_string(),
                lat: 0.0,
                lon: 0.0,
            },
        );

        let stops = vec![StopTime {
            trip_id: "t2".to_string(),
            arrival_time: "00:00".to_string(),
            departure_time: "00:00".to_string(),
            stop_id: "SOUTHPORT".to_string(),
            stop_sequence: 1,
        }];

        let (name, id) = get_me_line_details(&stops, &tiploc_map);
        assert_eq!(name, "Northern line");
        assert_eq!(id, "ME-NORTHERN");
    }

    #[test]
    fn test_merseyrail_city_line() {
        let mut tiploc_map = HashMap::new();
        tiploc_map.insert(
            "HUYTON".to_string(),
            ParsedStation {
                tiploc: "HUYTON".to_string(),
                name: "Huyton".to_string(),
                lat: 0.0,
                lon: 0.0,
            },
        );

        let stops = vec![StopTime {
            trip_id: "t3".to_string(),
            arrival_time: "00:00".to_string(),
            departure_time: "00:00".to_string(),
            stop_id: "HUYTON".to_string(),
            stop_sequence: 1,
        }];

        let (name, id) = get_me_line_details(&stops, &tiploc_map);
        assert_eq!(name, "City line");
        assert_eq!(id, "ME-CITY");
    }

    #[test]
    fn test_merseyrail_generic() {
        let tiploc_map = HashMap::new();
        let stops = vec![];
        let (name, id) = get_me_line_details(&stops, &tiploc_map);
        assert_eq!(name, "Merseyrail");
        assert_eq!(id, "ME-GENERIC");
    }
}
