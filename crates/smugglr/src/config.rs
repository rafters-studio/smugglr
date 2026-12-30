//! The person's config: a TOML file in smugglr's config directory.
//!
//! The file is `config.toml` in smugglr's config directory, beside its
//! memory, so everything smugglr keeps is in one place.
//!
//! Only what smugglr reads is taken from it: the tables to ignore;
//! `max_wire`, the most a first sync moves (FR-SMUGGLR-065), as bytes or text
//! with a decimal unit such as `"250 MB"`; and the steering column
//! `--sync-mode last` reads (FR-SMUGGLR-068), once for all tables
//! (`steering = "updated_at"`) or per table (`[tables.orders] steering =
//! "modified"`); and `format`, beside either, how that column's text writes a
//! date, in strftime notation (`format = "%d/%m/%Y %H:%M"`, FR-SMUGGLR-088);
//! and `graveyard`, the seconds a change is carried and a
//! delete's tombstone kept (FR-SMUGGLR-076); and `port`, the UDP port
//! smugglr mesh broadcasts and listens on, and `backpressure`, the most its
//! outbox holds, in bytes or text like `max_wire`, and `peers`, hosts a
//! mesh node announces itself to on a network that carries no broadcast
//! (FR-SMUGGLR-078); and `max_value`, the largest value a row may hold to
//! move, in bytes or text like `max_wire` (FR-SMUGGLR-071); and
//! `max_answer`, the most one answer of a service may carry, written the same
//! way, for every service or, under `[places."<address>"]`, for the one at
//! that address, in place of the limit smugglr knows of the service; a table
//! that takes more is read in pages (FR-SMUGGLR-071); and `auth_var`,
//! under `[places."<address>"]`, the name of the variable that holds that
//! libSQL service's token, or that rqlite service's name and password
//! (FR-SMUGGLR-071); and `[migratr]`, its `dir` of migrations and whether it is `safe` (FR-SMUGGLR-083). Other
//! settings are left alone, `last_sync` among them: the 2jz-gte engine reads
//! and writes it (FR-SMUGGLR-087).

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use smugglr_core::steering::{Format, Steering};
use smugglr_place::{HttpSql, Libsql, Place, Rqlite};

/// The config file's name in smugglr's config directory.
pub const FILE: &str = "config.toml";

/// What the person set in the config.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Config {
    /// Tables to ignore, beside those smugglr always ignores: names, or
    /// patterns with `*` and `?` (`ignore = ["cache_*", "sessions_tmp"]`).
    pub ignore: Vec<String>,
    /// The most bytes a first sync moves; `None` when not set.
    pub max_wire: Option<u64>,
    /// The steering columns named, for all tables and per table, and how
    /// their text writes a date.
    pub steering: Steering,
    /// The graveyard window in seconds; `None` when not set, 12 hours.
    pub graveyard: Option<u64>,
    /// The mesh's UDP port; `None` when not set, 31415.
    pub port: Option<u16>,
    /// The most bytes the mesh's outbox holds; `None` when not set, 6 MB.
    pub backpressure: Option<u64>,
    /// Peer addresses for the mesh, as written: `host` or `host:port`.
    pub peers: Vec<String>,
    /// The largest value a row may hold to move; `None` when not set, 2 MB.
    pub max_value: Option<u64>,
    /// How a service is opened.
    pub services: Services,
    /// The most a wazzup is answered with before it is too much; `None`
    /// when not set, 8 MB.
    pub mesh_wire: Option<u64>,
    /// The largest database a mesh node offers a stash of; `None` when not
    /// set, 64 MB.
    pub stash_max: Option<u64>,
    /// What `--migratr` reads.
    pub migratr: Migratr,
    /// The engine a sync runs on; `None` when not set, s50.
    pub engine: Option<smugglr_sync::Engine>,
}

/// How a service is opened: the most bytes one answer of it may carry, for
/// every service and by a service's address, its own limit where neither is
/// set; and, by address, the variable that holds a libSQL service's token or
/// an rqlite one's name and password, `LIBSQL_AUTH_TOKEN` or `RQLITE_AUTH`
/// where it is not set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Services {
    all: Option<u64>,
    places: BTreeMap<String, u64>,
    auth_vars: BTreeMap<String, String>,
}

impl Services {
    /// Opens the place at `address`, as [`smugglr_place::open`] does, a
    /// service with what is set for it.
    ///
    /// # Errors
    /// As [`smugglr_place::open`].
    pub fn open(&self, address: &str) -> Result<Box<dyn Place>, smugglr_place::Error> {
        if smugglr_place::file_path(address).is_some() {
            return smugglr_place::open(address);
        }
        Ok(Box::new(self.service(address)?))
    }

    /// Opens the service at `address`, with what is set for it.
    ///
    /// # Errors
    /// As [`smugglr_place::service`].
    pub fn service(&self, address: &str) -> Result<HttpSql, smugglr_place::Error> {
        let service = match self.auth_vars.get(address) {
            Some(var) if hides_auth(address) == Some("rqlite") => Rqlite::open(address, var)?,
            Some(var) => Libsql::open(address, var)?,
            None => smugglr_place::service(address)?,
        };
        let most = self.places.get(address).copied().or(self.all);
        Ok(service.max_answer(most))
    }
}

/// The `[migratr]` section.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct Migratr {
    /// The migrations directory, when `--migratr` names none.
    pub dir: Option<PathBuf>,
    /// The first sync, the snapshot, its verification and the comparison
    /// before a rebuild; `None` when not set, on.
    pub safe: Option<bool>,
}

/// The config as the file holds it, before its settings are checked.
#[derive(Debug, Default, Deserialize)]
struct File {
    #[serde(default)]
    ignore: Vec<String>,
    max_wire: Option<toml::Value>,
    backpressure: Option<toml::Value>,
    max_value: Option<toml::Value>,
    max_answer: Option<toml::Value>,
    #[serde(default)]
    places: BTreeMap<String, PlaceFile>,
    mesh_wire: Option<toml::Value>,
    stash_max: Option<toml::Value>,
    #[serde(default)]
    peers: Vec<String>,
    graveyard: Option<u64>,
    port: Option<u16>,
    steering: Option<String>,
    format: Option<String>,
    #[serde(default)]
    tables: BTreeMap<String, TableFile>,
    #[serde(default)]
    migratr: Migratr,
    engine: Option<String>,
}

/// One table's settings as the file holds them.
#[derive(Debug, Default, Deserialize)]
struct TableFile {
    steering: Option<String>,
    format: Option<String>,
}

/// One place's settings as the file holds them.
#[derive(Debug, Default, Deserialize)]
struct PlaceFile {
    max_answer: Option<toml::Value>,
    auth_var: Option<String>,
}

/// Why the config could not be read.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The file is there and could not be read.
    #[error("{}: {source}", path.display())]
    Io {
        /// The file.
        path: PathBuf,
        /// What the system said.
        #[source]
        source: io::Error,
    },
    /// The file is not a config smugglr can read.
    #[error("{}: {source}", path.display())]
    Toml {
        /// The file.
        path: PathBuf,
        /// What the parser said.
        #[source]
        source: toml::de::Error,
    },
    /// A setting is not one smugglr can use.
    #[error("{}: {reason}", path.display())]
    Setting {
        /// The file.
        path: PathBuf,
        /// What is wrong with the setting.
        reason: String,
    },
}

impl Config {
    /// Reads the config in smugglr's config directory `dir`; none there is
    /// the empty config.
    ///
    /// # Errors
    /// When the file is there and cannot be read, is not TOML smugglr can
    /// read, or holds a setting smugglr cannot use.
    pub fn load(dir: &Path) -> Result<Self, Error> {
        let path = dir.join(FILE);
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(source) => return Err(Error::Io { path, source }),
        };
        match parse(&text) {
            Ok(config) => Ok(config),
            Err(Problem::Toml(source)) => Err(Error::Toml { path, source }),
            Err(Problem::Setting(reason)) => Err(Error::Setting { path, reason }),
        }
    }
}

/// What is wrong with a config's text.
#[derive(Debug)]
enum Problem {
    Toml(toml::de::Error),
    Setting(String),
}

fn parse(text: &str) -> Result<Config, Problem> {
    let file: File = toml::from_str(text).map_err(|err| {
        // The parser shows the line it stopped at.
        let before = err.span().and_then(|at| text.get(..at.start));
        let at = before.map_or(0, |before| before.matches('\n').count());
        match text.lines().nth(at) {
            Some(line) if line.contains("auth_var") || hides_auth(line).is_some() => {
                Problem::Setting(format!(
                    "line {} cannot be read, and is not shown here in case it holds a token or a \
                     password; a place is [places.\"libsql://<host>\"] or \
                     [places.\"rqlite://<host>:<port>\"], and auth_var a variable's name in \
                     quotes",
                    at + 1
                ))
            }
            _ => Problem::Toml(err),
        }
    })?;
    let max_wire = size("max_wire", file.max_wire)?;
    let backpressure = size("backpressure", file.backpressure)?;
    let max_value = size("max_value", file.max_value)?;
    let mut services = Services {
        all: size("max_answer", file.max_answer)?,
        ..Services::default()
    };
    for (address, settings) in file.places {
        let name = format!("max_answer for {}", shown(&address));
        if let Some(most) = size(&name, settings.max_answer)? {
            services.places.insert(address.clone(), most);
        }
        if let Some(var) = settings.auth_var {
            auth_var(&address, &var)?;
            services.auth_vars.insert(address, var);
        }
    }
    let mesh_wire = size("mesh_wire", file.mesh_wire)?;
    let stash_max = size("stash_max", file.stash_max)?;
    let engine = file
        .engine
        .map(|name| {
            smugglr_sync::Engine::named(&name).ok_or_else(|| {
                Problem::Setting(format!(
                    "engine is {name:?}; the engines are 2jz-gte and s50"
                ))
            })
        })
        .transpose()?;
    let format = |text: &String| Format::new(text).map_err(Problem::Setting);
    let mut steering = Steering {
        all: file.steering,
        format: file.format.as_ref().map(format).transpose()?,
        ..Steering::default()
    };
    for (table, settings) in file.tables {
        if let Some(text) = &settings.format {
            steering.formats.insert(table.clone(), format(text)?);
        }
        if let Some(column) = settings.steering {
            steering.tables.insert(table, column);
        }
    }
    Ok(Config {
        ignore: file.ignore,
        max_wire,
        steering,
        graveyard: file.graveyard,
        port: file.port,
        backpressure,
        peers: file.peers,
        max_value,
        services,
        mesh_wire,
        stash_max,
        migratr: file.migratr,
        engine,
    })
}

/// The kind of place `text` names that takes an `auth_var`, whose address
/// may hold what belongs in it, written there by mistake.
fn hides_auth(text: &str) -> Option<&'static str> {
    let text = text.to_ascii_lowercase();
    ["libsql", "rqlite"]
        .into_iter()
        .find(|kind| text.contains(&format!("{kind}://")))
}

/// The address of a place as an error shows it.
fn shown(address: &str) -> String {
    hides_auth(address).map_or_else(|| address.to_owned(), |kind| format!("the {kind}:// place"))
}

/// Refuses an `auth_var` that cannot name a variable, without showing
/// it: it may be the token or the password itself.
fn auth_var(address: &str, var: &str) -> Result<(), Problem> {
    let place = shown(address);
    if hides_auth(address).is_none() {
        return Err(Problem::Setting(format!(
            "auth_var for {place}: only a libsql:// or rqlite:// place has one"
        )));
    }
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    if var.is_empty() || var.starts_with(|c: char| c.is_ascii_digit()) || !var.chars().all(word) {
        return Err(Problem::Setting(format!(
            "auth_var for {place} is not a variable's name, such as SHOP_TOKEN, and is not \
             shown here in case it is a token or a password"
        )));
    }
    Ok(())
}

/// The setting `name`, given as bytes or as text such as `"100 MB"`.
fn size(name: &str, value: Option<toml::Value>) -> Result<Option<u64>, Problem> {
    match value {
        None => Ok(None),
        Some(toml::Value::Integer(bytes)) => u64::try_from(bytes)
            .map(Some)
            .map_err(|_| Problem::Setting(format!("{name} is {bytes}, below zero"))),
        Some(toml::Value::String(text)) => bytes(name, &text).map(Some).map_err(Problem::Setting),
        Some(other) => Err(Problem::Setting(format!(
            "{name} is {other}; give bytes, or a size such as \"100 MB\""
        ))),
    }
}

/// `"250 MB"` as bytes, in decimal units (`B`, `kB`, `MB`, `GB`, `TB`).
fn bytes(name: &str, text: &str) -> Result<u64, String> {
    let bad = || format!("{name} is {text:?}; give bytes, or a size such as \"100 MB\"");
    let text = text.trim();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let number: u64 = number.parse().map_err(|_| bad())?;
    let unit: u64 = match unit.trim().to_ascii_uppercase().as_str() {
        "" | "B" => 1,
        "KB" => 1_000,
        "MB" => 1_000_000,
        "GB" => 1_000_000_000,
        "TB" => 1_000_000_000_000,
        _ => return Err(bad()),
    };
    number.checked_mul(unit).ok_or_else(bad)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{Config, Error, FILE, Format, Problem, parse};

    fn dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("smugglr-config-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::create_dir_all(&dir);
        dir
    }

    #[test]
    fn no_file_is_the_empty_config() -> Result<(), Error> {
        let dir = dir("none");
        assert_eq!(Config::load(&dir)?, Config::default());
        Ok(())
    }

    #[test]
    fn the_ignore_list_and_steering_are_read_and_other_settings_left_alone() -> Result<(), Error> {
        let dir = dir("ignore");
        let text = "steering = \"updated_at\"\nignore = [\"cache_*\", \"sessions_tmp\"]\n\
                    colour = \"blue\"\n\n[tables.orders]\nsteering = \"modified\"\n\n\
                    [tables.notes]\nkept = true\n";
        std::fs::write(dir.join(FILE), text).map_err(|source| Error::Io {
            path: dir.clone(),
            source,
        })?;
        let config = Config::load(&dir)?;
        assert_eq!(config.ignore, vec!["cache_*", "sessions_tmp"]);
        assert_eq!(config.steering.all.as_deref(), Some("updated_at"));
        assert_eq!(config.steering.column("orders"), Some("modified"));
        assert_eq!(config.steering.column("notes"), Some("updated_at"));
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn a_config_that_is_not_toml_is_an_error() {
        let dir = dir("bad");
        let _ = std::fs::write(dir.join(FILE), "ignore = [cache_*");
        assert!(matches!(Config::load(&dir), Err(Error::Toml { .. })));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn max_wire_reads_as_bytes_or_a_size() {
        let max_wire = |text| parse(text).ok().map(|config| config.max_wire);
        assert_eq!(max_wire("max_wire = 2048"), Some(Some(2048)));
        assert_eq!(max_wire("max_wire = \"250 MB\""), Some(Some(250_000_000)));
        assert_eq!(parse("").ok(), Some(Config::default()));
    }

    #[test]
    fn peers_are_read_as_written() {
        let peers = parse("peers = [\"10.0.0.2\", \"desktop.local:40000\"]")
            .ok()
            .map(|c| c.peers);
        assert_eq!(
            peers,
            Some(vec![
                "10.0.0.2".to_owned(),
                "desktop.local:40000".to_owned()
            ])
        );
    }

    #[test]
    fn backpressure_reads_as_bytes_or_a_size() {
        let read = |text| parse(text).ok().map(|config| config.backpressure);
        assert_eq!(read("backpressure = \"1 MB\""), Some(Some(1_000_000)));
        assert_eq!(read("backpressure = 2048"), Some(Some(2048)));
        assert_eq!(read(""), Some(None));
        assert!(parse("backpressure = \"lots\"").is_err());
    }

    #[test]
    fn the_mesh_port_is_read_and_a_port_out_of_range_is_an_error() {
        assert_eq!(
            parse("port = 40000").ok().map(|c| c.port),
            Some(Some(40000))
        );
        assert_eq!(parse("").ok().map(|c| c.port), Some(None));
        assert!(parse("port = 70000").is_err());
    }

    #[test]
    fn max_value_reads_as_bytes_or_a_size() {
        let max_value = |text| parse(text).ok().map(|config| config.max_value);
        assert_eq!(max_value("max_value = \"1 MB\""), Some(Some(1_000_000)));
        assert_eq!(max_value(""), Some(None));
    }

    #[test]
    fn max_answer_is_read_for_every_service_and_for_one() -> Result<(), Problem> {
        let config = parse(
            "max_answer = \"5 MB\"\n[places.\"d1://shop\"]\nmax_answer = 2048\n\
             [places.\"d1://other\"]\ncolour = \"blue\"\n",
        )?;
        assert_eq!(config.services.all, Some(5_000_000));
        let places = [("d1://shop".to_owned(), 2048)];
        assert_eq!(config.services.places, places.into());
        for text in [
            "max_answer = \"lots\"",
            "[places.\"d1://shop\"]\nmax_answer = -1",
        ] {
            let refused = parse(text);
            assert!(
                matches!(&refused, Err(Problem::Setting(why)) if why.contains("max_answer")),
                "{refused:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn the_migratr_section_is_read() {
        let migratr = parse("[migratr]\ndir = \"db/migrations\"\nsafe = false\n")
            .ok()
            .map(|config| config.migratr);
        assert_eq!(
            migratr,
            Some(super::Migratr {
                dir: Some(PathBuf::from("db/migrations")),
                safe: Some(false),
            })
        );
    }

    #[test]
    fn a_max_wire_smugglr_cannot_use_is_an_error() {
        assert!(parse("max_wire = \"lots\"").is_err());
        assert!(parse("max_wire = -1").is_err());
        assert!(parse("max_wire = [").is_err());
    }

    /// FR-SMUGGLR-088: a format is read beside either steering setting, and
    /// one that cannot be used is refused by name.
    #[test]
    fn a_format_is_read_beside_steering_and_refused_when_it_is_not_valid() -> Result<(), Problem> {
        let config = parse(
            "steering = \"at\"\nformat = \"%d/%m/%Y\"\n[tables.orders]\nsteering = \"modified\"\n\
             [tables.notes]\nformat = \"%m/%d/%Y\"\n",
        )?;
        let format = |table| config.steering.format(table).map(Format::text);
        assert_eq!(format("tags"), Some("%d/%m/%Y"));
        assert_eq!(format("orders"), None);
        assert_eq!(format("notes"), Some("%m/%d/%Y"));
        assert_eq!(config.steering.column("notes"), Some("at"));
        for text in ["format = \"%H:%M\"", "[tables.notes]\nformat = \"%H:%M\""] {
            let refused = parse(text);
            assert!(
                matches!(&refused, Err(Problem::Setting(why)) if why.contains("\"%H:%M\"")),
                "{refused:?}"
            );
        }
        Ok(())
    }
}
