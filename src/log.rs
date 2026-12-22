//! `info!` and friends, writing to stderr.

use std::sync::atomic::{AtomicU8, Ordering};

static LOG_LEVEL: AtomicU8 = AtomicU8::new(2);

pub fn log(level: u8, name: &str, message: std::fmt::Arguments) {
    if level <= LOG_LEVEL.load(Ordering::Relaxed) {
        eprintln!("{:.3} {name:<5} {message}", jiff::Timestamp::now());
    }
}
#[macro_export]
macro_rules! error { ($($t:tt)*) => { $crate::log::log(0, "ERROR", format_args!($($t)*)) } }
#[macro_export]
macro_rules! warn { ($($t:tt)*) => { $crate::log::log(1, "WARN", format_args!($($t)*)) } }
#[macro_export]
macro_rules! info { ($($t:tt)*) => { $crate::log::log(2, "INFO", format_args!($($t)*)) } }
#[macro_export]
macro_rules! debug { ($($t:tt)*) => { $crate::log::log(3, "DEBUG", format_args!($($t)*)) } }

pub fn set_level(level: u8) {
    LOG_LEVEL.store(level, Ordering::Relaxed);
}
