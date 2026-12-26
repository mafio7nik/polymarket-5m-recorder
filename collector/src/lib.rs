//! Polymarket 5-minute Up/Down collector: library modules shared with the
//! uploader crate (raw/window/gap model) plus the recorder tasks.

pub mod config;
pub mod gamma;
pub mod gaps;
pub mod model;
pub mod rawlog;
pub mod scheduler;
pub mod windows;
pub mod ws_binance;
pub mod ws_market;
