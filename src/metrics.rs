//! libuv Metrics API bindings
//!
//! This module provides bindings to libuv's metrics API for observing
//! event loop behavior. It can be removed once debugging is complete.
//!
//! Reference: https://docs.libuv.org/en/v1.x/metrics.html
//!
//! NOTE: According to the libuv docs, metrics should be retrieved from
//! within a uv_prepare_cb for accuracy, since prepare runs at the start
//! of each event loop iteration.

use std::ffi::c_int;
use std::os::raw::c_void;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use napi::bindgen_prelude::*;
use napi_derive::napi;

// libuv type aliases - these are opaque pointers
type UvLoopT = c_void;

// uv_prepare_t handle structure
// Size is platform-dependent, we allocate generously
#[repr(C)]
struct UvPrepareT {
    // The actual size varies by platform, but we need at least enough space
    // We use a fixed buffer that should be large enough for any platform
    _data: [u8; 256],
}

impl Default for UvPrepareT {
    fn default() -> Self {
        Self { _data: [0u8; 256] }
    }
}

// uv_metrics_t structure (from libuv 1.45.0+)
// Contains event loop metrics
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct UvMetricsT {
    /// Number of event loop iterations
    pub loop_count: u64,
    /// Number of events processed
    pub events: u64,
    /// Number of events waiting when provider was called
    pub events_waiting: u64,
    // Reserved fields for future expansion (13 pointers)
    reserved: [*mut c_void; 13],
}

// Safety: UvMetricsT only contains u64s and null pointers
unsafe impl Send for UvMetricsT {}
unsafe impl Sync for UvMetricsT {}

// Callback type for prepare handle
type UvPrepareCb = unsafe extern "C" fn(handle: *mut UvPrepareT);

// External libuv functions
extern "C" {
    // Get the uv_loop from napi env
    fn napi_get_uv_event_loop(
        env: napi::sys::napi_env,
        loop_: *mut *mut UvLoopT,
    ) -> napi::sys::napi_status;

    // Get accumulated idle time (requires UV_METRICS_IDLE_TIME to be set)
    fn uv_metrics_idle_time(loop_: *mut UvLoopT) -> u64;

    // Get event loop metrics (libuv 1.45.0+)
    fn uv_metrics_info(loop_: *mut UvLoopT, metrics: *mut UvMetricsT) -> c_int;

    // Prepare handle functions
    fn uv_prepare_init(loop_: *mut UvLoopT, prepare: *mut UvPrepareT) -> c_int;
    fn uv_prepare_start(prepare: *mut UvPrepareT, cb: UvPrepareCb) -> c_int;
    fn uv_prepare_stop(prepare: *mut UvPrepareT) -> c_int;

    // Handle data pointer - to associate data with handle
    fn uv_handle_set_data(handle: *mut c_void, data: *mut c_void);
    fn uv_handle_get_data(handle: *mut c_void) -> *mut c_void;

    // Close handle
    fn uv_close(handle: *mut c_void, close_cb: Option<unsafe extern "C" fn(*mut c_void)>);

    // Check if handle is active
    fn uv_is_active(handle: *const c_void) -> c_int;

    // Unref handle so it doesn't keep event loop alive
    fn uv_unref(handle: *mut c_void);
}

// Global state for metrics collection
static METRICS_LOOP_COUNT: AtomicU64 = AtomicU64::new(0);
static METRICS_EVENTS: AtomicU64 = AtomicU64::new(0);
static METRICS_EVENTS_WAITING: AtomicU64 = AtomicU64::new(0);
static METRICS_IDLE_TIME: AtomicU64 = AtomicU64::new(0);

// Baseline tracking
static BASELINE_LOOP_COUNT: AtomicU64 = AtomicU64::new(0);
static BASELINE_EVENTS: AtomicU64 = AtomicU64::new(0);
static BASELINE_SET: AtomicBool = AtomicBool::new(false);
static START_TIME: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

// Prepare handle storage
static PREPARE_HANDLE: Mutex<Option<Box<PrepareHandleData>>> = Mutex::new(None);

struct PrepareHandleData {
    handle: UvPrepareT,
    loop_ptr: *mut UvLoopT,
}

// Safety: We only access PrepareHandleData from the main thread
unsafe impl Send for PrepareHandleData {}
unsafe impl Sync for PrepareHandleData {}

// The prepare callback - called at the start of each event loop iteration
unsafe extern "C" fn prepare_callback(handle: *mut UvPrepareT) {
    // Get the loop pointer from handle data
    let loop_ptr = uv_handle_get_data(handle as *mut c_void) as *mut UvLoopT;
    if loop_ptr.is_null() {
        return;
    }

    // Get metrics - this is now accurate since we're in the prepare callback
    let mut metrics = UvMetricsT::default();
    if uv_metrics_info(loop_ptr, &mut metrics) == 0 {
        METRICS_LOOP_COUNT.store(metrics.loop_count, Ordering::Relaxed);
        METRICS_EVENTS.store(metrics.events, Ordering::Relaxed);
        METRICS_EVENTS_WAITING.store(metrics.events_waiting, Ordering::Relaxed);
    }

    // Also get idle time
    let idle_time = uv_metrics_idle_time(loop_ptr);
    METRICS_IDLE_TIME.store(idle_time, Ordering::Relaxed);
}

/// JavaScript-visible metrics object
#[napi(object)]
#[derive(Debug, Clone)]
pub struct EventLoopMetrics {
    /// Number of event loop iterations since start
    pub loop_count: i64,
    /// Number of events processed
    pub events: i64,
    /// Number of events that were waiting
    pub events_waiting: i64,
    /// Accumulated idle time in nanoseconds (if configured)
    pub idle_time_ns: i64,
}

/// Start metrics collection using a uv_prepare handle
///
/// This sets up a prepare callback that runs at the start of each
/// event loop iteration to capture accurate metrics.
#[napi]
pub fn start_metrics_collection(env: Env) -> Result<()> {
    let raw_env = env.raw();

    // Get the uv_loop pointer from the napi environment
    let mut loop_ptr: *mut UvLoopT = std::ptr::null_mut();
    let status = unsafe { napi_get_uv_event_loop(raw_env, &mut loop_ptr) };

    if status != napi::sys::Status::napi_ok {
        return Err(Error::new(
            Status::GenericFailure,
            "Failed to get uv_event_loop",
        ));
    }

    if loop_ptr.is_null() {
        return Err(Error::new(Status::GenericFailure, "uv_loop is null"));
    }

    let mut guard = PREPARE_HANDLE
        .lock()
        .map_err(|_| Error::new(Status::GenericFailure, "Failed to acquire lock"))?;

    if guard.is_some() {
        return Err(Error::new(
            Status::GenericFailure,
            "Metrics collection already started",
        ));
    }

    // Create the prepare handle
    let mut data = Box::new(PrepareHandleData {
        handle: UvPrepareT::default(),
        loop_ptr,
    });

    unsafe {
        // Initialize prepare handle
        let result = uv_prepare_init(loop_ptr, &mut data.handle);
        if result != 0 {
            return Err(Error::new(
                Status::GenericFailure,
                format!("uv_prepare_init failed with code {}", result),
            ));
        }

        // Store loop_ptr in handle data for use in callback
        uv_handle_set_data(&mut data.handle as *mut _ as *mut c_void, loop_ptr as *mut c_void);

        // Start the prepare callback
        let result = uv_prepare_start(&mut data.handle, prepare_callback);
        if result != 0 {
            return Err(Error::new(
                Status::GenericFailure,
                format!("uv_prepare_start failed with code {}", result),
            ));
        }

        // Unref the handle so it doesn't prevent the event loop from exiting
        uv_unref(&mut data.handle as *mut _ as *mut c_void);
    }

    *guard = Some(data);

    Ok(())
}

/// Stop metrics collection and clean up the prepare handle
#[napi]
pub fn stop_metrics_collection() -> Result<()> {
    let mut guard = PREPARE_HANDLE
        .lock()
        .map_err(|_| Error::new(Status::GenericFailure, "Failed to acquire lock"))?;

    if let Some(mut data) = guard.take() {
        unsafe {
            uv_prepare_stop(&mut data.handle);
            // Note: We don't call uv_close here because uv_prepare handles
            // don't require explicit closing when stopped
        }
    }

    Ok(())
}

/// Get the current event loop metrics (captured in prepare callback)
///
/// Returns metrics about the Node.js event loop including:
/// - loop_count: Number of event loop iterations
/// - events: Total events processed
/// - events_waiting: Events waiting when polled
/// - idle_time_ns: Time spent idle (if UV_METRICS_IDLE_TIME configured)
#[napi]
pub fn get_event_loop_metrics(_env: Env) -> Result<EventLoopMetrics> {
    Ok(EventLoopMetrics {
        loop_count: METRICS_LOOP_COUNT.load(Ordering::Relaxed) as i64,
        events: METRICS_EVENTS.load(Ordering::Relaxed) as i64,
        events_waiting: METRICS_EVENTS_WAITING.load(Ordering::Relaxed) as i64,
        idle_time_ns: METRICS_IDLE_TIME.load(Ordering::Relaxed) as i64,
    })
}

/// Get metrics directly (bypassing prepare callback) - for comparison
#[napi]
pub fn get_event_loop_metrics_direct(env: Env) -> Result<EventLoopMetrics> {
    let raw_env = env.raw();

    let mut loop_ptr: *mut UvLoopT = std::ptr::null_mut();
    let status = unsafe { napi_get_uv_event_loop(raw_env, &mut loop_ptr) };

    if status != napi::sys::Status::napi_ok {
        return Err(Error::new(
            Status::GenericFailure,
            "Failed to get uv_event_loop",
        ));
    }

    if loop_ptr.is_null() {
        return Err(Error::new(Status::GenericFailure, "uv_loop is null"));
    }

    let mut metrics = UvMetricsT::default();
    let result = unsafe { uv_metrics_info(loop_ptr, &mut metrics) };

    if result != 0 {
        return Err(Error::new(
            Status::GenericFailure,
            format!("uv_metrics_info failed with code {}", result),
        ));
    }

    let idle_time = unsafe { uv_metrics_idle_time(loop_ptr) };

    Ok(EventLoopMetrics {
        loop_count: metrics.loop_count as i64,
        events: metrics.events as i64,
        events_waiting: metrics.events_waiting as i64,
        idle_time_ns: idle_time as i64,
    })
}

/// Reset the metrics baseline for delta calculations
#[napi]
pub fn reset_metrics_baseline(_env: Env) -> Result<()> {
    let loop_count = METRICS_LOOP_COUNT.load(Ordering::Relaxed);
    let events = METRICS_EVENTS.load(Ordering::Relaxed);

    BASELINE_LOOP_COUNT.store(loop_count, Ordering::SeqCst);
    BASELINE_EVENTS.store(events, Ordering::SeqCst);
    BASELINE_SET.store(true, Ordering::SeqCst);
    START_TIME.get_or_init(Instant::now);

    Ok(())
}

/// Get metrics delta since baseline was set
#[napi(object)]
#[derive(Debug, Clone)]
pub struct MetricsDelta {
    /// Loop iterations since baseline
    pub loop_iterations: i64,
    /// Events processed since baseline
    pub events_processed: i64,
    /// Elapsed time in milliseconds
    pub elapsed_ms: f64,
    /// Loop iterations per second
    pub loops_per_sec: f64,
    /// Events per second
    pub events_per_sec: f64,
    /// Events per loop iteration
    pub events_per_loop: f64,
}

/// Get the delta in metrics since the baseline was set
#[napi]
pub fn get_metrics_delta(_env: Env) -> Result<MetricsDelta> {
    if !BASELINE_SET.load(Ordering::SeqCst) {
        return Err(Error::new(
            Status::GenericFailure,
            "Baseline not set. Call resetMetricsBaseline() first.",
        ));
    }

    let current_loops = METRICS_LOOP_COUNT.load(Ordering::Relaxed);
    let current_events = METRICS_EVENTS.load(Ordering::Relaxed);
    let baseline_loops = BASELINE_LOOP_COUNT.load(Ordering::SeqCst);
    let baseline_events = BASELINE_EVENTS.load(Ordering::SeqCst);
    let elapsed = START_TIME.get().map(|t| t.elapsed()).unwrap_or_default();
    let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
    let elapsed_secs = elapsed.as_secs_f64();

    let loop_iterations = current_loops.saturating_sub(baseline_loops);
    let events_processed = current_events.saturating_sub(baseline_events);

    let loops_per_sec = if elapsed_secs > 0.0 {
        loop_iterations as f64 / elapsed_secs
    } else {
        0.0
    };

    let events_per_sec = if elapsed_secs > 0.0 {
        events_processed as f64 / elapsed_secs
    } else {
        0.0
    };

    let events_per_loop = if loop_iterations > 0 {
        events_processed as f64 / loop_iterations as f64
    } else {
        0.0
    };

    Ok(MetricsDelta {
        loop_iterations: loop_iterations as i64,
        events_processed: events_processed as i64,
        elapsed_ms,
        loops_per_sec,
        events_per_sec,
        events_per_loop,
    })
}
