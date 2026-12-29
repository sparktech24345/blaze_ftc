
pub mod serialization;
pub mod threads;
pub mod sdk_proxy;
pub mod control;
pub mod telemetry;
mod opmode_gate;
pub extern crate crossbeam_channel;
pub extern crate jni;
extern crate core;
//pub extern crate self as blaze_ftc;

use jni::sys::{jboolean, jbyte, jbyteArray, jdouble, jsize, jstring, va_list};

/*fn unwrap<T>(x: Option<T>) -> T where T: Sized
{
    match x {
        None => {log::error!("ERROR")}
        Some(it) => {it}
    }
}*/
use jni::{jni_sig, jni_str, Env, EnvUnowned, JavaVM};
use jni::objects::{JByteArray, JClass, JObject, JString};
use jni::sys::jint;

use crate::serialization::packet::{Packet, Packets};
use crate::opmode_gate::OPMODE_GATE;
use crate::threads::{read::generate_read_threads, send::generate_write_threads};
use crossbeam_channel::{unbounded, Receiver, Sender};
//use serial2::{CharSize, FlowControl, Parity, SerialPort, Settings, StopBits};
use std::backtrace::Backtrace;
use std::collections::HashMap;
use std::os::fd::{AsRawFd, RawFd};
use std::panic;
use std::panic::{catch_unwind, UnwindSafe};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};
use crate::telemetry::telemetry::{set_allowed_to_send_dangerous_packets, Telemetry};

///true while the hardware threads (serial/usb readers and writers, sdk proxies) are alive. they are started once
///per app launch and exit when this goes false, so it can't be turned back on without restarting the app
static RUNNING: AtomicBool = AtomicBool::new(false);
///only for failures that kill a hardware thread or channel (the link to a hub is gone). for anything that only
///affects the current opmode use stop_opmode, otherwise one bad packet disables blaze until the app restarts
pub(crate) fn stop_after_transport_failure() {
    if RUNNING.swap(false, Ordering::SeqCst) {
        log::error!("hardware link lost: blaze is disabled until the robot controller app restarts");
        stop_opmode("hardware transport failure");
    }
}
///a hardware link failed. id 0 is the control hub's uart link: everything depends on it. id 1 is the expansion
///hub's own usb link: losing it must not take the control hub (and the whole teleop) down with it
pub(crate) fn link_failure(id: u8) {
    if id == 0 {
        stop_after_transport_failure();
    } else {
        log::error!("expansion hub usb link {} lost; the control hub keeps working", id);
    }
}
///stops the running opmode (if any). the hardware threads keep running, so the next opmode starts normally.
///a stop sent while no opmode runs is dropped by Robot::new, so this is always safe to call
pub(crate) fn stop_opmode(reason: &str) {
    log::error!("stopping opmode: {}", reason);
    if crate::control::robot::Robot::kill_channel().0.send(()).is_err() {
        log::error!("could not send opmode stop signal");
    }
}

static PROXY: OnceLock<Proxy> = OnceLock::new();
static HUB_0: OnceLock<LynxHub> = OnceLock::new();
static HUB_1: OnceLock<LynxHub> = OnceLock::new();
enum ServoCommandRequest {
    Single(&'static LynxHub, u8, f32),
    Multiple(&'static LynxHub, [f64; 6]),
}
///servo commands carry the epoch they were queued in. close() starts a new epoch, so a command still queued
///from an opmode that already stopped is dropped instead of re-enabling the servo pwm the SDK just turned off
static SERVO_EPOCH: AtomicU64 = AtomicU64::new(0);
static SERVO_COMMAND_SENDER: OnceLock<Sender<(u64, ServoCommandRequest)>> = OnceLock::new();

fn initialize_servo_command_worker() {
    SERVO_COMMAND_SENDER.get_or_init(|| {
        let (sender, receiver) = unbounded::<(u64, ServoCommandRequest)>();
        std::thread::Builder::new()
            .name("blaze-servo-commands".to_string())
            .spawn(move || {
                while let Ok(request) = receiver.recv() {
                    if !RUNNING.load(Ordering::SeqCst) {
                        continue;
                    }
                    //only the newest position of each servo matters. coalesce everything that queued up while we
                    //were sending, otherwise a slow bus (RS485) builds an ever-growing backlog and servos lag further and further behind
                    let mut pending: Vec<(&'static LynxHub, [f64; 6])> = vec![];
                    for (epoch, request) in std::iter::once(request).chain(receiver.try_iter()) {
                        if epoch != SERVO_EPOCH.load(Ordering::SeqCst) {
                            continue;
                        }
                        let (hub, positions) = match request {
                            ServoCommandRequest::Single(hub, port, position) => {
                                if port as usize >= 6 || !position.is_finite() {
                                    log::error!("cannot set servo {} to position {}", port, position);
                                    continue;
                                }
                                let mut positions = [f64::NAN; 6];
                                positions[port as usize] = position as f64;
                                (hub, positions)
                            }
                            ServoCommandRequest::Multiple(hub, positions) => (hub, positions),
                        };
                        let entry = match pending.iter().position(|(it, _)| std::ptr::eq(*it, hub)) {
                            Some(i) => &mut pending[i].1,
                            None => {
                                pending.push((hub, [f64::NAN; 6]));
                                &mut pending.last_mut().unwrap().1
                            }
                        };
                        //NaN means "leave this servo alone", same as for send_servo_commands
                        for (old, new) in entry.iter_mut().zip(positions) {
                            if new.is_finite() {
                                *old = new;
                            }
                        }
                    }
                    for (hub, positions) in pending {
                        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            hub.send_servo_commands(positions);
                        }))
                        .is_err()
                        {
                            log::error!("servo command worker panicked while sending a command");
                        }
                    }
                }
            })
            .expect("failed to start servo command worker");
        sender
    });
}

fn log_fd_info(fd: &RawFd) -> std::io::Result<Option<String>> {
    // ---- Origin / source file ----
    // /proc/self/fd/<fd> symlink points to the actual file/device
    let fd_path = format!("/proc/self/fd/{}", fd);
    let mut filepath = None;
    if let Ok(path) = std::fs::read_link(&fd_path) {
        log::info!("FD points to: {}", path.display());
        filepath = Some(format!("{}", path.display()))
    } else {
        log::info!("FD origin: unknown");
    }

    Ok(filepath)
}

fn call_close_object(env: &mut Env) {
    // Find the class
    let class = env
        .find_class(jni_str!("dev/anygeneric/blazeftc/BlazeFTC"))
        .expect("Failed to load the target class");
    let result = env.call_static_method(class, jni_str!("closeStreams"), jni_sig!("()V"), &[]);
    match result {
        Ok(it) => {
            println!("called callback")
        }
        Err(it) => {
            println!("failed to call callback: {}", it)
        }
    }
}

//dev.anygeneric.blazeftc
pub static JAVA_VM: OnceLock<JavaVM> = OnceLock::new();
fn setup_port(port: impl AsRef<Path>) -> (Sender<Packets>, Receiver<Packet>, Proxy) {
    let mut port = SerialPort::open(port, |mut settings: Settings| {
        settings.set_raw();
        settings.set_stop_bits(StopBits::One);
        settings.set_char_size(CharSize::Bits8);
        settings.set_baud_rate(460800).expect("Bad baud rate");
        settings.set_parity(Parity::None);
        settings.set_flow_control(FlowControl::None);
        Ok(settings)
    })
        .unwrap();
    port.set_read_timeout(Duration::from_hours(24)).unwrap(); //may not always have data.
    attempt_speedup_fd(port.as_raw_fd());
    log::info!("acquired port...");

    RUNNING.store(true, Ordering::SeqCst);

    let read_rx = generate_read_threads(port.try_clone().unwrap(), &RUNNING);
    //reg_read_rx will not be used for this level of testing.

    let write_tx = generate_write_threads(port.try_clone().unwrap(), &RUNNING);
    //reg_write_tx not used here

    Proxy::new(write_tx, read_rx, &RUNNING, 0)
}
fn setup_usb_port() -> (Sender<Packets>, Receiver<Packet>, Proxy) {
    let write_tx = start_usb_write_thread();
    let read_rx = start_usb_read_thread();
    Proxy::new(write_tx, read_rx, &RUNNING, 1)
}
fn initializeMostHw(env: &mut Env, telemetry: JObject) -> Result<(), jni::errors::Error> {
    BLAZEFTC_CLASS.get_or_init(|| env.new_global_ref(telemetry).unwrap());
    {
        let svh = get_servo_hubs_init_data();
        let hubs = SERVO_HUBS.get_or_init(|| svh.clone()).len();
        log::info!("remembered {} s hubs", hubs);
    }

    let vm = env.get_java_vm().unwrap();
    match JAVA_VM.set(vm) {
        Ok(_) => { log::info!("stored javavm!") }
        Err(it) => { log::error!("could not store javavm!") }
    }
    // Now wrap it in Rust I/O
    //let file = unsafe { std::fs::File::from_raw_fd(raw_fd) };

    //let path: String = env.get_string(name).expect("Invalid string").into();

    //let file = File::open(path).expect("Failed to open file");
    call_close_object(env);
    log::info!("acquiring port...");
    let ctrl_hub_init = CTRL_HUB_MODULE_INIT_DATA.get().expect("could not get main module data");
    //let write_fd: RawFd = unsafe { libc::dup(read_fd) };
    //let read_fd: RawFd = unsafe { libc::dup(write_fd) };
    //let write_fd = read_fd;
    //let mut port_read = unsafe { SerialStream::from_raw_fd(read_fd) };
    //let mut port_write = unsafe { SerialStream::from_raw_fd(write_fd) };
    //PROXY.get_or_init(|| proxy);
    //here
    let (write_tx, read_rx, proxy) = setup_port(ctrl_hub_init.0.clone());
    GAMEPAD_CHANNELS.get_or_init(|| unbounded());

    let ctrl_hub_module = Module::generate_module(ctrl_hub_init.1 as u8, true, &write_tx, &read_rx);
    let ctrl_hub = LynxHub::new(ctrl_hub_module, write_tx.clone(), UnderlyingHw::DirectProxy(proxy), read_rx.clone(), false);
    HUB_0.set(ctrl_hub).expect("couldn't set ctrl_hub");

    if let Some(it) = EX_HUB_MODULE_INIT_DATA.get() {
        log::info!("Found expansion hub.");
        if it.0 == HubLocation::RS485 {
            let ctrl_hub = HUB_0.get().unwrap();
            let ex_hub_module = Module::generate_module(it.1 as u8, false, &ctrl_hub.sender, &ctrl_hub.receiver);
            let ex_hub = LynxHub::new(ex_hub_module, write_tx, UnderlyingHw::OtherHub(ctrl_hub), read_rx, true);
            HUB_1.set(ex_hub).expect("could not set ex hub!");
            log::info!("485SET EXPANSION HUB: {:?}", HUB_1.get());
        }
    } else { log::info!("No expansion hub."); }
    initialize_servo_command_worker();
    Ok(())
}
fn initializeUsbExhub(it: &(HubLocation, i32)) {
    let (write_tx, read_rx, proxy) = setup_usb_port();
    let ex_hub_module = Module::generate_module(it.1 as u8, true, &write_tx, &read_rx);
    let ex_hub = LynxHub::new(ex_hub_module, write_tx, UnderlyingHw::DirectProxy(proxy), read_rx, false);
    HUB_1.set(ex_hub).expect("could not set ex hub!");
    log::info!("usbSET EXPANSION HUB: {:?}", HUB_1.get());
}
#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_initialize(
    mut env: EnvUnowned,
    _class: JClass,
    telemetry: JObject,
    isOnUsb: jboolean
) {
    log::info!("Hello from RUST!");
    env.with_env(|env| -> Result<_, jni::errors::Error> {
        catch_or(|| {
            match JAVA_VM.get() {
                None => {
                    log::info!("uninitialized! grabbing hardware...");
                }
                Some(_) => {
                    if !RUNNING.load(Ordering::SeqCst) {
                        //the hardware threads are gone and can't be restarted. fail loudly instead of running an
                        //opmode where every read and write silently does nothing
                        log::error!("blaze was initialized but its hardware link has died");
                        env.throw_new(jni_str!("java/lang/IllegalStateException"),
                            jni_str!("BlazeFTC lost its connection to the hubs earlier. Restart the Robot Controller app (see logcat tag MyRust)."))?;
                        return Ok(());
                    }
                    if isOnUsb && let Some(config) = EX_HUB_MODULE_INIT_DATA.get() && HUB_1.get().is_none() {
                        initializeUsbExhub(config);
                    } else {
                        log::info!("Already initialized! --- skipping...");
                    }
                    return Ok(());
                }
            }
            initializeMostHw(env, telemetry)
        }, "initialize hardware", || Ok(()))
    }).resolve::<ThrowRuntimeExAndDefault>();
}

fn attempt_speedup_fd(p0: RawFd) {
    let mut term = Termios::from_fd(p0).expect("could not get termios");
    cfmakeraw(&mut term);
    term.c_iflag &= !(IXON | IXOFF | IXANY);
    term.c_oflag &= !OPOST;
    term.c_cc[VMIN]  = 1;   // return as soon as 1 byte arrives
    term.c_cc[VTIME] = 0;   // no timeout

    tcsetattr(p0, TCSANOW, &term).expect("could not set the terminal values!");
}


pub static BLAZEFTC_CLASS: OnceLock<Global<JObject>> = OnceLock::new();

type GamepadNotification = (Vec<u8>, Vec<u8>);
static GAMEPAD_CHANNELS: OnceLock<(Sender<GamepadNotification>, Receiver<GamepadNotification>)> = OnceLock::new();
static TELEMETRY: OnceLock<Telemetry> = OnceLock::new();

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_run(
    mut env: EnvUnowned,
    _class: JClass,
    to_run: jint
) {
    //with_env turns panics into java exceptions. a panic unwinding out of an extern "system" fn aborts the whole app
    env.with_env(|env| -> Result<_, jni::errors::Error> {
        if !RUNNING.load(Ordering::SeqCst) {
            //java calls initialize only once per app launch, so this is where every later opmode can find out that
            //the hardware threads died. fail with a clear message instead of a teleop where nothing moves
            log::error!("opmode started but blaze's hardware link died earlier");
            env.throw_new(jni_str!("java/lang/IllegalStateException"),
                jni_str!("BlazeFTC lost its connection to the hubs earlier. Restart the Robot Controller app (see logcat tag MyRust)."))?;
            return Ok(());
        }
        catch_or(|| {
        OPMODE_GATE.open();
        set_allowed_to_send_dangerous_packets(true);
        //the previous opmode (or the SDK resetting hardware after it) may have changed motor powers behind our back
        [&HUB_0, &HUB_1].into_iter().filter_map(|hub| hub.get()).for_each(|hub| { hub.invalidate_motor_cache(); hub.invalidate_servo_state(); });
        let hub_0 = HUB_0.get().expect("no packet receiver");
        let hub_1 = HUB_1.get();//may not exist, don't expect it
        let gp_channels = GAMEPAD_CHANNELS.get().expect("failed to unwrap gamepad channels");
        let telemetry = TELEMETRY.get_or_init(|| Telemetry::new(IS_RUNNING.get_or_init(|| AtomicBool::new(true))));
        let function = INITFUNC.get().expect("No initfunc!");
        log::info!("handing over control to user code!!!");
        log::info!("hub_0 id: {:?}", hub_0.module);
        if let Some(h1) = &hub_1 {
            log::info!("hub_1 id: {:?}", h1.module);
        }
        function(hub_0, hub_1, &gp_channels.1, telemetry, to_run);
    }, "setup robot", || ()); Ok(()) }).resolve::<ThrowRuntimeExAndDefault>();
}
type InitFunction = fn(&'static LynxHub, Option<&'static LynxHub>,
                       &'static Receiver<(Vec<u8>, Vec<u8>)>, &'static Telemetry, i32) -> ();
static INITFUNC: OnceLock<InitFunction> = OnceLock::new();
#[derive(Debug, Eq, PartialEq)]
enum HubLocation {
    RS485,
    Usb
}
static CTRL_HUB_MODULE_INIT_DATA: OnceLock<(String, i32)> = OnceLock::new();
static EX_HUB_MODULE_INIT_DATA: OnceLock<(HubLocation, i32)> = OnceLock::new();
#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_informOfModule(
    mut env: EnvUnowned,
    _class: JClass,
    module: jint,
    parent: jboolean,
    fd: JObject,
) {
    env.with_env(|env| -> Result<_, jni::errors::Error> {
        log::info!(
            "informed of module {}! (parent:{})",
            module as u8,
            parent
        );
        if fd.is_null() {
            if EX_HUB_MODULE_INIT_DATA.get().is_none() {
                log::info!("putting data in ex hub init - USB");
                if EX_HUB_MODULE_INIT_DATA.set((HubLocation::Usb, module as i32)).is_err() {
                    log::info!("expansion hub initialization data was already set");
                }
            } else {
                log::info!("data already in ex hub!")
            }
            return Ok(());
        }

        let fd_int = env
            .call_method(fd, jni_str!("getInt$"), jni_sig!("()I"), &[])?
            .i()?;
        let read_fd = fd_int as RawFd;

        let path = match log_fd_info(&read_fd) {
            Ok(Some(path)) => path,
            Ok(None) => {
                log::error!("could not resolve file descriptor {} to a device path", read_fd);
                return Ok(());
            }
            Err(error) => {
                log::error!("could not inspect file descriptor {}: {}", read_fd, error);
                return Ok(());
            }
        };

        println!("module path: {}", path);

        if CTRL_HUB_MODULE_INIT_DATA.get().is_none() {
            log::info!("putting data in ctrl hub init");
            if CTRL_HUB_MODULE_INIT_DATA.set((path, module as i32)).is_err() {
                log::info!("control hub initialization data was already set");
            }
        } else if EX_HUB_MODULE_INIT_DATA.get().is_none() {
            log::info!("putting data in ex hub init");
            if EX_HUB_MODULE_INIT_DATA.set((HubLocation::RS485, module as i32)).is_err() {
                log::info!("expansion hub initialization data was already set");
            }
        } else {
            log::info!("we have already been informed of module!")
        }
        Ok(())
    }).resolve::<ThrowRuntimeExAndDefault>();
}
pub type ServoModule = u8;
pub type ServoModuleParent = u8;
static SERVO_HUBS_INIT_DATA: OnceLock<Mutex<Vec<(ServoModule,ServoModuleParent)>>> = OnceLock::new();
static SERVO_HUBS: OnceLock<Vec<(ServoModule, ServoModuleParent)>> = OnceLock::new();
fn get_servo_hubs_init_data() -> MutexGuard<'static, Vec<(ServoModule, ServoModuleParent)>> {
    SERVO_HUBS_INIT_DATA.get_or_init(|| Mutex::new(vec![])).lock().unwrap()
}
///get the lynx hub parent id of the servo module if one exists
pub fn get_servo_module_parent(smodule: ServoModule) -> Option<ServoModuleParent> {
    SERVO_HUBS.get()?.iter()
        .find(|(module, parent)| *module == smodule)
        .map(|(_, p)| *p)
}
#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_informOfServoHub(
    mut env: EnvUnowned,
    _class: JClass,
    module: jint,
    parent: jint) {
    env.with_env(|env| -> Result<_, jni::errors::Error> {
        catch_or(|| {
            log::info!("informed of servo hub {}!", module as u8);
            get_servo_hubs_init_data().push((module as u8, parent as u8));
            Ok(())
        }, "inform of servo hub", || Ok(()))
    }).resolve::<ThrowRuntimeExAndDefault>();
}

///for the bodies of hardware threads: if one panics the thread is gone, so the hardware link is too
pub(crate) fn catch<F>(func: F, name: &str) where F: FnOnce() + UnwindSafe {
    if let Err(payload) = catch_unwind(func) {
        log_panic(name, payload.as_ref());
        stop_after_transport_failure();
    }
}
///for the body of a thread that belongs to one hardware link (see link_failure)
pub(crate) fn catch_link<F>(id: u8, func: F, name: &str) where F: FnOnce() + UnwindSafe {
    if let Err(payload) = catch_unwind(func) {
        log_panic(name, payload.as_ref());
        link_failure(id);
    }
}
///for threads that only serve the current opmode (java callbacks, telemetry, packet scheduling). a panic is
///logged and nothing else happens: stopping blaze mid-teleop is worse than losing one of these helpers
pub(crate) fn catch_opmode<F>(func: F, name: &str) where F: FnOnce() + UnwindSafe {
    if let Err(payload) = catch_unwind(func) {
        log_panic(name, payload.as_ref());
    }
}
static LAST_PANIC_LOG_MS: AtomicU64 = AtomicU64::new(0);
static SUPPRESSED_PANIC_LOGS: AtomicU64 = AtomicU64::new(0);
pub(crate) fn millis_since_start() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64
}
///logs a caught panic. something that panics on every call (a jni function runs hundreds of times a second)
///must not flood logcat or spend the teleop's time capturing backtraces, so at most one report per second
pub(crate) fn log_panic(name: &str, payload: &(dyn std::any::Any + Send)) {
    let now = millis_since_start();
    let last = LAST_PANIC_LOG_MS.load(Ordering::Relaxed);
    if last != 0 && now.saturating_sub(last) < 1000 {
        SUPPRESSED_PANIC_LOGS.fetch_add(1, Ordering::Relaxed);
        return;
    }
    LAST_PANIC_LOG_MS.store(now.max(1), Ordering::Relaxed);
    let suppressed = SUPPRESSED_PANIC_LOGS.swap(0, Ordering::Relaxed);
    let message = if let Some(s) = payload.downcast_ref::<&str>() {
        *s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "unknown panic type"
    };
    log::error!("caught panic in {}: {} ({} more panics in the last second were not logged)", name, message, suppressed);
    log::error!("Backtrace:\n{:?}", Backtrace::force_capture());
}
///for jni entry points: a panic must never unwind into java (that aborts the app), and must not stop the
///teleop either. log it and return the fallback value
fn catch_or<F, R, D>(func: F, name: &str, fallback: D) -> R
where
    F: FnOnce() -> R,
    D: FnOnce() -> R,
{
    match catch_unwind(std::panic::AssertUnwindSafe(func)) {
        Ok(value) => value,
        Err(payload) => {
            log_panic(name, payload.as_ref());
            fallback()
        }
    }
}
#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_write(
    mut env: EnvUnowned,
    _class: JClass,
    buffer: JByteArray,
    _connection_number: jint//we *should* be able to just use the packet's id, but I'm keeping this just in case
) {
    env.with_env(|env| -> Result<_, jni::errors::Error> {
        catch_or(|| {
            log::trace!("writing...");
            let bytes: Vec<u8> = env.convert_byte_array(buffer).unwrap();
            log::trace!("Received data from java! (len={})", bytes.len());
            log::trace!("-EVADEBUG- abt to write bytes from java: {:?} and get lock", bytes);
            if let Some(it) = Packet::from_data(bytes.as_slice()) {
                log::trace!("fw packet from java! {:?}", it);
                let dest = if let Some(dest) = get_servo_module_parent(it.dest_module_addr) {
                    dest
                } else {it.dest_module_addr};
                let hub_0 = HUB_0.get().expect("HUB 0 unset!");
                if dest == hub_0.module.module_addr {
                    if hub_0.send_from_sdk(it, None) {
                        log::trace!("sent bytes to proxy!");
                    }
                    return Ok(());
                }
                if let Some(hub_1) = HUB_1.get() {
                    if dest == hub_1.module.module_addr {
                        if hub_1.send_from_sdk(it, None) {
                            log::trace!("sent bytes to proxy!");
                        }
                        return Ok(());
                    }
                }
                log::info!("got packet {:?} for unknown destination! h0:{:?}, h1:{:?}", it, hub_0, HUB_1.get());
            } else {log::info!("could not deserialize packet from java!");}
            Ok(())
        }, "write function", || Ok(()))
    }).resolve::<ThrowRuntimeExAndDefault>();
}
#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_gamepad(
    mut env: EnvUnowned,
    _class: JClass,
    gp1: JByteArray,
    gp2: JByteArray,
) {
    env.with_env(|env| -> Result<_, jni::errors::Error> {
        if !RUNNING.load(Ordering::SeqCst) {
            return Ok(());
        }
        let bytes0 = env.convert_byte_array(gp1)?;
        let bytes1 = env.convert_byte_array(gp2)?;//thanks @AS1624
        let Some(channel) = GAMEPAD_CHANNELS.get() else {
            log::error!("gamepad update received before Blaze was initialized");
            return Ok(());
        };
        if channel.0.send((bytes0, bytes1)).is_err() {
            log::error!("gamepad channel disconnected");
            //static channel, both ends live forever: nothing to recover
        }
        Ok(())
    }).resolve::<ThrowRuntimeExAndDefault>();
}


#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_available(
    _env: EnvUnowned,
    _class: JClass,
) -> jint {
    //TODO implement this haha
    0
}

static SEND_PROPERTY_CHANNELS: OnceLock<(Sender<(String, String)>, Receiver<(String, String)>)> = OnceLock::new();
pub(crate) fn get_property_channels() -> &'static (Sender<(String, String)>, Receiver<(String, String)>) {
    SEND_PROPERTY_CHANNELS.get_or_init(|| unbounded())
}
static PROPERTIES_HASHMAP: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
fn get_prop_map() -> &'static Mutex<HashMap<String, String>> {
    PROPERTIES_HASHMAP.get_or_init(|| Mutex::new(HashMap::new()))
}
pub(crate) fn put_prop(key: String, value: String) -> Option<String> {
    get_prop_map().lock().unwrap().insert(key, value)
}
pub(crate) fn get_prop(key: &str) -> Option<String> {
    Some(get_prop_map().lock().unwrap().get(key)?.clone())
}
pub(crate) fn get_property_names() -> Vec<String> {
    get_prop_map().lock().unwrap().keys().map(|it| it.clone()).collect()
}
pub(crate) fn properties_contains(key: &str) -> bool {
    get_prop_map().lock().unwrap().contains_key(key)
}
pub(crate) fn reset_properties() {
    get_prop_map().lock().unwrap().clear()
}
//Java_dev_anygeneric_blazeftc_BlazeFTC_sendProperty
#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_sendProperty(
    mut env: EnvUnowned,
    _class: JClass,
    key: JString,
    value: JString
) {
    env.with_env(|env| -> Result<_, jni::errors::Error> {
        catch_or(|| {
            let key = key.try_to_string(&env)?;
            let value = value.try_to_string(&env)?;
            log::info!("got new property! {}, {}", key, value);
            //java sends its properties (engageBulkReadAcceleration etc) while an opmode inits. LogiCore already
            //writes servos and motors in its init loop, before run(), so blaze has to be active from here on
            OPMODE_GATE.open();
            put_prop(key.clone(), value.clone());
            if get_property_channels().0.send((key, value)).is_err() {
                log::error!("property handler channel disconnected");
                //static channel, both ends live forever: nothing to recover
            }
            Ok(())
        }, "send property", || Ok(()))
    }).resolve::<ThrowRuntimeExAndDefault>();
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_setMotorPower(
    mut env: EnvUnowned, _class: JClass, module: jint, port: jint, power: jdouble
) {
    env.with_env(|_| -> Result<_, jni::errors::Error> { catch_or(|| {
        if !RUNNING.load(Ordering::SeqCst) {
            return;
        }
        [&HUB_0, &HUB_1].into_iter().for_each(move |it| {
            if let Some(it) = it.get() {
                if it.module.module_addr == module as u8 {
                    it.send_motor_command(port as u8, power as f32);
                }
            }
        });
        //log::info!("No module found! m{} p{} pow{}", module, port, power)
    }, "set motor power from java", || ()); Ok(()) }).resolve::<ThrowRuntimeExAndDefault>();
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_setMotorPowers(
    mut env: EnvUnowned, _class: JClass, module: jint, power0: jdouble, power1: jdouble, power2: jdouble, power3: jdouble
) {
    env.with_env(|_| -> Result<_, jni::errors::Error> { catch_or(|| {
        if !RUNNING.load(Ordering::SeqCst) {
            return;
        }
        let hub = [&HUB_0, &HUB_1]
            .into_iter()
            .filter_map(|hub| hub.get())
            .find(|hub| hub.module.module_addr == module as u8);
        let Some(hub) = hub else {
            log::error!("cannot set motor powers: no initialized hub with module address {}", module);
            return;
        };
        if hub.send_motor_commands([power0, power1, power2, power3]).is_none() {
            log::error!("could not send motor powers to module {}", module);
        }
    }, "set motor powers from java", || ()); Ok(()) }).resolve::<ThrowRuntimeExAndDefault>();
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_ro_sparktech24345_logicore_blaze_SparkBlazeFTC_setServoPower(
    mut env: EnvUnowned, _class: JClass, module: jint,
    port: jint, position: jdouble
) {
    env.with_env(|_| -> Result<_, jni::errors::Error> { catch_or(|| {
        if !RUNNING.load(Ordering::SeqCst) {
            return;
        }
        let hub = [&HUB_0, &HUB_1]
            .into_iter()
            .filter_map(|hub| hub.get())
            .find(|hub| hub.module.module_addr == module as u8);
        let Some(hub) = hub else {
            log::error!("cannot set servo power: no initialized hub with module address {}", module);
            return;
        };
        log::trace!("queueing servo position {} to port {} on module {}", position, port, module);
        let Some(sender) = SERVO_COMMAND_SENDER.get() else {
            log::error!("cannot set servo power: servo command worker is not initialized");
            return;
        };
        if sender.send((SERVO_EPOCH.load(Ordering::SeqCst), ServoCommandRequest::Single(hub, port as u8, position as f32))).is_err() {
            log::error!("cannot set servo power: servo command worker has stopped");
        }
    }, "set servo power from java", || ()); Ok(()) }).resolve::<ThrowRuntimeExAndDefault>();
}

#[unsafe(no_mangle)] // ro.sparktech24345.logicore.blaze
pub extern "system" fn Java_ro_sparktech24345_logicore_blaze_SparkBlazeFTC_setServoPowers(
    mut env: EnvUnowned, _class: JClass, module: jint,
    position0: jdouble, position1: jdouble, position2: jdouble,
    position3: jdouble, position4: jdouble, position5: jdouble
) {
    env.with_env(|_| -> Result<_, jni::errors::Error> { catch_or(|| {
        if !RUNNING.load(Ordering::SeqCst) {
            return;
        }
        let positions = [position0, position1, position2, position3, position4, position5];
        let hub = [&HUB_0, &HUB_1]
            .into_iter()
            .filter_map(|hub| hub.get())
            .find(|hub| hub.module.module_addr == module as u8);
        let Some(hub) = hub else {
            log::error!("cannot set servo powers: no initialized hub with module address {}", module);
            return;
        };
        log::trace!("sending servo positions {:?} to module {}", positions, module);
        let Some(sender) = SERVO_COMMAND_SENDER.get() else {
            log::error!("cannot set servo powers: servo command worker is not initialized");
            return;
        };
        if sender.send((SERVO_EPOCH.load(Ordering::SeqCst), ServoCommandRequest::Multiple(hub, positions))).is_err() {
            log::error!("cannot set servo powers: servo command worker has stopped");
        }
    }, "set servo powers from java", || ()); Ok(()) }).resolve::<ThrowRuntimeExAndDefault>();
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_read(
    mut env: EnvUnowned,
    _class: JClass,
    buffer: JByteArray,
    off: jint,
    len: jint,
    connection_number: jint
) -> jint {
    env.with_env(|env| -> Result<jint, jni::errors::Error> {
        catch_or(|| {
            if off < 0 || len < 0 {
                log::error!("FTC read received invalid range off={} len={}", off, len);
                return Ok(-1);
            }
            if len == 0 {
                return Ok(0);
            }
            if !RUNNING.load(Ordering::SeqCst) {
                return Ok(-1);
            }
            log::trace!("ftc: waiting for data... cn{}, len{}, off{}", connection_number, len, off);
            let hub_0 = match HUB_0.get() {
                Some(hub) => hub,
                None => {
                    log::error!("FTC read requested before hub initialization");
                    return Ok(-1);
                }
            };
            let hub = match HUB_1.get() {
                None => hub_0,
                Some(it) => {
                    if it.module.module_addr == connection_number as u8 {
                        it
                    } else { hub_0 }
                }
            };
            let temp: Vec<u8> = hub.read_for_sdk(len);
            let tmp = temp.len().min(len as usize);
            log::trace!("Hello from rust! giving ftc {} bytes", tmp);

            if tmp > 0 {
                let data = &temp[..tmp];
                log::trace!("-EVADEBUG- read bytes to java: {:?}", data);
                buffer.set_region(env, off as jsize, &data.iter().map(|x| *x as i8).collect::<Vec<jbyte>>())?;
            } else if !RUNNING.load(Ordering::SeqCst) {
                return Ok(-1);
            }

            Ok(tmp as jint)
        }, "read from FTC", || Ok(-1))
    }).resolve::<ThrowRuntimeExAndDefault>()
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_anygeneric_blazeftc_BlazeFTC_close(mut env: EnvUnowned, _class: JClass) {
    env.with_env(|_| -> Result<_, jni::errors::Error> {
        catch_or(|| {
            log::info!("trying to stop...");
            OPMODE_GATE.close();
            set_allowed_to_send_dangerous_packets(false);
            SERVO_EPOCH.fetch_add(1, Ordering::SeqCst);
            [&HUB_0, &HUB_1].into_iter().filter_map(|hub| hub.get()).for_each(|hub| { hub.invalidate_motor_cache(); hub.invalidate_servo_state(); });
            if Robot::kill_channel().0.send(()).is_err() {
                log::error!("could not send OpMode stop signal");
                Robot::is_running().store(false, Ordering::SeqCst);
            }
            log::info!("sent stop command");
            Ok(())
        }, "close", || Ok(()))
    }).resolve::<ThrowRuntimeExAndDefault>();
}

use crate::serialization::command_utils::Module;
use android_logger::Config;
use jni::errors::ThrowRuntimeExAndDefault;
use jni::refs::Global;
use log::{LevelFilter};
use nix::NixPath;
use serial2::{CharSize, FlowControl, Parity, SerialPort, Settings, StopBits};
use crate::sdk_proxy::proxy::Proxy;

pub fn JNI_OnLoad_handler(initfunc: InitFunction) -> jint {
    android_logger::init_once(
        Config::default()
            .with_max_level(LevelFilter::Debug)
            .with_tag("MyRust"),
    );

    log::info!("Rust logger initialized");
    INITFUNC.set(initfunc).expect("could not set initfunc");
    jni::sys::JNI_VERSION_1_6
}

pub struct ElapsedTimer {
    last_time: Instant
}
impl ElapsedTimer {
    pub fn new() -> ElapsedTimer {
        ElapsedTimer {last_time: Instant::now()}
    }
    pub fn duration(&self) -> Duration {
        self.last_time.elapsed()
    }
    pub fn duration_reset(&mut self) -> Duration {
        let dur = self.last_time.elapsed();
        self.last_time = Instant::now();
        dur
    }
}

use num_traits::{Num, FromPrimitive};
use termios::{cfmakeraw, tcsetattr, Termios, IXANY, IXOFF, IXON, OPOST, TCSANOW, VMIN, VTIME};
use crate::control::hardware::{LynxHub, UnderlyingHw};
use crate::control::robot::{Robot, IS_RUNNING};
use crate::threads::usb_handler::{start_usb_read_thread, start_usb_write_thread};

pub struct MovingAverage<T> where T: Num + FromPrimitive + Copy {
    data: Vec<T>,
    total: T,
    index: usize,
    ///how many slots hold real samples. until the window fills up, the empty slots must not drag the average down
    filled: usize
}
impl<T> MovingAverage<T> where T: Num + FromPrimitive + Copy {
    pub fn new(size: usize) -> MovingAverage<T> {
        if size == 0 {
            panic!("moving average size cannot be zero!");
        }
        MovingAverage {data: vec![T::zero(); size], total: T::zero(), index: 0, filled: 0}
    }
    ///zero until the first update
    pub fn avg(&self) -> T {
        if self.filled == 0 {
            return T::zero();
        }
        self.total / T::from_usize(self.filled).expect("cannot convert number from usize")
    }
    pub fn update(&mut self, new: T) {
        self.total = self.total - self.data[self.index];
        self.total = self.total + new;
        self.data[self.index] = new;
        self.filled = (self.filled + 1).min(self.data.len());

        self.index = (self.index + 1) % self.data.len()
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moving_average_ignores_empty_slots() {
        let mut avg = MovingAverage::<u32>::new(4);
        assert_eq!(avg.avg(), 0);
        avg.update(10);
        assert_eq!(avg.avg(), 10);
        avg.update(20);
        assert_eq!(avg.avg(), 15);
        for _ in 0..4 {
            avg.update(8);
        }
        assert_eq!(avg.avg(), 8);
    }
}
