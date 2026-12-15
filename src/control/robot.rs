use std::fmt::Debug;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe, RefUnwindSafe, UnwindSafe};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Duration;
use crossbeam_channel::{Sender, Receiver, select, unbounded, never};
use crate::{get_prop, get_property_channels, get_property_names, properties_contains, reset_properties};
use crate::control::gamepad::Gamepad;
use crate::control::hardware::{LynxHub};
use crate::control::hardware::UnderlyingHw::DirectProxy;
use crate::sdk_proxy::proxy::Proxy;
use crate::serialization::i2c_comms::i2c_device::{I2CConsumer, I2CDevice, I2CDeviceHandler, I2CDevicePair};
use crate::serialization::lynx_commands::lynx_commands::LynxGetBulkDataResponseData;
use crate::serialization::packet::{Packet, Packets};
use crate::telemetry::telemetry::Telemetry;

pub struct Robot {
    pub hub_0: &'static LynxHub,
    pub hub_1: Option<&'static LynxHub>,
    hub_0_handlers: Vec<Box<Mutex<dyn BulkReadHandler>>>,
    hub_1_handlers: Vec<Box<Mutex<dyn BulkReadHandler>>>,
    gp_handlers: Vec<Box<Mutex<dyn GamepadHandler>>>,
    property_handlers: Vec<Box<Mutex<dyn PropertyHandler>>>,
    on_kill_handlers: Vec<Box<Mutex<dyn OnKillHandler>>>,
    kill_signal_txs: Vec<Sender<()>>,
    gamepad_receiver: &'static Receiver<(Vec<u8>, Vec<u8>)>,
    pub telemetry: &'static Telemetry,
    initializer: Option<fn(&mut Robot) -> ()>,
    i2c_devices: Vec<Mutex<Box<dyn I2CConsumer>>>,
    handler_target: RwLock<HashMap<TypeId, Box<dyn ThreadSafe>>>,
    target_receiver: Option<Receiver<Box<dyn ThreadSafe>>>,
    state_updater: Option<Sender<Box<dyn ThreadSafe>>>,
    init_update_processors: Vec<fn(&mut MainThread, &Box<dyn ThreadSafe>) -> ()>,
    main_thread_func: Option<fn(&mut MainThread) -> ()>,
    proxy_interceptors_init_hub_0: Option<Vec<Box<dyn SdkPacketHandler>>>,
    proxy_interceptors_init_hub_1: Option<Vec<Box<dyn SdkPacketHandler>>>,
    ///which opmode this robot belongs to, see ROBOT_GENERATION
    generation: u64,
    ///set once the target channel disconnected, so select! stops returning it (a disconnected channel is always ready)
    target_channel_dead: AtomicBool,
    ///set once the expansion hub's receive channel disconnected (its link died); stop selecting on it
    hub_1_channel_dead: AtomicBool,
    last_tick_ms: AtomicU64,
}
///bumped for every new Robot. an event loop whose robot is no longer the newest exits, so a previous opmode's
///loop can never keep running next to the new one (they would steal each other's packets)
static ROBOT_GENERATION: AtomicU64 = AtomicU64::new(0);
///how often handlers get on_tick, even while packets keep arriving
const TICK_INTERVAL: Duration = Duration::from_millis(10);
///locks a handler even if an earlier panic poisoned the mutex. the handler's state may be odd, but a poisoned
///lock would otherwise make every later call panic and that handler (e.g. the bulk read chain) would be dead for good
fn lock<T: ?Sized>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
fn millis_now() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    START.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64
}
pub static KILL_CHANNEL: OnceLock<(Sender<()>, Receiver<()>)> = OnceLock::new();
pub(crate) static IS_RUNNING: OnceLock<AtomicBool> = OnceLock::new();
impl Robot {
    pub(crate) fn kill_channel() -> &'static (Sender<()>, Receiver<()>) {
        KILL_CHANNEL.get_or_init(|| unbounded())
    }
    pub(crate) fn is_running() -> &'static AtomicBool {
        IS_RUNNING.get_or_init(|| AtomicBool::new(true))
    }
    ///true once a stop was requested, even if the event loop hasn't processed it yet
    fn stop_requested() -> bool {
        !Self::kill_channel().1.is_empty() || !Self::is_running().load(Ordering::SeqCst)
    }
    pub fn new(hub_0: &'static LynxHub, hub_1: Option<&'static LynxHub>,
               gamepad_receiver: &'static Receiver<(Vec<u8>, Vec<u8>)>, telemetry: &'static Telemetry,
               initializer: fn(&mut Robot) -> ())-> Robot {
        //a kill sent while no robot was running (e.g. an opmode stopped during init) must not stop this one.
        //java only calls close after run returns, so anything already in the channel is stale
        while Self::kill_channel().1.try_recv().is_ok() {
            log::info!("dropping stale kill message");
        }
        Self::is_running().store(true, Ordering::SeqCst);
        let generation = ROBOT_GENERATION.fetch_add(1, Ordering::SeqCst) + 1;
        Robot {
            hub_0,
            hub_1,
            hub_0_handlers: vec![],
            hub_1_handlers: vec![],
            gp_handlers: vec![],
            property_handlers: vec![],
            on_kill_handlers: vec![],
            kill_signal_txs: vec![],
            gamepad_receiver,
            telemetry,
            initializer: Some(initializer),
            i2c_devices: vec![],
            handler_target: RwLock::new(HashMap::new()),
            target_receiver: None,
            state_updater: None,
            init_update_processors: vec![],
            main_thread_func: None,
            proxy_interceptors_init_hub_0: Some(vec![]),
            proxy_interceptors_init_hub_1: Some(vec![]),
            generation,
            target_channel_dead: AtomicBool::new(false),
            hub_1_channel_dead: AtomicBool::new(false),
            last_tick_ms: AtomicU64::new(0),
        }
    }
    pub fn init(mut self) {
        //create the channels that will be used to send data between main thread and other threads
        let (s_tx, s_rx) = unbounded();
        let (t_tx, t_rx) = unbounded();
        self.state_updater = Some(s_tx);
        self.target_receiver = Some(t_rx);

        //grab the initializer function that the user provided. they will give us the handlers when we call this
        let init = self.initializer.expect("no initializer found");
        self.initializer = None;
        log::info!("running init function");
        init(&mut self);
        log::info!("ran init function");

        //grab the things the main thread will need later, before we create the Arc which consumes this type
        let processors = self.init_update_processors;
        self.init_update_processors = vec![];
        let func = self.main_thread_func.take();
        let later_telemetry = self.telemetry.clone();

        //grab the interceptors, create the Arc<Robot> so multiple threads can use self, send interceptors to proxy
        let taken_proxy_interceptors_h0 = self.proxy_interceptors_init_hub_0.take().expect("init func could not get proxy_interceptors 0!!!");
        let taken_proxy_interceptors_h1 = self.proxy_interceptors_init_hub_1.take().expect("init func could not get proxy_interceptors 1!!!");
        let arc_self = Arc::new(self);
        let proxies = arc_self.try_get_proxies();
        taken_proxy_interceptors_h0
            .into_iter().map(|x| Box::new(InterceptorData::new(x, arc_self.clone())))
            .for_each(|x| {
                proxies[0].add_interceptor(x);
            });
        taken_proxy_interceptors_h1
            .into_iter().map(|x| Box::new(InterceptorData::new(x, arc_self.clone())))
            .for_each(|x| {
                if proxies.len() > 1 {
                    proxies[1].add_interceptor(x);
                } else {log::info!("do not give us interceptors for hub1 if hub1 does not have a usb connection!")}
            });


        //start the reactor thread. later this may be a threadpool. idk.
        thread::spawn(move || {
            let robot = arc_self;
            //a panic in one iteration (one bad packet, one handler) must not end the loop: that would stop blaze's
            //bulk reads for the rest of the teleop. log it and keep going
            while Self::is_running().load(Ordering::SeqCst) {
                if ROBOT_GENERATION.load(Ordering::SeqCst) != robot.generation {
                    log::error!("a newer opmode started before this robot loop saw its stop signal, exiting");
                    robot.stop_own_threads();
                    break;
                }
                if let Err(payload) = catch_unwind(AssertUnwindSafe(|| robot.run())) {
                    crate::log_panic("robot event loop", payload.as_ref());
                }
            }
            log::info!("main robot thread exited!");
        });
        //spawn MainThread. note that it *does not* have Robot access, which is intentional.
        //hardware things should be handled in hardware threads.
        thread::spawn(move || {
            //this thread waits for MainThread to panic or exit
            let thread = thread::spawn(move || {
                MainThread::new(t_tx, s_rx, func, later_telemetry, processors)
                    .run();
            });
            match thread.join() {
                Ok(_) => {/*kinda shouldn't happen I think*/}
                Err(it) => {
                    if let Some(_opmodestop) = it.downcast_ref::<OpModeStop>() {
                        log::info!("MainThread Stopped");
                    } else {
                        log::error!("user OpMode thread panicked: {:?}", it);
                        if Self::kill_channel().0.send(()).is_err() {
                            log::error!("could not notify robot loop after OpMode panic");
                        }
                    }
                }
            }
        });
    }
    fn run(&self) {
        //select! picks randomly between ready channels, so without this a stop request could wait behind a
        //pile of bulk reads whose handlers keep writing motor powers while the SDK is trying to stop the robot
        if Self::kill_channel().1.try_recv().is_ok() {
            self.on_kill_signal();
            return;
        }
        self.maybe_tick();
        let never_target = never();
        let never = never();
        let target_receiver = match self.target_receiver.as_ref() {
            Some(it) if !self.target_channel_dead.load(Ordering::Relaxed) => it,
            _ => &never_target,
        };
        select! {
            recv(target_receiver) -> msg => {
                match msg {
                    Ok(data) => {
                        log::trace!("got new target");
                        self.put_target(data);
                    }
                    Err(error) => {
                        //only rust MainThread code sends targets; java opmodes don't need it, so ignore the channel
                        log::error!("robot target channel disconnected: {}", error);
                        self.target_channel_dead.store(true, Ordering::Relaxed);
                    }
                }
            }
            recv(self.gamepad_receiver) -> msg => {
                match msg {
                    Ok(data) => {
                        log::trace!("got new gp");
                        let mut gp0 = Gamepad::new();
                        gp0.read_into(data.0.as_slice());
                        let mut gp1 = Gamepad::new();
                        gp1.read_into(data.1.as_slice());
                        for x in 0..self.gp_handlers.len() {
                            Self::catch_user_function(|| lock(&self.gp_handlers[x]).update(&self, &gp0, &gp1),
                                || format!("gp handler {}", x), &self.telemetry);
                            if Self::stop_requested() {
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        //static channel, can't actually happen
                        log::error!("gamepad channel disconnected: {}", error);
                    }
                }
            }
            recv(self.hub_0.receiver) -> msg => {
                match msg {
                    Ok(data) => {
                        log::trace!("got new packet");
                        self.handle_packet(data);
                    }
                    Err(error) => {
                        log::error!("hub 0 receive channel disconnected: {}", error);
                        crate::stop_after_transport_failure();
                    }
                }
            }
            recv(self.get_hub_1_receiver(&never)) -> msg => {
                match msg {
                    Ok(data) => {
                        log::trace!("got new packet - hub 2");
                        self.handle_packet(data);
                    }
                    Err(error) => {
                        log::error!("hub 1 receive channel disconnected: {}", error);
                        self.hub_1_channel_dead.store(true, Ordering::Relaxed);
                        if let Some(hub) = self.hub_1 {
                            crate::link_failure(hub.get_proxy().link_id());
                        }
                    }
                }
            }
            recv(get_property_channels().1) -> msg => {
                match msg {
                    Ok((key, value)) => {
                        log::info!("got new property - key `{}`, value `{}`", key, value);
                        for handler in &self.property_handlers {
                            Self::catch_user_function(|| lock(handler).update(&self, &key, &value),
                                || "property handler".to_string(), &self.telemetry);
                            if Self::stop_requested() {
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        //static channel, can't actually happen
                        log::error!("property channel disconnected: {}", error);
                    }
                }
            }
            recv(Self::kill_channel().1) -> _ => {
                self.on_kill_signal();
            }
            //wake up regularly even if nothing arrives, so on_tick runs (and can restart a lost bulk read chain)
            default(TICK_INTERVAL) => {}
        }
    }
    fn maybe_tick(&self) {
        let now = millis_now();
        let last = self.last_tick_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < TICK_INTERVAL.as_millis() as u64 {
            return;
        }
        self.last_tick_ms.store(now, Ordering::Relaxed);
        self.hub_0.resend_outputs_if_needed();
        if let Some(hub) = self.hub_1 {
            hub.resend_outputs_if_needed();
        }
        for (x, handler) in self.hub_0_handlers.iter().chain(self.hub_1_handlers.iter()).enumerate() {
            Self::catch_user_function(|| lock(handler).on_tick(&self), || format!("bulk read handler {} tick", x), &self.telemetry);
        }
    }
    ///what a robot loop superseded by a newer opmode cleans up: only its own helper threads. everything global
    ///(is_running, properties, interceptors, the scheduler) now belongs to the new robot
    fn stop_own_threads(&self) {
        for i in &self.kill_signal_txs {
            let _ = i.send(());
        }
    }
    fn on_kill_signal(&self) {
        log::info!("STOPPING OPMODE!");
        //should stop us from running
        Self::is_running().store(false, Ordering::SeqCst);
        log::info!("Opmode status --- running: {}", Self::is_running().load(Ordering::SeqCst));
        if let DirectProxy(proxy) = &self.hub_0.sdk_proxy {//clean up reactors in proxies
            proxy.remove_interceptors();
        }
        if let Some(hub) = &self.hub_1 {
            if let DirectProxy(proxy) = &hub.sdk_proxy {
                proxy.remove_interceptors();
            }
        }
        for i in &self.kill_signal_txs {
            log::info!("killing... {:?}", i.send(()));//just swallow any disconnect errors
        }
        for i in &self.on_kill_handlers {
            lock(i).on_kill(&self);
        }
        reset_properties();
    }
    fn get_hub_1_receiver<'a>(&self, never: &'a Receiver<Packet>) -> &'a Receiver<Packet> {
        match self.hub_1 {
            None => never,
            Some(it) => {
                if it.is_over_rs.is_some() || self.hub_1_channel_dead.load(Ordering::Relaxed) { never } else { &it.receiver }
            }
        }
    }
    fn handle_packet(&self, data: Packet) {
        match &data.payload_data {
            //Ack(_) => {/*ignore this. that's literally the _entire_ point of this project*/},
            _ => {
                log::trace!("handling packet 0 rn{}", data.reference_number);
                let reference = data.reference_number;
                let mut data = match self.hub_0.should_consume(&data) {
                    None => {
                        //handle expansion hub ig
                        Some(data)
                    }
                    Some(it) => {
                        for x in 0..self.hub_0_handlers.len() {
                            Self::catch_user_function(|| lock(&self.hub_0_handlers[x]).update_with_reference(&self, &it, reference),
                                                      || format!("hub 0 handler {}", x), &self.telemetry);
                            if Self::stop_requested() {
                                break;
                            }
                        }
                        None
                    }
                };
                for i2c in &self.i2c_devices {
                    match data {
                        None => {}
                        Some(it) => {
                            let mut device = lock(i2c);
                            data = device.maybe_consume_packet(&self, it);
                        }
                    };
                }
                if data.is_none() || self.hub_1.is_none() {
                    return;
                }
                log::trace!("handling packet 1 rn{}", data.as_ref().unwrap().reference_number);
                match self.hub_1.as_ref().unwrap().should_consume(data.as_ref().unwrap()) {
                    None => {
                        Some(data.unwrap())
                    }
                    Some(it) => {
                        for x in 0..self.hub_1_handlers.len() {
                            Self::catch_user_function(|| lock(&self.hub_1_handlers[x]).update_with_reference(&self, &it, reference),
                                                      || format!("hub 1 handler {}", x), &self.telemetry);
                            if Self::stop_requested() {
                                break;
                            }
                        }
                        None
                    }
                };
            }
        }
    }
    pub fn add_hub_0_handler<D>(&mut self, func: D) where D: BulkReadHandler + 'static {
        self.hub_0_handlers.push(Box::new(Mutex::new(func)));
    }
    pub fn add_hub_1_handler<D>(&mut self, func: D) where D: BulkReadHandler + 'static {
        self.hub_1_handlers.push(Box::new(Mutex::new(func)));
    }
    pub fn add_gp_handler<D>(&mut self, func: D) where D: GamepadHandler + 'static {
        self.gp_handlers.push(Box::new(Mutex::new(func)));
    }
    pub fn add_property_handler<D>(&mut self, func: D) where D: PropertyHandler + 'static {
        self.property_handlers.push(Box::new(Mutex::new(func)));
    }
    pub fn add_on_kill_handler<D>(&mut self, func: D) where D: OnKillHandler + 'static {
        self.on_kill_handlers.push(Box::new(Mutex::new(func)));
    }
    pub fn add_i2c_device<Device: 'static, T: 'static, R: 'static>(&mut self, device: Box<Device>, handlers: Vec<Box<dyn I2CDeviceHandler<Device, T, R>>>) where Device: I2CDevice<T, R>, R: Into<u8>, T: From<(u8, Vec<u8>)> {
        let both = I2CDevicePair { device, handlers };
        self.i2c_devices.push(Mutex::new(Box::new(both)));
    }
    pub fn add_update_processor(&mut self, func: fn(&mut MainThread, &Box<dyn ThreadSafe>) -> ()) {
        self.init_update_processors.push(func);
    }
    pub fn set_main_thread(&mut self, func: fn(&mut MainThread) -> ()) {
        self.main_thread_func = Some(func);
    }
    ///get a certain type of target
    pub fn target<T>(&self) -> Option<T> where T: ThreadSafe + Clone {
        let read = self.handler_target.read().expect("could not lock handler target for read");
        let x = read.get(&TypeId::of::<T>());
        if let Some(x) = x {
            x.as_any().downcast_ref::<T>().cloned()
        } else {
            None
        }
    }
    ///this is private, should only be called when we got something from the channel
    fn put_target(&self, state: Box<dyn ThreadSafe>) {
        let x = self.handler_target.write();
        let mut write = x.expect("could not get handler target lock");
        log::info!("target types: {:?}, {:?}, {:?}", state.type_id(), (*state).type_id(), (*state).as_any().type_id());
        write.insert((*state).as_any().type_id(), state);
    }
    pub fn send_state_update<T>(&self, s: T) where T: ThreadSafe {
        if self.state_updater.as_ref().is_none_or(|sender| sender.send(Box::new(s)).is_err()) {
            log::error!("state update receiver disconnected");
        }
    }
    pub(crate) fn catch_user_function<F, R>(func: F, error_func: R, telemetry: &Telemetry) where F: FnOnce() -> () + UnwindSafe, R: FnOnce() -> String {
        let result = catch_unwind(func);
        match result {
            Ok(_) => {}
            Err(it) => {
                //keep the opmode running: one failed handler call is better than a robot that stops mid-match
                let err = error_func();
                crate::log_panic(&err, it.as_ref());
                telemetry.add_string("ERROR DURING FUNCTION (check logcat)", &err);
            }
        }
    }
    pub fn add_proxy_interceptor_hub_0<D>(&mut self, func: D) where D: SdkPacketHandler + 'static {
        let list = self.proxy_interceptors_init_hub_0.as_mut().unwrap();
        list.push(Box::new(func));
    }
    pub fn add_proxy_interceptor_hub_1<D>(&mut self, func: D) where D: SdkPacketHandler + 'static {
        let list = self.proxy_interceptors_init_hub_1.as_mut().unwrap();
        list.push(Box::new(func));
    }
    pub fn try_get_proxies(&self) -> Vec<&Proxy> {
        if let DirectProxy(p_0) = &self.hub_0.sdk_proxy {
            //make sure we have a real proxy.
            if let Some(it) = self.hub_1 {
                //we have an ex hub
                if let DirectProxy(it) = &it.sdk_proxy {
                    //we have a usb connection
                    vec![p_0, it]
                } else {
                    //we do not have an usb connection
                    vec![p_0]
                }
            } else {
                //we do not have an ex hub
                vec![p_0]
            }
        } else { panic!("could not find any real proxies!") }
    }
    pub fn get_property(&self, key: &str) -> Option<String> {
        get_prop(key)
    }
    ///the names of all properties java has given us
    pub fn get_properties(&self, _key: &str) -> Vec<String> {
        get_property_names()
    }
    pub fn check_property_names(&self, keys: &[&str]) -> bool {
        for i in keys {
            if !properties_contains(*i) {
                return false
            }
        }
        true
    }
    pub fn add_kill_signal_sender(&mut self, rx: Sender<()>) {
        log::info!("adding kill signal... {}", self.kill_signal_txs.len());
        self.kill_signal_txs.push(rx);
    }
}
pub trait GamepadHandler: Send + UnwindSafe {
    fn update(&mut self, robot: &Robot, gp0: &Gamepad, gp1: &Gamepad);
}
pub trait BulkReadHandler: Send + UnwindSafe {
    fn update(&mut self, robot: &Robot, data: &LynxGetBulkDataResponseData);
    ///like update, plus the response's reference number (= the message number of the request it answers)
    fn update_with_reference(&mut self, robot: &Robot, data: &LynxGetBulkDataResponseData, _reference: u8) {
        self.update(robot, data)
    }
    ///called about every TICK_INTERVAL whether or not data arrived (e.g. to notice a lost response)
    fn on_tick(&mut self, _robot: &Robot) {}
}
pub trait PropertyHandler: Send + UnwindSafe {
    fn update(&mut self, robot: &Robot, key: &str, value: &str);
}
pub trait OnKillHandler: Send + UnwindSafe {
    fn on_kill(&mut self, robot: &Robot);
}
pub struct MainThread {
    target: HashMap<TypeId, Box<dyn ThreadSafe>>,
    target_sender: Sender<Box<dyn ThreadSafe>>,
    state_receiver: Receiver<Box<dyn ThreadSafe>>,
    state: HashMap<TypeId, Box<dyn ThreadSafe>>,
    function: Option<fn(&mut Self) -> ()>,
    processors: Option<Vec<fn(&mut MainThread, &Box<dyn ThreadSafe>) -> ()>>,
    pub telemetry: Telemetry,
}
impl MainThread {
    fn new(target_sender: Sender<Box<dyn ThreadSafe>>, state_receiver: Receiver<Box<dyn ThreadSafe>>, func: Option<fn(&mut Self) -> ()>, telemetry: Telemetry,  processors: Vec<fn(&mut MainThread, &Box<dyn ThreadSafe>) -> ()>) -> MainThread {
        MainThread {target: HashMap::new(), target_sender, state_receiver, state: HashMap::new(), function: func, processors: Some(processors), telemetry}
    }
    fn run(&mut self) {
        let func = self.function;
        if let Some(func) = func {
            func(self);
        }
        while self.is_running() {
            self.wait_for_status(|_| false);
        }
    }
    ///this both sets the local target and sends it over.
    pub fn put_target<T>(&mut self, target: T) where T: ThreadSafe{
        self.maybe_panic();
        if self.target_sender.send(target.clone_box()).is_err() {
            log::error!("robot target receiver disconnected");
            return;
        }
        log::trace!("mainthread storing typeid: {:?}", target.type_id());
        self.target.insert(target.type_id(), Box::new(target));
    }
    pub fn get_target<T>(&self) -> Option<&T> where T: ThreadSafe {
        log::trace!("trying to get... {:?}", &TypeId::of::<T>());
        let x = self.target.get(&TypeId::of::<T>());
        if let Some(x) = x {
            x.as_any().downcast_ref()
        } else {
            None
        }
    }
    pub fn get_status<T>(&self) -> Option<T> where T: ThreadSafe + Clone {
        let x = self.state.get(&TypeId::of::<T>());
        if let Some(x) = x {
            let data: Option<&T> = x.as_any().downcast_ref::<T>();
            if let Some(t) = data {
                Some(t.clone())
            } else { None }
        } else {
            None
        }
    }
    ///tries to grab a new status, waiting on the channel for timeout time. Returns the TypeId of whatever it got, without the Box
    pub fn try_wait_for_next_status(&mut self, timeout: Duration) -> Option<TypeId> {
        let x = self.state_receiver.recv_timeout(timeout);
        if let Ok(x) = x {
            //careful: (*x).type_id() would be the TypeId of `dyn ThreadSafe` itself. go through as_any for the real type
            let td = x.as_any().type_id();
            self.state.insert(td, x.clone_box());
            self.process(x);
            Some(td)
        } else {
            None
        }
    }
    fn process(&mut self, data: Box<dyn ThreadSafe>) -> Box<dyn ThreadSafe> {
        //take them out, use them, reinsert them. whyyyyyyy
        let processors = self.processors.take().unwrap();
        for x in &processors {
            x(self, &data);
        }
        let _ = self.processors.insert(processors);

        data
    }
    ///call this to wait for a certain status. we will keep receiving new updates and allowing you to do whatever logic you want to check.
    /// return true when you want to continue. fyi your function will be called every 10 ish millis, not just when you receive something
    pub fn wait_for_status(&mut self, mut good: impl FnMut(&mut Self) -> bool) {
        while !good(self) {
            //10 ms is arbitrary, just to keep us from locking indefinitely
            self.try_wait_for_next_status(Duration::from_millis(10));
            self.maybe_panic();
        }
    }
    pub fn wait_for_status_type<T>(&mut self, mut good: impl FnMut(&mut Self, T) -> bool) where T: ThreadSafe + Clone {
        loop {
            if let Some(data) = self.get_status::<T>() {
                if good(self, data) {
                    return;
                }
            }
            //10 ms is arbitrary, just to keep us from locking indefinitely
            self.try_wait_for_next_status(Duration::from_millis(10));
            self.maybe_panic();
        }
    }
    pub fn is_running(&self) -> bool {
       Robot::is_running().load(Ordering::SeqCst)
    }
    fn maybe_panic(&self) {
        if !self.is_running() {
            panic_any(OpModeStop::default())
        }
    }
}
pub(crate) trait Interceptor: Send + Sync + RefUnwindSafe {
    fn intercept(&mut self, pack: Packet, send: &Sender<Packet>) -> Option<Packet>;
}
struct InterceptorData {
    func: Box<dyn SdkPacketHandler>,
    robot: Arc<Robot>
}
impl Interceptor for InterceptorData {
    fn intercept(&mut self, pack: Packet, send: &Sender<Packet>) -> Option<Packet> {
        self.func.handle_packet(self.robot.as_ref(), pack, send)
    }
}
impl<'a> InterceptorData {
    fn new(func: Box<dyn SdkPacketHandler>, robot: Arc<Robot>) -> InterceptorData {
        InterceptorData {func, robot}
    }
}

pub trait SdkPacketHandler: Send + Sync + UnwindSafe + RefUnwindSafe {
    fn handle_packet(&mut self, robot: &Robot, packet: Packet, to_reader: &Sender<Packet>) -> Option<Packet>;
    //msgnum = refnum
    fn try_get_sender<'a>(&self, robot: &'a Robot, addr: u8) -> Option<&'a Sender<Packets>> {
        Some(&self.try_get_hub(robot, addr)?.sender)
    }
    fn try_get_hub(&self, robot: &Robot, addr: u8) -> Option<&'static LynxHub> {
        if robot.hub_0.module.module_addr == addr {
            Some(&robot.hub_0)
        } else if let Some(hub) = robot.hub_1.as_ref() {
            if hub.module.module_addr == addr {
                Some(robot.hub_1.as_ref()?)
            } else {None}
        } else {None}
    }
}
///This tells us whether a main thread panic was intentional or not.
#[derive(Debug, Copy, Clone, Default)]
pub struct OpModeStop {}


impl<T> ThreadSafe for T
where
    T: Clone + PartialEq + Send + Sync + 'static,
{
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn clone_box(&self) -> Box<dyn ThreadSafe> {
        Box::new(self.clone())
    }
    fn eq_box(&self, other: &dyn ThreadSafe) -> bool {
        other
            .as_any()
            .downcast_ref::<T>()
            .map_or(false, |a| a == self)
    }
}

// You also need as_any for downcasting
use std::any::{Any, TypeId};
use std::collections::HashMap;
use unsafe_any::UnsafeAnyExt;

pub trait ThreadSafe: Send + Sync + 'static {
    fn as_any(&self) -> &dyn Any;
    fn clone_box(&self) -> Box<dyn ThreadSafe>;
    fn eq_box(&self, other: &dyn ThreadSafe) -> bool;
}
pub use unsafe_any;
unsafe impl UnsafeAnyExt for dyn ThreadSafe {

}
#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, PartialEq, Debug)]
    struct Position(f64);
    #[derive(Clone, PartialEq, Debug)]
    struct Velocity(f64);

    #[test]
    fn statuses_are_stored_by_their_concrete_type() {
        let (target_tx, _target_rx) = unbounded();
        let (state_tx, state_rx) = unbounded::<Box<dyn ThreadSafe>>();
        let mut main = MainThread::new(target_tx, state_rx, None, Telemetry::disconnected(), vec![]);
        state_tx.send(Box::new(Position(1.0))).unwrap();
        state_tx.send(Box::new(Velocity(2.0))).unwrap();
        assert_eq!(main.try_wait_for_next_status(Duration::ZERO), Some(TypeId::of::<Position>()));
        assert_eq!(main.try_wait_for_next_status(Duration::ZERO), Some(TypeId::of::<Velocity>()));
        assert_eq!(main.get_status::<Position>(), Some(Position(1.0)));
        assert_eq!(main.get_status::<Velocity>(), Some(Velocity(2.0)));
    }
}
