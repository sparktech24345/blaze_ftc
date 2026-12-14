use crate::control::robot::{BulkReadHandler, Robot};
use crate::serialization::i2c_comms::i2c_device::I2CDeviceHandler;
use crate::serialization::i2c_comms::pinpoint_i2c::{PinpointI2C, PinpointRegister, PinpointSnapshot};
use crate::{catch_opmode, get_servo_hubs_init_data, BLAZEFTC_CLASS, JAVA_VM, HUB_1};
use crossbeam_channel::{select, unbounded, Receiver, Sender, TryRecvError};
use jni::errors::Error;
use jni::objects::{JByteArray, JClass, JObject, JString};
use jni::{jni_sig, jni_str, Env, JValue};
use std::{str, thread};
use std::fmt::Debug;
use std::pin::pin;
use std::time::{Duration, Instant};
use jni::sys::{jbyte, jsize};
use crate::control::hardware::LynxHub;
use crate::serialization::command_data::CommandData;
use crate::serialization::i2c_comms::octoquad_i2c::{OctoQuadI2C, OctoQuadRegisters, OctoQuadSnapshot, ReadMode};
use crate::serialization::lynx_commands::base_lynx_command::LynxCommand::LynxGetBulkDataCommand;
use crate::serialization::lynx_commands::lynx_commands::{LynxGetBulkDataCommandData, LynxGetBulkDataResponseData};
use crate::telemetry::telemetry::{get_allowed_to_send_dangerous_packets, get_class_loader, load_class};
use crate::threads::repeating_scheduler::Order;

pub struct JNICrossPinpointHandler {
    snapshot_tx: Sender<PinpointSnapshot>,
    resend_rx: Receiver<bool>,
    sending: bool,
    datas: usize,
    scheduled: bool,
}
impl I2CDeviceHandler<PinpointI2C, PinpointSnapshot, PinpointRegister> for JNICrossPinpointHandler {
    fn handle(&mut self, _: &Robot, device: &mut Box<PinpointI2C>, data: &PinpointSnapshot) {
        if self.datas < 5 {
            log::info!("got a pinpoint data! {}", self.datas)
        }
        handle_keep_sending(&self.resend_rx, &mut self.sending);
        if self.sending && !self.scheduled {
            device.fire_bulk_read_request();
        }
        if let Err(it) =  self.snapshot_tx.send((*data).clone()) {
            log::info!("snapshot tx null!!! ignoring... {}", it);
            self.sending = false;
        }
        self.datas += 1;
    }
    //o=outer, i=inner
}
impl JNICrossPinpointHandler {
    pub fn put_on_robot(robot: &mut Robot, orders: &mut Vec<Order>) -> Option<()> {
        log::info!("running jni put on robot: {:?}, {:?}, {:?}, {:?}",
            robot.get_property("internalPinpointHub"),
            robot.get_property("internalPinpointBus"),
            robot.get_property("internalPinpointCallbackName"),
            robot.get_property("internalPinpointUpdateFreq")
        );
        let hub = if robot.get_property("internalPinpointHub")?.eq_ignore_ascii_case("hub0") {
            robot.hub_0
        } else { robot.hub_1? };

        log::info!("abt to get pinpoint bus id");
        let mut pinpoint = if let Ok(bus_id) = robot.get_property("internalPinpointBus")?.parse::<u8>() {
            //0 <= bus_id <= 4, I think
            //i2c addr is hardcoded
            PinpointI2C::new(hub, bus_id, 49)
        } else {return None;};

        let (order_m_tx, order_m_rx) = unbounded();
        let sch = if let Some(freq) = robot.get_property("internalPinpointUpdateFreq")
                && hub.is_over_rs.is_none() {
            let micros: u64 = freq.parse().unwrap_or(10_000);//10 ms default
            let cmd = pinpoint.get_read_lynx_command();
            let func = pinpoint.fire_bulk_read_req_func();
            let order = Order::new(Duration::ZERO, Duration::from_micros(micros), func)
                .set_pause_receiver(order_m_rx);
            pinpoint.mistake_alert_sender = Some(order_m_tx);
            orders.push(order);
            true
        } else {
            log::info!("firing pinpoint!");
            pinpoint.fire_bulk_read_request();
            false
        };

        let cb_name = robot.get_property("internalPinpointCallbackName")?;
        let handler = Self::new(cb_name, robot, sch);
        robot.add_i2c_device(Box::new(pinpoint), vec![Box::new(handler)]);
        Some(())
    }
    fn new(name: String, robot: &mut Robot, scheduled: bool) -> JNICrossPinpointHandler {
        log::info!("creating new jni cross handler!");
        let (snapshot_tx, snapshot_rx) = unbounded();
        let (resend_tx, resend_rx) = unbounded();
        let (kill_tx, kill_rx) = unbounded();
        robot.add_kill_signal_sender(kill_tx);
        spawn_java_thread(name, resend_tx, snapshot_rx, kill_rx, false);
        JNICrossPinpointHandler { snapshot_tx, resend_rx, sending: true, datas: 0, scheduled }
    }
}


pub struct JNICrossOctoQuadHandler {
    snapshot_tx: Sender<OctoQuadSnapshot>,
    resend_rx: Receiver<bool>,
    sending: bool,
    datas: usize,
    scheduled: bool,
}
impl I2CDeviceHandler<OctoQuadI2C, OctoQuadSnapshot, OctoQuadRegisters> for JNICrossOctoQuadHandler {
    fn handle(&mut self, _: &Robot, device: &mut Box<OctoQuadI2C>, data: &OctoQuadSnapshot) {
        if self.datas < 5 {
            log::info!("got an octoquad data! {}", self.datas)
        }
        handle_keep_sending(&self.resend_rx, &mut self.sending);
        if self.sending && !self.scheduled {
            device.fire_bulk_read_request();
        }
        if let Err(it) =  self.snapshot_tx.send((*data).clone()) {
            log::info!("snapshot tx null!!! ignoring... {}", it);
            self.sending = false;
        }
        self.datas += 1;
    }
    //o=outer, i=inner
}
impl JNICrossOctoQuadHandler {
    pub fn put_on_robot(robot: &mut Robot, orders: &mut Vec<Order>) -> Option<()> {
        log::info!("running jni put on robot: {:?}, {:?}, {:?}, {:?}, {:?}",
            robot.get_property("internalOctoquadHub"),
            robot.get_property("internalOctoquadBus"),
            robot.get_property("internalOctoquadCallbackName"),
            robot.get_property("internalOctoquadUpdateFreq"),
            robot.get_property("internalOctoquadReadMode")
        );
        let hub = if robot.get_property("internalOctoquadHub")?.eq_ignore_ascii_case("hub0") {
            robot.hub_0
        } else { robot.hub_1? };

        log::info!("abt to get octoquad bus id");
        let mut octoquad = if let Ok(bus_id) = robot.get_property("internalOctoquadBus")?.parse::<u8>() {
            //0 <= bus_id <= 4, I think
            //i2c addr is hardcoded
            OctoQuadI2C::new(hub, bus_id, 0x30, ReadMode(robot.get_property("internalOctoquadReadMode")?.parse::<u8>().ok()?))
        } else {return None;};

        let (order_m_tx, order_m_rx) = unbounded();
        let sch = if let Some(freq) = robot.get_property("internalOctoquadUpdateFreq")
            && hub.is_over_rs.is_none() {
            let micros: u64 = freq.parse().unwrap_or(10_000);//10 ms default
            let func = octoquad.fire_bulk_read_req_func();
            let order = Order::new(Duration::ZERO, Duration::from_micros(micros), func)
                .set_pause_receiver(order_m_rx);
            octoquad.mistake_alert_sender = Some(order_m_tx);
            orders.push(order);
            true
        } else {
            log::info!("firing octoquad!");
            octoquad.fire_bulk_read_request();
            false
        };

        let cb_name = robot.get_property("internalOctoquadCallbackName")?;
        let handler = Self::new(cb_name, robot, sch);
        robot.add_i2c_device(Box::new(octoquad), vec![Box::new(handler)]);
        Some(())
    }
    fn new(name: String, robot: &mut Robot, scheduled: bool) -> Self {
        log::info!("creating new jni cross handler!");
        let (snapshot_tx, snapshot_rx) = unbounded();
        let (resend_tx, resend_rx) = unbounded();
        let (kill_tx, kill_rx) = unbounded();
        robot.add_kill_signal_sender(kill_tx);
        spawn_java_thread(name, resend_tx, snapshot_rx, kill_rx, false);
        Self { snapshot_tx, resend_rx, sending: true, datas: 0, scheduled }
    }
}

pub struct JNICrossBulkReadHandler {
    bulk_data_tx: Sender<LynxGetBulkDataResponseData>,
    resend_rx: Receiver<bool>,
    sending: bool,
    datas: usize,
    hub: &'static LynxHub,
    scheduled: bool,
    chain: BulkReadChain,
    restarts: usize,
}
///bookkeeping for the bulk read request chain: each response to one of our requests triggers the next request
struct BulkReadChain {
    ///message numbers of our requests that haven't been answered yet. only a response to one of these continues
    ///the chain, so a late response to a request we already gave up on can't start a second chain
    in_flight: Vec<u8>,
    ///how many requests we keep in flight (attachBulkRead property, normally 1)
    chains: usize,
    ///last time a response to one of our requests arrived, or we (re)started the chain
    last_activity: Instant,
}
impl BulkReadChain {
    fn new(in_flight: Vec<u8>, chains: usize, now: Instant) -> Self {
        BulkReadChain { in_flight, chains, last_activity: now }
    }
    ///a response arrived. returns whether it answered one of our requests, i.e. whether to send the next one
    fn on_response(&mut self, reference: u8, now: Instant) -> bool {
        if let Some(index) = self.in_flight.iter().position(|it| *it == reference) {
            self.in_flight.swap_remove(index);
            self.last_activity = now;
            true
        } else { false }
    }
    ///how many requests to send now because the outstanding ones look lost. forgets those, so if their responses
    ///still come they are only data
    fn restart_if_lost(&mut self, now: Instant) -> usize {
        if now.saturating_duration_since(self.last_activity) < BULK_READ_LOST_AFTER {
            return 0;
        }
        self.in_flight.clear();
        self.last_activity = now;
        self.chains
    }
    fn sent(&mut self, id: u8) {
        self.in_flight.push(id);
    }
}
///each bulk read response triggers the next request, so one lost response (checksum error, usb resync) would
///end the chain and freeze that hub's data for the rest of the opmode. a response normally takes ~2 ms, so after
///this long without one, assume it was lost and send a new request
const BULK_READ_LOST_AFTER: Duration = Duration::from_millis(100);
impl BulkReadHandler for JNICrossBulkReadHandler {
    fn update(&mut self, robot: &Robot, data: &LynxGetBulkDataResponseData) {
        //without a reference number we can't tell which request this answers: deliver it, don't touch the chain
        self.deliver(data);
    }
    fn update_with_reference(&mut self, _robot: &Robot, data: &LynxGetBulkDataResponseData, reference: u8) {
        if self.datas < 5 {
            log::info!("got a br data! {}", self.datas)
        }
        handle_keep_sending(&self.resend_rx, &mut self.sending);
        if self.chain.on_response(reference, Instant::now()) && self.sending && !self.scheduled {
            self.send_request();
        }
        //a response we weren't waiting for (late answer to a request we already replaced) is still fresh data
        self.deliver(data);
    }
    fn on_tick(&mut self, _robot: &Robot) {
        handle_keep_sending(&self.resend_rx, &mut self.sending);
        if !self.sending || self.scheduled {
            return;
        }
        let to_send = self.chain.restart_if_lost(Instant::now());
        if to_send == 0 {
            return;
        }
        self.restarts += 1;
        if self.restarts <= 5 || self.restarts % 100 == 0 {
            log::info!("no bulk read response from hub {} for {:?}, sending a new request (restart #{})",
                self.hub.module.module_addr, BULK_READ_LOST_AFTER, self.restarts);
        }
        for _ in 0..to_send {
            self.send_request();
        }
    }
}
impl JNICrossBulkReadHandler {
    fn send_request(&mut self) {
        if let Some(id) = self.hub.send_bulk_read() {
            self.chain.sent(id);
        }
    }
    fn deliver(&mut self, data: &LynxGetBulkDataResponseData) {
        match self.bulk_data_tx.send((*data).clone()) {
            Ok(()) => {}
            Err(it) => {
                log::info!("snapshot tx null!!! ignoring... {}", it);
                //self.sending = false;
            }
        }
        self.datas += 1;
    }
}
impl JNICrossBulkReadHandler {
    pub fn put_on_robot(robot: &mut Robot, is_ctrl: bool, orders: &mut Vec<Order>) -> Option<()> {
        let ctrl = if is_ctrl { "chub" } else { "exhub" };
        let num = robot.get_property(&format!("attachBulkRead{}", ctrl))?
            .parse().unwrap_or(1);
        let callback_name = robot.get_property(&format!("bulkReadCallbackName{}", ctrl))?;
        log::info!("running jni put on robot: {:?}, {:?}",
            num,
            callback_name
        );
        let hub = if is_ctrl {
            robot.hub_0
        } else { robot.hub_1? };

        log::info!("get prop {}: {:?}", format!("bulkReadUpdateFreq{}", ctrl), robot.get_property(&format!("bulkReadUpdateFreq{}", ctrl)));
        let mut first_requests = vec![];
        let allowed = is_ctrl || (HUB_1.get().map(|it| it.is_over_rs.is_none()) == Some(true));
        let sched = if let Some(freq) = robot.get_property(&format!("bulkReadUpdateFreq{}", ctrl)) && allowed {
            let micros: u64 = freq.parse().unwrap_or(5_000);//5 ms default
            log::info!("setting up scheduled bulk reads ch:{}, {} micros", is_ctrl, micros);
            let order = Order::new(Duration::ZERO, Duration::from_micros(micros), Box::new(|| {
                hub.send_bulk_read();
            }));
            orders.push(order);
            true
        } else {
            log::info!("firing bulk reads!");
            for _ in 0..num {
                if let Some(id) = hub.send_bulk_read() {
                    first_requests.push(id);
                }
                thread::sleep(Duration::from_millis(1)); //start them staggered
            }
            false
        };

        let handler = Self::new(callback_name, robot, hub, sched, first_requests, num.max(1));
        if is_ctrl {robot.add_hub_0_handler(handler)} else {robot.add_hub_1_handler(handler)};
        Some(())
    }
    fn new(name: String, robot: &mut Robot, hub: &'static LynxHub, scheduled: bool, in_flight: Vec<u8>, chains: usize) -> Self {
        log::info!("creating new jni cross handler! (br)");
        let (bulk_data_tx, bulk_data_rx) = unbounded();
        let (resend_tx, resend_rx) = unbounded();
        let (kill_tx, kill_rx) = unbounded();
        robot.add_kill_signal_sender(kill_tx);
        spawn_java_thread(name, resend_tx, bulk_data_rx, kill_rx, true);
        Self { bulk_data_tx, resend_rx, sending: true, datas: 0, hub, scheduled, chain: BulkReadChain::new(in_flight, chains, Instant::now()), restarts: 0 }
    }
}
fn handle_keep_sending(resend_rx: &Receiver<bool>, sending: &mut bool) {
    match resend_rx.try_recv() {
        Ok(it) => {
            if *sending && !it {
                *sending = false;
                log::info!("java middleware ordered to stop")
            }
            //if !get_allowed_to_send_dangerous_packets() {
            //    self.sending = false;
            //}
        }
        Err(it) => {
            if it.is_disconnected() {
                //if not disconnected it errored because there's nothing in the channel
                //on the other hand. if the channel was dc normally, it should have had a normal
                //false in it which would get processed first so we can ignore this error
                log::info!("resend_rx null! err: {} ignore", it);
                //self.sending = false;
            }
        }
    }
}
fn spawn_java_thread<T>(name: String, resend_tx: Sender<bool>, data_rx: Receiver<T>, kill_rx: Receiver<()>, is_bulk_callback: bool) where T: Into<Vec<u8>> + Send + Debug + 'static {
    let _ = thread::spawn(move || {
        catch_opmode(move || {
            log::info!("spawning java talk thread... br");
            let vm = JAVA_VM.get().unwrap();
            log::info!("java br thread result: {:?}", vm.attach_current_thread(move |env: &mut Env| -> Result<(), Error> {
                    java_thread(env, name, resend_tx, data_rx, kill_rx, is_bulk_callback);
                    log::info!("java br thread shutting down...");
                    Ok(())
                }));
            log::info!("JAVA THREAD EXITED br");
        }, "java closure thread");
    });
}
fn java_thread<T>(env: &mut Env, name: String, resend_tx: Sender<bool>, data_rx: Receiver<T>, kill_rx: Receiver<()>, is_bulk_callback: bool) where T: Into<Vec<u8>> + Send + Debug + 'static {
    log::info!("running java thread!!!");
    let resend_tx = resend_tx;//force keep it? idk.
    let object: &JObject = BLAZEFTC_CLASS.get().unwrap().as_obj();
    let class_loader = get_class_loader(env, object);
    let blazeftc_class = load_class(env, &class_loader, "dev.anygeneric.blazeftc.BlazeFTC");

    let name_for_log = name.clone();
    let mut failures: usize = 0;
    let jstr: JString = env
        .new_string(name)
        .expect("could not create java string - pinpoint jni");

    //java has always been handed (at least) 40 bytes, so keep that, but grow for bigger data (e.g. octoquad)
    let mut arr = env.byte_array_from_slice(&vec![0b0; 40])
        .expect("could not create java bytes - pinpoint jni");
    let mut running = true;
    while running {
        select! {
                recv(kill_rx) -> msg => {
                    let _ = resend_tx.send(false);
                    log::info!("java thread got kill signal!");
                    running = false;
                }
                recv(data_rx) -> mut msg => {
                    while !data_rx.is_empty() {
                        msg = data_rx.recv();
                    }
                    let msg: T = match msg {
                        Ok(it) => it,
                        Err(_) => {
                            //the handler feeding us is gone (the robot shut down). this is a normal way to stop,
                            //panicking here would go through catch_opmode() and stop the opmode
                            log::info!("java thread data channel closed, stopping");
                            break;
                        }
                    };
                    let in_bytes: Vec<jbyte> = msg.into().into_iter().map(|it| it as jbyte).collect();
                    match deliver_to_java(env, &blazeftc_class, &jstr, &mut arr, &in_bytes) {
                        Ok(java_wants_stop) => {
                            if java_wants_stop {
                                let _ = resend_tx.send(false);
                                log::info!("got out bytes 0!!!");
                                running = false;
                            }
                        }
                        Err(error) => {
                            //one failed callback (a java exception, a jni hiccup) must not end this thread: then this
                            //hub's data would stop reaching java for the rest of the opmode. drop this update and go on
                            if env.exception_check() {
                                env.exception_describe();
                                env.exception_clear();
                            }
                            failures += 1;
                            if failures <= 5 || failures % 100 == 0 {
                                log::error!("java callback {} failed ({} times): {}", name_for_log, failures, error);
                            }
                        }
                    }
                    //so... we shut down if we get a kill channel signal *or* java sends us a [0] array.
                }
            }
    }
    log::info!("java thread returning dc: {:?}/{:?}", kill_rx.try_recv(), data_rx.try_recv());
}
///hands one update to java's BlazeFTC.sendBytes. returns whether java asked us to stop (it returned [0])
fn deliver_to_java<'local>(env: &mut Env<'local>, blazeftc_class: &JClass, jstr: &JString, arr: &mut JByteArray<'local>, in_bytes: &[jbyte]) -> Result<bool, Error> {
    //java has always been handed (at least) 40 bytes, so keep that, but grow for bigger data (e.g. octoquad)
    if in_bytes.len() > arr.len(env)? {
        let bigger = env.byte_array_from_slice(&vec![0u8; in_bytes.len()])?;
        //this thread never pops its jni frame, so free local refs we're done with
        env.delete_local_ref(std::mem::replace(arr, bigger));
    }
    arr.set_region(env, 0, in_bytes)?;
    let output = env.call_static_method(blazeftc_class, jni_str!("sendBytes"),
            jni_sig!("(Ljava/lang/String;[B)[B"),
            &[JValue::Object(jstr), JValue::Object(arr)])?
        .l()?;
    if output.is_null() {
        return Ok(false);
    }
    let output = JByteArray::cast_local(env, output)?;
    //only the [0] "stop" answer matters; don't copy anything bigger
    let stop = match output.len(env) {
        Ok(1) => {
            let mut first = [0 as jbyte; 1];
            output.get_region(env, 0, &mut first).map(|_| first[0] == 0)
        }
        Ok(_) => Ok(false),
        Err(error) => Err(error),
    };
    //free it on every path: this thread never pops its jni frame
    env.delete_local_ref(output);
    stop
}

#[cfg(test)]
mod bulk_read_chain_tests {
    use super::*;

    #[test]
    fn only_responses_to_our_requests_continue_the_chain() {
        let t0 = Instant::now();
        let mut chain = BulkReadChain::new(vec![7], 1, t0);
        assert!(chain.on_response(7, t0), "answer to our request continues the chain");
        assert!(!chain.on_response(7, t0), "the same request can't be answered twice");
        assert!(!chain.on_response(9, t0), "a response we never asked for doesn't continue it");
    }

    #[test]
    fn a_lost_response_restarts_the_chain_once() {
        let t0 = Instant::now();
        let mut chain = BulkReadChain::new(vec![7], 1, t0);
        assert_eq!(chain.restart_if_lost(t0 + Duration::from_millis(50)), 0, "not lost yet");
        assert_eq!(chain.restart_if_lost(t0 + BULK_READ_LOST_AFTER), 1, "lost: send one new request");
        chain.sent(8);
        assert_eq!(chain.restart_if_lost(t0 + BULK_READ_LOST_AFTER + Duration::from_millis(10)), 0, "just restarted");
    }

    #[test]
    fn a_late_response_after_a_restart_does_not_start_a_second_chain() {
        let t0 = Instant::now();
        let mut chain = BulkReadChain::new(vec![7], 1, t0);
        //request 7 is slow, we give up on it and send 8
        assert_eq!(chain.restart_if_lost(t0 + BULK_READ_LOST_AFTER), 1);
        chain.sent(8);
        //now 7's late response arrives: it's data, but must not trigger another request
        assert!(!chain.on_response(7, t0 + BULK_READ_LOST_AFTER + Duration::from_millis(1)));
        //8's response continues the one chain
        assert!(chain.on_response(8, t0 + BULK_READ_LOST_AFTER + Duration::from_millis(2)));
        chain.sent(9);
        assert_eq!(chain.in_flight, vec![9], "exactly one request in flight");
    }
}
