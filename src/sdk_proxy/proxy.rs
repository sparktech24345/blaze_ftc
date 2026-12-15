use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};
use crossbeam_channel::{unbounded, Receiver, RecvTimeoutError, Sender};
use crate::control::hardware::LynxHub;
use crate::control::robot::{Interceptor, Robot};
use crate::sdk_proxy::read_proxy::generate_read_sdk_proxy;
use crate::sdk_proxy::send_proxy::{generate_write_sdk_proxy, MessageList};
use crate::serialization::packet::{Packet, Packets};
use crate::threads::timing_analyzer::TimingAnalyzer;

pub static TIMING_TRACKER: LazyLock<TimingAnalyzer> = LazyLock::new(|| TimingAnalyzer::new());
pub struct Proxy {
    running: &'static AtomicBool,
    ///0 = control hub uart link, 1 = expansion hub usb link (see crate::link_failure)
    id: u8,
    /**
     * This is the channel that the sdk should send into
     */
    sdk_send: Sender<Packet>,
    /**
     * This is the channel that the sdk should read from
     */
    sdk_receive: Receiver<Packet>,
    /**
     * this sends to sdk_receive. have fun!
     */
    sdk_receive_input: Sender<Packet>,
    sdk_buffer: (Sender<u8>, Receiver<u8>),
    sdk_has_received: AtomicBool,
    ftc_packets: Arc<Mutex<Vec<IdTransform>>>,
    /**
     * these are called for input packets. They can return None to stop a packet. They can also
     * return mutated packets
     */
    interceptors: Mutex<Vec<Box<dyn Interceptor>>>,
    pub message_list: Arc<MessageList>,
}
impl Proxy {
    pub fn new(direct_send: Sender<Packets>, direct_receive: Receiver<Packet>, running: &'static AtomicBool, id: u8) -> (Sender<Packets>, Receiver<Packet>, Proxy) {
        let ftc_packets = Arc::new(Mutex::new(Vec::with_capacity(5)));
        let (send, sdk_send, message_list) = generate_write_sdk_proxy(direct_send, ftc_packets.clone(), running, id);
        let (receive, sdk_receive, sdk_receive_input) = generate_read_sdk_proxy(direct_receive, ftc_packets.clone(), running, id);
        (send, receive, Proxy {
            running,
            id,
            sdk_send,
            sdk_receive,
            sdk_receive_input,
            sdk_buffer: unbounded(),
            sdk_has_received: AtomicBool::new(false),
            ftc_packets,
            interceptors: Mutex::new(vec![]),
            message_list
        })
    }
    pub(crate) fn link_id(&self) -> u8 {
        self.id
    }
    ///returns whether the packet was actually sent
    pub fn write(&self, packet: Packet, wait: Option<&'static LynxHub>) -> bool {
        if !self.running.load(Ordering::SeqCst) {
            return false;
        }
        log::trace!("data from java received! ref num:{}", packet.reference_number);
        //runs for every sdk command: a poisoned lock must not make all of them fail
        let mut lock = self.interceptors.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut packet = Some(packet);
        for interceptor in lock.iter_mut() {
            if let Some(pack) = packet {
                //this may return None and swallow the packet
                packet = interceptor.intercept(pack, &self.sdk_receive_input);
            } else { continue; }
        }
        if let Some(pack) = packet {
            if let Some(wait) = wait {
                wait.notify_send_packet(&pack);
            }
            if self.sdk_send.send(pack).is_err() {
                log::error!("SDK write queue disconnected; stopping robot");
                crate::link_failure(self.id);
                false
            } else {
                true
            }
        } else {false}
    }
    pub fn read(&self, len: usize) -> Vec<u8> {
        if len == 0 || !self.running.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let usable = &self.sdk_receive;
        let rx = &self.sdk_buffer.1;
        let tx = &self.sdk_buffer.0;

        if rx.is_empty() {
            log::trace!("waiting on packet for ftc!");
            let mut data = loop {
                match usable.recv_timeout(Duration::from_millis(100)) {
                    Ok(packet) => break packet,
                    Err(RecvTimeoutError::Timeout) if self.running.load(Ordering::SeqCst) => continue,
                    Err(RecvTimeoutError::Timeout) => return Vec::new(),
                    Err(RecvTimeoutError::Disconnected) => {
                        log::error!("FTC response queue disconnected");
                        crate::link_failure(self.id);
                        return Vec::new();
                    }
                }
            };
            data.checksum = data.checksum();
            let id = data.packet_id;
            let data: Vec<u8> = data.into();
            log::trace!("got packet for ftc in proxy! p id:{}, len:{}", id, data.len());
            for byte in data {
                if tx.send(byte).is_err() {
                    log::error!("FTC read buffer disconnected");
                    crate::link_failure(self.id);
                    return Vec::new();
                }
            }
        }

        //this is horribly hacky. The packets become misaligned here because they assume that the frame bytes
        //are actually the number of bytes to read because, well, they just read the frame bytes from the real stream.
        //It has to do with when we are able to switch out the streams and what they've already read.
        //so we drop the first 4 bytes. They think they're already locked so they've seen the length because
        //when they're locked they read 4 to get frame bytes and length
        if !self.sdk_has_received.load(Ordering::SeqCst) {
            log::info!("READ - first read! len asked for {}", len);
            if len == 1 {
                log::info!("READ - evidently FTC reader not locked, not dropping data")
            } else if len == 4 {
                //a locked reader asks for exactly 4 (frame bytes + length) at the start of a packet, so it hasn't
                //seen this packet yet. dropping here desyncs it and loses the response to its in-flight command
                log::info!("READ - FTC reader locked at a packet start, not dropping data")
            } else if len == 2 {
                //This should never happen. if they are locked they ask for 4 bytes. just covering bases
                log::info!(
                    "READ - FTC reader status uncertain. Giving packet length since that will force reread if they were looking for frame bytes I think."
                );
                for i in 0..2 {
                    let i = match rx.recv() {
                        Ok(byte) => byte,
                        Err(error) => {
                            log::error!("FTC read buffer disconnected: {}", error);
                            crate::link_failure(self.id);
                            return Vec::new();
                        }
                    };
                    log::info!("dropping byte: {}", i);
                }
            } else {
                for i in 0..4 {
                    let i = match rx.recv() {
                        Ok(byte) => byte,
                        Err(error) => {
                            log::error!("FTC read buffer disconnected: {}", error);
                            crate::link_failure(self.id);
                            return Vec::new();
                        }
                    };
                    log::info!("dropping byte: {}", i);
                }
            }
            self.sdk_has_received.store(true, Ordering::SeqCst);
        }

        let mut temp: Vec<u8> = vec![];
        while temp.len() < len && !rx.is_empty() {
            match rx.recv() {
                Ok(byte) => temp.push(byte),
                Err(error) => {
                    log::error!("FTC read buffer disconnected: {}", error);
                    crate::link_failure(self.id);
                    break;
                }
            }
        }

        temp
    }
    ///message numbers get reused. once we hand one out again, any SDK packet still mapped to it is never
    ///getting its response, and keeping the mapping would steal the response meant for the new packet
    pub(crate) fn forget_transforms(&self, ids: &[u8]) {
        self.ftc_packets.lock().expect("could not lock ftc_packets").retain(|it| !ids.contains(&it.new_id));
    }
    pub(crate) fn add_interceptor(&self, interceptor: Box<dyn Interceptor>) {
        self.interceptors.lock().unwrap().push(interceptor);
    }
    pub(crate) fn remove_interceptors(&self) {
        self.interceptors.lock().expect("could not lock interceptors").clear();
    }
}
impl Debug for Proxy {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "PROXY")
    }
}
#[derive(Clone, Debug)]
pub struct IdTransform {
    pub old_id: u8,
    pub new_id: u8,
    pub old_pack_id: u16,
    pub old_pack: Packet,
    pub sent_time: Instant
}