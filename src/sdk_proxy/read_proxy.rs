use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use crossbeam_channel::{unbounded, Receiver, Sender};
use log::log;
use crate::control::hardware::{LynxHub, UnderlyingHw};
use crate::{catch, HUB_0, HUB_1};
use crate::sdk_proxy::proxy::{IdTransform, TIMING_TRACKER};
use crate::serialization::command::Command;
use crate::serialization::packet::Packet;
use crate::threads::timing_analyzer::TimingAnalyzer;

/**
 * First returned is for regular reads. Second is to be read by ftc sdk
 */
pub fn generate_read_sdk_proxy(
    to_read: Receiver<Packet>,
    packets_to_watch: Arc<Mutex<Vec<IdTransform>>>,
    running: &'static AtomicBool,
    id: u8
) -> (Receiver<Packet>, Receiver<Packet>, Sender<Packet>) {
    log::info!("starting read proxy thread... {}", id);
    let (regular_read_sender, regular_read_receiver) = unbounded::<Packet>();
    let (ftcsdk_read_sender, ftcsdk_read_receiver) = unbounded::<Packet>();
    let sdk_receive_input = ftcsdk_read_sender.clone();
    thread::spawn(move || {
        catch(move || {
            let regular_read_sender = regular_read_sender.clone();
            let mut first = true;
            let mut first_packet = None;
            let mut had_second_packet = false;
            while running.load(Ordering::SeqCst) {
                let mut d = match to_read.recv() {
                    Ok(packet) => packet,
                    Err(error) => {
                        log::error!("read proxy {} input disconnected: {}", id, error);
                        crate::stop_after_transport_failure();
                        break;
                    }
                };
                if let Command::QueryInterfaceResponse(_) = &d.payload_data && has_interface_query() {
                    log::info!("Got query interface response data! Writing directly to our code! {}", id);
                    if regular_read_sender.send(d).is_err() {
                        log::error!("read proxy {} consumer disconnected", id);
                        crate::stop_after_transport_failure();
                        break;
                    }
                    continue;
                }
                if first {
                    log::info!("received first packet. not overwriting. {}", id);
                    first_packet = Some(d.clone());
                    first = false;
                    if ftcsdk_read_sender.send(d).is_err() {
                        log::error!("FTC read proxy {} consumer disconnected", id);
                        crate::stop_after_transport_failure();
                        break;
                    }
                    continue;
                }
                if !had_second_packet {
                    let val = first_packet.as_ref().expect("firstpacket null?");
                    if *val == d {
                        log::info!("haven't received a different packet yet! reading normally... {}", id);
                        if ftcsdk_read_sender.send(d).is_err() {
                            log::error!("FTC read proxy {} consumer disconnected", id);
                            crate::stop_after_transport_failure();
                            break;
                        }
                        continue;
                    } else {
                        log::info!("finally received second packet in read proxy! {}", id);
                        had_second_packet = true; //continue!
                    }
                }
                let mut lock = packets_to_watch.lock().expect("packets_to_watch unlock fail");
                log::trace!(
                    "read: searching for packet ref num {} in list. (len {})",
                    d.reference_number,
                    lock.len()
                );
                let reference = lock.iter().enumerate().find_map(|(i, x)| {
                    if (x.new_id) == d.reference_number {
                        Some((i, x.clone()))
                    } else {
                        None
                    }
                });
                //so we're choosing which one to use, pretty much
                match reference {
                    None => {
                        crate::threads::diagnostics::proxy_packet_forwarded(&d);
                        log::trace!(
                            "forwarding message from proxy to our code id:{},cmd:{}",
                            d.reference_number,
                            d.payload_data
                        );
                        if regular_read_sender.send(d).is_err() {
                            log::error!("read proxy {} consumer disconnected", id);
                            crate::stop_after_transport_failure();
                            break;
                        }
                    }
                    Some(it) => {
                        TIMING_TRACKER.update(it.1.sent_time.elapsed());
                        log::trace!(
                            "forwarding message from proxy to ftc old_id:{}, cmd:{}",
                            it.1.old_id,
                            d.payload_data
                        );
                        lock.remove(it.0);
                        d.message_number = it.1.old_id; //TODO: again, is this a good idea? idk what msg # does for sdk
                        d.reference_number = it.1.old_id;
                        Command::log_pack_id(d.reference_number, &it.1.old_pack, &d);
                        if ftcsdk_read_sender.send(d).is_err() {
                            log::error!("FTC read proxy {} consumer disconnected", id);
                            crate::stop_after_transport_failure();
                            break;
                        }
                    }
                }
            }
        }, "Read Sdk Proxy Method");
    });
    (regular_read_receiver, ftcsdk_read_receiver, sdk_receive_input)
}
static INTERFACE_QUERY_TRACKER: OnceLock<(Sender<()>, Receiver<()>)> = OnceLock::new();
fn get_interface_query_tracker() -> &'static (Sender<()>, Receiver<()>) {
    INTERFACE_QUERY_TRACKER.get_or_init(|| unbounded())
}
pub fn ask_for_interface_query() {
    get_interface_query_tracker().0.send(()).unwrap();
}
fn has_interface_query() -> bool {
    get_interface_query_tracker().1.try_recv().is_ok()
}