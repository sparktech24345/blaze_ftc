use crate::serialization::packet::{Packet, Packets};
use crossbeam_channel::{Receiver, RecvError, Sender, select, unbounded};
use std::collections::VecDeque;
use std::io::Write;
use std::panic::UnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use std::{thread};
use thread_priority::{get_current_thread_priority, set_current_thread_priority, ThreadPriority};
use crate::catch;

const BYTES_PER_SEC: f64 = 460800f64 / 10f64;
const BYTES_PER_MILLIS: f64 = BYTES_PER_SEC / 1000f64;
pub static SEND_SATURATION: AtomicU64 = AtomicU64::new(0);//fraction. when using this, conv to f32/64 and div by 256
const PERCENTAGE: f64 = 0.002;//not a percentage, it's out of SendSaturationType::MAX
//something is scuffed. we were seeing like, 200% write speeds that *cannot* happen.

//~ 43 bytes per millis

///a batch of motor powers (4) has always been fine; bigger batches are written one packet at a time
const MAX_UNPACED_BURST: usize = 4;
const BURST_PACKET_GAP: Duration = Duration::from_millis(1);
///when the uart read thread last got a packet from the control hub (crate::millis_since_start, 0 = never)
pub static LAST_UART_RECEIVE_MS: AtomicU64 = AtomicU64::new(0);
///debugging the control hub rebooting itself: keep what we wrote recently, and when the hub goes silent dump
///what was written around its last reply, i.e. what it received right before it died
const SENT_HISTORY_LEN: usize = 1000;
const HUB_SILENT_MS: u64 = 300;
const DUMP_BEFORE_MS: u64 = 300;
const DUMP_AFTER_MS: u64 = 50;
fn dump_sent_history(history: &VecDeque<(u64, usize, Packet)>, last_rx: u64) {
    log::warn!("control hub silent for {} ms. packets written from {} ms before its last reply to {} ms after:",
        crate::millis_since_start().saturating_sub(last_rx), DUMP_BEFORE_MS, DUMP_AFTER_MS);
    for (at, batch, packet) in history {
        if *at + DUMP_BEFORE_MS >= last_rx && *at <= last_rx + DUMP_AFTER_MS {
            log::warn!("  {:+} ms batch:{} {}", *at as i64 - last_rx as i64, batch, packet);
        }
    }
    log::warn!("end of control hub packet dump");
}
pub fn generate_write_threads<T>(mut port: T, running: &'static AtomicBool) -> Sender<Packets>
where
    T: Write + Send + 'static + UnwindSafe,
{
    let (write_sender, write_receiver) = unbounded::<Packets>();
    thread::spawn(move || {
        catch(move || {
            {
                let core_ids = core_affinity::get_core_ids().unwrap();
                let worked = core_affinity::set_for_current(core_ids[1]);
                log::info!("write thread just attempted to pin to core {}. return: {}", core_ids[1].id, worked);
                log::info!("just set read thread priority: old: {:?} err: {:?}, new: {:?}",
                    get_current_thread_priority().expect("could not get thread priority read"),
                    set_current_thread_priority(ThreadPriority::Max),
                    get_current_thread_priority().expect("could not get thread priority read - 2"),
                );
            }
            let mut start = Instant::now();
            let mut lens = [(Instant::now(), 0usize); 100];
            let mut lens_id = 0usize;
            let mut sent_history: VecDeque<(u64, usize, Packet)> = VecDeque::with_capacity(SENT_HISTORY_LEN);
            let mut dumped_for_rx = 0u64;
            while running.load(Ordering::SeqCst) {
                let x = match write_receiver.recv() {
                    Ok(it) => it,
                    Err(it) => {
                        log::info!("RECV ERROR: {}", it);
                        return;
                    }
                };
                if x.is_empty() {
                    continue;
                }
                log::trace!(
                    "writing {} packets: ref num:{} len:{}, command:{}",
                    x.len(),
                    x[0].reference_number,
                    x[0].packet_length,
                    x[0].payload_data
                );
                let now_ms = crate::millis_since_start();
                for packet in &x {
                    if sent_history.len() == SENT_HISTORY_LEN {
                        sent_history.pop_front();
                    }
                    sent_history.push_back((now_ms, x.len(), packet.clone()));
                }
                let last_rx = LAST_UART_RECEIVE_MS.load(Ordering::SeqCst);
                if last_rx != 0 && last_rx != dumped_for_rx && now_ms.saturating_sub(last_rx) > HUB_SILENT_MS {
                    dumped_for_rx = last_rx;
                    dump_sent_history(&sent_history, last_rx);
                }
                let len = if x.len() > MAX_UNPACED_BURST {
                    //the control hub's firmware locks up and reboots when a burst like the opmode start servo
                    //setup (22 packets) hits its uart at once, so space big batches out
                    let mut len = 0;
                    for (i, packet) in x.into_iter().enumerate() {
                        if i > 0 {
                            thread::sleep(BURST_PACKET_GAP);
                        }
                        let bytes: Vec<u8> = packet.into();
                        len += bytes.len();
                        port.write_all(bytes.as_slice()).unwrap();
                    }
                    len
                } else {
                    let datas: Vec<u8> = Packet::conv_byte_vec(x);
                    log::trace!("-EVADEBUG- write bytes to lynx: {:?}", datas);
                    port.write_all(datas.as_slice()).unwrap();
                    datas.len()
                };

                lens[lens_id % lens.len()] = (Instant::now(), len);
                lens_id += 1;
                const WINDOW: u64 = 10;
                const LIMIT: Duration = Duration::from_millis(WINDOW);
                let mut bytes_sent_in_duration = 0;
                for i in lens {
                    if i.0.elapsed() > LIMIT {
                        continue
                    }
                    bytes_sent_in_duration += i.1;
                }
                let avg_saturation = (bytes_sent_in_duration as f64 / WINDOW as f64) / BYTES_PER_MILLIS;
                /*let elapsed = start.elapsed();
                let ms = elapsed.as_secs_f64() * 1000.0 + elapsed.subsec_micros() as f64 / 1000.0;
                let bytes_per_millis = datas.len() as f64 / ms;
                let saturation = bytes_per_millis / BYTES_PER_MILLIS;
                let avg_saturation = saturation * PERCENTAGE
                    + f64::from_bits(SEND_SATURATION.load(Ordering::SeqCst)) * (1.0 - PERCENTAGE);*/
                SEND_SATURATION.store(avg_saturation.to_bits(), Ordering::SeqCst);
                start = Instant::now();
            }
        }, "hw send");
    });
    write_sender
}
